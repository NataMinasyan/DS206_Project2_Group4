/* update_dim_Shippers_SCD1.sql
   SCD1 with safe delete: Dim_Shippers_SCD1. Placeholders and counters are supplied by the Python task; no GO/USE/transactions. */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Shippers');
DECLARE @changes TABLE (action NVARCHAR(10) NOT NULL);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, ShipperID, CompanyName, Phone
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.ShipperID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.ShipperID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.ShipperID = DST.ShipperID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.CompanyName, SRC.Phone EXCEPT SELECT DST.CompanyName, DST.Phone)
    THEN UPDATE SET
        DST.CompanyName = SRC.CompanyName,
        DST.Phone = SRC.Phone,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET
    THEN INSERT (ShipperID_NK, SOR_SK_FK, CompanyName, Phone, staging_raw_id_nk, updated_at)
    VALUES (SRC.ShipperID, @sor_sk, SRC.CompanyName, SRC.Phone, SRC.staging_raw_id_sk, SYSUTCDATETIME())
-- safe delete: only when NO staging row at all (quarantined ones included) exists for the key
WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.ShipperID = DST.ShipperID_NK)
    THEN DELETE
OUTPUT $action INTO @changes;

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @changes WHERE action = 'INSERT');
SET @rows_updated = @rows_updated + (SELECT COUNT(*) FROM @changes WHERE action = 'UPDATE');
SET @rows_deleted = @rows_deleted + (SELECT COUNT(*) FROM @changes WHERE action = 'DELETE');

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
