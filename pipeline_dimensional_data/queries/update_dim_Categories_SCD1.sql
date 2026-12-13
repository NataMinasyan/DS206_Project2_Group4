/* update_dim_Categories_SCD1.sql
   SCD1 without delete: Dim_Categories_SCD1. Placeholders and counters are supplied by the Python task; no GO/USE/transactions. */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Categories');
DECLARE @changes TABLE (action NVARCHAR(10) NOT NULL);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, CategoryID, CategoryName, Description
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.CategoryID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.CategoryID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.CategoryID = DST.CategoryID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.CategoryName, SRC.Description EXCEPT SELECT DST.CategoryName, DST.Description)
    THEN UPDATE SET
        DST.CategoryName = SRC.CategoryName,
        DST.Description = SRC.Description,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET
    THEN INSERT (CategoryID_NK, SOR_SK_FK, CategoryName, Description, staging_raw_id_nk, updated_at)
    VALUES (SRC.CategoryID, @sor_sk, SRC.CategoryName, SRC.Description, SRC.staging_raw_id_sk, SYSUTCDATETIME())
OUTPUT $action INTO @changes;

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @changes WHERE action = 'INSERT');
SET @rows_updated = @rows_updated + (SELECT COUNT(*) FROM @changes WHERE action = 'UPDATE');

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
