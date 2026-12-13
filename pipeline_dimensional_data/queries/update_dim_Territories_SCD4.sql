/* update_dim_Territories_SCD4.sql
   SCD4: Dim_Territories_SCD4 + Dim_Territories_SCD4_History (TerritoryID is text). The overwritten state of a changed member is archived to the history table
   (ValidFrom = the old updated_at, ValidTo = now). No deletes in Group 4. */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Territories');
DECLARE @now DATETIME2(3) = SYSUTCDATETIME();
DECLARE @archived TABLE (
    action NVARCHAR(10) NOT NULL,
    DurableSK INT NULL,
    NK NVARCHAR(20) NULL,
    SOR_SK_FK INT NULL,
    TerritoryDescription NVARCHAR(200) NULL,
    TerritoryCode NVARCHAR(20) NULL,
    RegionID_NK INT NULL,
    staging_raw_id_nk INT NULL,
    old_updated_at DATETIME2(3) NULL
);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, TerritoryID, TerritoryDescription, TerritoryCode, RegionID
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.TerritoryID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.TerritoryID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.TerritoryID = DST.TerritoryID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.TerritoryDescription, SRC.TerritoryCode, SRC.RegionID EXCEPT SELECT DST.TerritoryDescription, DST.TerritoryCode, DST.RegionID_NK)
    THEN UPDATE SET
        DST.TerritoryDescription = SRC.TerritoryDescription,
        DST.TerritoryCode = SRC.TerritoryCode,
        DST.RegionID_NK = SRC.RegionID,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = @now
WHEN NOT MATCHED BY TARGET
    THEN INSERT (TerritoryID_NK, SOR_SK_FK, TerritoryDescription, TerritoryCode, RegionID_NK, staging_raw_id_nk, updated_at)
    VALUES (SRC.TerritoryID, @sor_sk, SRC.TerritoryDescription, SRC.TerritoryCode, SRC.RegionID, SRC.staging_raw_id_sk, @now)
OUTPUT $action, DELETED.Territory_DURABLE_SK, DELETED.TerritoryID_NK, DELETED.SOR_SK_FK, DELETED.TerritoryDescription, DELETED.TerritoryCode, DELETED.RegionID_NK, DELETED.staging_raw_id_nk, DELETED.updated_at
INTO @archived;

INSERT INTO {database}.{schema}.{history_table} (Territory_DURABLE_SK_FK, TerritoryID_NK, SOR_SK_FK, TerritoryDescription, TerritoryCode, RegionID_NK, staging_raw_id_nk, ValidFrom, ValidTo)
SELECT DurableSK, NK, SOR_SK_FK, TerritoryDescription, TerritoryCode, RegionID_NK, staging_raw_id_nk, old_updated_at, @now
FROM @archived
WHERE action = 'UPDATE';
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;   -- archived history rows

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @archived WHERE action = 'INSERT');   -- new members
SET @rows_updated  = @rows_updated  + (SELECT COUNT(*) FROM @archived WHERE action = 'UPDATE');   -- updated members

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
