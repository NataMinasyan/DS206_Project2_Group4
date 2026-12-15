/* update_dim_Region_SCD4.sql
   SCD4: Dim_Region_SCD4 + Dim_Region_SCD4_History. The overwritten state of a changed member is archived to the history table
   (ValidFrom = the old updated_at, ValidTo = now). A member that disappears from the source (no staging row at all, quarantined ones included) is
   DELETED from the current table and its last state is archived to the history table, as in the course
   SCD4/SCD7 script ("remove expired rows from the current table into the history table"). */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Region');
DECLARE @now DATETIME2(3) = SYSUTCDATETIME();
DECLARE @archived TABLE (
    action NVARCHAR(10) NOT NULL,
    DurableSK INT NULL,
    NK INT NULL,
    SOR_SK_FK INT NULL,
    RegionDescription NVARCHAR(100) NULL,
    RegionCategory NVARCHAR(100) NULL,
    RegionImportance NVARCHAR(100) NULL,
    staging_raw_id_nk INT NULL,
    old_updated_at DATETIME2(3) NULL
);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, RegionID, RegionDescription, RegionCategory, RegionImportance
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.RegionID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.RegionID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.RegionID = DST.RegionID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.RegionDescription, SRC.RegionCategory, SRC.RegionImportance EXCEPT SELECT DST.RegionDescription, DST.RegionCategory, DST.RegionImportance)
    THEN UPDATE SET
        DST.RegionDescription = SRC.RegionDescription,
        DST.RegionCategory = SRC.RegionCategory,
        DST.RegionImportance = SRC.RegionImportance,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = @now
WHEN NOT MATCHED BY TARGET
    THEN INSERT (RegionID_NK, SOR_SK_FK, RegionDescription, RegionCategory, RegionImportance, staging_raw_id_nk, updated_at)
    VALUES (SRC.RegionID, @sor_sk, SRC.RegionDescription, SRC.RegionCategory, SRC.RegionImportance, SRC.staging_raw_id_sk, @now)
-- safe delete: only when NO staging row at all (quarantined ones included) exists for the key;
-- the deleted row's last state is archived below
WHEN NOT MATCHED BY SOURCE
     AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.RegionID = DST.RegionID_NK)
    THEN DELETE
OUTPUT $action, DELETED.Region_DURABLE_SK, DELETED.RegionID_NK, DELETED.SOR_SK_FK, DELETED.RegionDescription, DELETED.RegionCategory, DELETED.RegionImportance, DELETED.staging_raw_id_nk, DELETED.updated_at
INTO @archived;

INSERT INTO {database}.{schema}.{history_table} (Region_DURABLE_SK_FK, RegionID_NK, SOR_SK_FK, RegionDescription, RegionCategory, RegionImportance, staging_raw_id_nk, ValidFrom, ValidTo)
SELECT DurableSK, NK, SOR_SK_FK, RegionDescription, RegionCategory, RegionImportance, staging_raw_id_nk, old_updated_at, @now
FROM @archived
WHERE action IN ('UPDATE', 'DELETE');   -- previous state of changed and deleted members
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;   -- archived history rows

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @archived WHERE action = 'INSERT');   -- new members
SET @rows_updated  = @rows_updated  + (SELECT COUNT(*) FROM @archived WHERE action = 'UPDATE');   -- updated members
SET @rows_deleted  = @rows_deleted  + (SELECT COUNT(*) FROM @archived WHERE action = 'DELETE');   -- deleted members

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
