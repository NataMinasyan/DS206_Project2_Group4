/* update_dim_Products_SCD2.sql
   SCD2: Dim_Products_SCD2 (tracked: ProductName, SupplierID, CategoryID, QuantityPerUnit, UnitPrice, Discontinued). Four steps: 0 expire deleted members, 1 expire changed versions,
   2 insert new members (new durable key), 3 insert new versions (reuse the latest durable key). */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Products');
DECLARE @today DATE = CAST(GETDATE() AS DATE);
DECLARE @changed TABLE (ProductID INT NOT NULL);
DECLARE @src TABLE (
    staging_raw_id_sk INT NOT NULL,
    ProductID INT NOT NULL PRIMARY KEY,
    ProductName NVARCHAR(200) NULL,
    SupplierID INT NULL,
    CategoryID INT NULL,
    QuantityPerUnit NVARCHAR(100) NULL,
    UnitPrice DECIMAL(19,4) NULL,
    Discontinued BIT NULL
);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

-- valid staging rows, one per natural key (latest staging row wins)
INSERT INTO @src (staging_raw_id_sk, ProductID, ProductName, SupplierID, CategoryID, QuantityPerUnit, UnitPrice, Discontinued)
SELECT d.staging_raw_id_sk, d.ProductID, d.ProductName, d.SupplierID, d.CategoryID, d.QuantityPerUnit, d.UnitPrice, d.Discontinued
FROM (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.ProductID ORDER BY s.staging_raw_id_sk DESC) AS rn
    FROM {database}.{schema}.{staging_table} s
    WHERE s.is_quarantined = 0 AND s.ProductID IS NOT NULL
) d
WHERE d.rn = 1;

-- Step 0: expire current versions whose key has NO staging row at all (quarantined rows included)
UPDATE D
SET D.IsCurrent = 0,
    D.ValidTo = DATEADD(DAY, -1, @today),
    D.updated_at = SYSUTCDATETIME()
FROM {database}.{schema}.{table} D
WHERE D.IsCurrent = 1
  AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.ProductID = D.ProductID_NK);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

-- Step 1: expire current versions whose tracked attributes changed (NULL-safe); remember their keys
UPDATE D
SET D.IsCurrent = 0,
    D.ValidTo = DATEADD(DAY, -1, @today),
    D.updated_at = SYSUTCDATETIME()
OUTPUT INSERTED.ProductID_NK INTO @changed
FROM {database}.{schema}.{table} D
JOIN @src s ON s.ProductID = D.ProductID_NK
WHERE D.IsCurrent = 1
  AND EXISTS (SELECT s.ProductName, s.SupplierID, s.CategoryID, s.QuantityPerUnit, s.UnitPrice, s.Discontinued EXCEPT SELECT D.ProductName, D.SupplierID_NK, D.CategoryID_NK, D.QuantityPerUnit, D.UnitPrice, D.Discontinued);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

-- Step 2: insert brand-new members (no row in the dimension at all) with a new durable key
INSERT INTO {database}.{schema}.{table} (Product_DURABLE_SK, ProductID_NK, SOR_SK_FK, ProductName, SupplierID_NK, CategoryID_NK, QuantityPerUnit, UnitPrice, Discontinued, ValidFrom, ValidTo, IsCurrent, staging_raw_id_nk, updated_at)
SELECT NEXT VALUE FOR {database}.{schema}.seq_Dim_Products_SCD2, s.ProductID, @sor_sk, s.ProductName, s.SupplierID, s.CategoryID, s.QuantityPerUnit, s.UnitPrice, s.Discontinued,
       @today, NULL, 1, s.staging_raw_id_sk, SYSUTCDATETIME()
FROM @src s
WHERE NOT EXISTS (SELECT 1 FROM {database}.{schema}.{table} D WHERE D.ProductID_NK = s.ProductID);
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

-- Step 3: insert a new version for changed members (and for members that were expired in step 0 and reappeared),
--         reusing the durable key of the member's latest version
INSERT INTO {database}.{schema}.{table} (Product_DURABLE_SK, ProductID_NK, SOR_SK_FK, ProductName, SupplierID_NK, CategoryID_NK, QuantityPerUnit, UnitPrice, Discontinued, ValidFrom, ValidTo, IsCurrent, staging_raw_id_nk, updated_at)
SELECT L.Product_DURABLE_SK, s.ProductID, @sor_sk, s.ProductName, s.SupplierID, s.CategoryID, s.QuantityPerUnit, s.UnitPrice, s.Discontinued,
       @today, NULL, 1, s.staging_raw_id_sk, SYSUTCDATETIME()
FROM @src s
JOIN (
    SELECT ProductID_NK, Product_DURABLE_SK,
           ROW_NUMBER() OVER (PARTITION BY ProductID_NK ORDER BY Product_TABLE_SK DESC) AS rn
    FROM {database}.{schema}.{table}
) L ON L.ProductID_NK = s.ProductID AND L.rn = 1
WHERE (s.ProductID IN (SELECT ProductID FROM @changed)
       OR NOT EXISTS (SELECT 1 FROM {database}.{schema}.{table} D WHERE D.ProductID_NK = s.ProductID AND D.IsCurrent = 1));
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
