/* update_dim_Customers_SCD2.sql
   SCD2: Dim_Customers_SCD2 (all attributes tracked). Four steps: 0 expire deleted members, 1 expire changed versions,
   2 insert new members (new durable key), 3 insert new versions (reuse the latest durable key). */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Customers');
DECLARE @today DATE = CAST(GETDATE() AS DATE);
DECLARE @changed TABLE (CustomerID NVARCHAR(10) NOT NULL);
DECLARE @src TABLE (
    staging_raw_id_sk INT NOT NULL,
    CustomerID NVARCHAR(10) NOT NULL PRIMARY KEY,
    CompanyName NVARCHAR(200) NULL,
    ContactName NVARCHAR(200) NULL,
    ContactTitle NVARCHAR(200) NULL,
    Address NVARCHAR(300) NULL,
    City NVARCHAR(100) NULL,
    Region NVARCHAR(100) NULL,
    PostalCode NVARCHAR(50) NULL,
    Country NVARCHAR(100) NULL,
    Phone NVARCHAR(50) NULL,
    Fax NVARCHAR(50) NULL
);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

-- valid staging rows, one per natural key (latest staging row wins)
INSERT INTO @src (staging_raw_id_sk, CustomerID, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax)
SELECT d.staging_raw_id_sk, d.CustomerID, d.CompanyName, d.ContactName, d.ContactTitle, d.Address, d.City, d.Region, d.PostalCode, d.Country, d.Phone, d.Fax
FROM (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.CustomerID ORDER BY s.staging_raw_id_sk DESC) AS rn
    FROM {database}.{schema}.{staging_table} s
    WHERE s.is_quarantined = 0 AND s.CustomerID IS NOT NULL
) d
WHERE d.rn = 1;

-- Step 0: expire current versions whose key has NO staging row at all (quarantined rows included)
UPDATE D
SET D.IsCurrent = 0,
    D.ValidTo = DATEADD(DAY, -1, @today),
    D.updated_at = SYSUTCDATETIME()
FROM {database}.{schema}.{table} D
WHERE D.IsCurrent = 1
  AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.CustomerID = D.CustomerID_NK);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

-- Step 1: expire current versions whose tracked attributes changed (NULL-safe); remember their keys
UPDATE D
SET D.IsCurrent = 0,
    D.ValidTo = DATEADD(DAY, -1, @today),
    D.updated_at = SYSUTCDATETIME()
OUTPUT INSERTED.CustomerID_NK INTO @changed
FROM {database}.{schema}.{table} D
JOIN @src s ON s.CustomerID = D.CustomerID_NK
WHERE D.IsCurrent = 1
  AND EXISTS (SELECT s.CompanyName, s.ContactName, s.ContactTitle, s.Address, s.City, s.Region, s.PostalCode, s.Country, s.Phone, s.Fax EXCEPT SELECT D.CompanyName, D.ContactName, D.ContactTitle, D.Address, D.City, D.Region, D.PostalCode, D.Country, D.Phone, D.Fax);
SET @rows_updated = @rows_updated + @@ROWCOUNT;

-- Step 2: insert brand-new members (no row in the dimension at all) with a new durable key
INSERT INTO {database}.{schema}.{table} (Customer_DURABLE_SK, CustomerID_NK, SOR_SK_FK, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax, ValidFrom, ValidTo, IsCurrent, staging_raw_id_nk, updated_at)
SELECT NEXT VALUE FOR {database}.{schema}.seq_Dim_Customers_SCD2, s.CustomerID, @sor_sk, s.CompanyName, s.ContactName, s.ContactTitle, s.Address, s.City, s.Region, s.PostalCode, s.Country, s.Phone, s.Fax,
       @today, NULL, 1, s.staging_raw_id_sk, SYSUTCDATETIME()
FROM @src s
WHERE NOT EXISTS (SELECT 1 FROM {database}.{schema}.{table} D WHERE D.CustomerID_NK = s.CustomerID);
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

-- Step 3: insert a new version for changed members (and for members that were expired in step 0 and reappeared),
--         reusing the durable key of the member's latest version
INSERT INTO {database}.{schema}.{table} (Customer_DURABLE_SK, CustomerID_NK, SOR_SK_FK, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax, ValidFrom, ValidTo, IsCurrent, staging_raw_id_nk, updated_at)
SELECT L.Customer_DURABLE_SK, s.CustomerID, @sor_sk, s.CompanyName, s.ContactName, s.ContactTitle, s.Address, s.City, s.Region, s.PostalCode, s.Country, s.Phone, s.Fax,
       @today, NULL, 1, s.staging_raw_id_sk, SYSUTCDATETIME()
FROM @src s
JOIN (
    SELECT CustomerID_NK, Customer_DURABLE_SK,
           ROW_NUMBER() OVER (PARTITION BY CustomerID_NK ORDER BY Customer_TABLE_SK DESC) AS rn
    FROM {database}.{schema}.{table}
) L ON L.CustomerID_NK = s.CustomerID AND L.rn = 1
WHERE (s.CustomerID IN (SELECT CustomerID FROM @changed)
       OR NOT EXISTS (SELECT 1 FROM {database}.{schema}.{table} D WHERE D.CustomerID_NK = s.CustomerID AND D.IsCurrent = 1));
SET @rows_inserted = @rows_inserted + @@ROWCOUNT;

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
