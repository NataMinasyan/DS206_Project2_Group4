/* update_dim_Suppliers_SCD3.sql
   SCD3 with safe delete: Dim_Suppliers_SCD3, tracked attribute City (City_Current / City_Prior / City_Prior_ValidTo).
   City_Prior and City_Prior_ValidTo only move when City itself changes; other changes leave them untouched. */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Suppliers');
DECLARE @changes TABLE (action NVARCHAR(10) NOT NULL);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, SupplierID, CompanyName, ContactName, ContactTitle, Address, City, Region, PostalCode, Country, Phone, Fax, HomePage
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.SupplierID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.SupplierID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.SupplierID = DST.SupplierID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.CompanyName, SRC.ContactName, SRC.ContactTitle, SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.Phone, SRC.Fax, SRC.HomePage EXCEPT SELECT DST.CompanyName, DST.ContactName, DST.ContactTitle, DST.Address, DST.City_Current, DST.Region, DST.PostalCode, DST.Country, DST.Phone, DST.Fax, DST.HomePage)
    THEN UPDATE SET
        DST.CompanyName = SRC.CompanyName,
        DST.ContactName = SRC.ContactName,
        DST.ContactTitle = SRC.ContactTitle,
        DST.Address = SRC.Address,
        DST.City_Prior = CASE WHEN ISNULL(DST.City_Current, N'') <> ISNULL(SRC.City, N'') THEN DST.City_Current ELSE DST.City_Prior END,
        DST.City_Prior_ValidTo = CASE WHEN ISNULL(DST.City_Current, N'') <> ISNULL(SRC.City, N'') THEN CONVERT(CHAR(8), DATEADD(DAY, -1, GETDATE()), 112) ELSE DST.City_Prior_ValidTo END,
        DST.City_Current = SRC.City,
        DST.Region = SRC.Region,
        DST.PostalCode = SRC.PostalCode,
        DST.Country = SRC.Country,
        DST.Phone = SRC.Phone,
        DST.Fax = SRC.Fax,
        DST.HomePage = SRC.HomePage,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET
    THEN INSERT (SupplierID_NK, SOR_SK_FK, CompanyName, ContactName, ContactTitle, Address, City_Current, Region, PostalCode, Country, Phone, Fax, HomePage, City_Prior, City_Prior_ValidTo, staging_raw_id_nk, updated_at)
    VALUES (SRC.SupplierID, @sor_sk, SRC.CompanyName, SRC.ContactName, SRC.ContactTitle, SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.Phone, SRC.Fax, SRC.HomePage, NULL, NULL, SRC.staging_raw_id_sk, SYSUTCDATETIME())
-- safe delete: only when NO staging row at all (quarantined ones included) exists for the key
WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.SupplierID = DST.SupplierID_NK)
    THEN DELETE
OUTPUT $action INTO @changes;

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @changes WHERE action = 'INSERT');
SET @rows_updated = @rows_updated + (SELECT COUNT(*) FROM @changes WHERE action = 'UPDATE');
SET @rows_deleted = @rows_deleted + (SELECT COUNT(*) FROM @changes WHERE action = 'DELETE');

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
