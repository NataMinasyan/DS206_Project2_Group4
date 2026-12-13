/* update_dim_Employees_SCD1.sql
   SCD1 with safe delete: Dim_Employees_SCD1 (ReportsTo -> ReportsTo_NK). Placeholders and counters are supplied by the Python task; no GO/USE/transactions. */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR WHERE staging_raw_table_name = 'Staging_Raw_Employees');
DECLARE @changes TABLE (action NVARCHAR(10) NOT NULL);

SET @rows_read = (SELECT COUNT(*) FROM {database}.{schema}.{staging_table} WHERE is_quarantined = 0);

MERGE {database}.{schema}.{table} AS DST
USING (
    SELECT d.staging_raw_id_sk, EmployeeID, LastName, FirstName, Title, TitleOfCourtesy, BirthDate, HireDate, Address, City, Region, PostalCode, Country, HomePhone, Extension, Notes, ReportsTo, PhotoPath
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.EmployeeID ORDER BY s.staging_raw_id_sk DESC) AS rn
        FROM {database}.{schema}.{staging_table} s
        WHERE s.is_quarantined = 0 AND s.EmployeeID IS NOT NULL
    ) d
    WHERE d.rn = 1
) AS SRC
ON SRC.EmployeeID = DST.EmployeeID_NK
WHEN MATCHED AND EXISTS (SELECT SRC.LastName, SRC.FirstName, SRC.Title, SRC.TitleOfCourtesy, SRC.BirthDate, SRC.HireDate, SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.HomePhone, SRC.Extension, SRC.Notes, SRC.ReportsTo, SRC.PhotoPath EXCEPT SELECT DST.LastName, DST.FirstName, DST.Title, DST.TitleOfCourtesy, DST.BirthDate, DST.HireDate, DST.Address, DST.City, DST.Region, DST.PostalCode, DST.Country, DST.HomePhone, DST.Extension, DST.Notes, DST.ReportsTo_NK, DST.PhotoPath)
    THEN UPDATE SET
        DST.LastName = SRC.LastName,
        DST.FirstName = SRC.FirstName,
        DST.Title = SRC.Title,
        DST.TitleOfCourtesy = SRC.TitleOfCourtesy,
        DST.BirthDate = SRC.BirthDate,
        DST.HireDate = SRC.HireDate,
        DST.Address = SRC.Address,
        DST.City = SRC.City,
        DST.Region = SRC.Region,
        DST.PostalCode = SRC.PostalCode,
        DST.Country = SRC.Country,
        DST.HomePhone = SRC.HomePhone,
        DST.Extension = SRC.Extension,
        DST.Notes = SRC.Notes,
        DST.ReportsTo_NK = SRC.ReportsTo,
        DST.PhotoPath = SRC.PhotoPath,
        DST.SOR_SK_FK = @sor_sk,
        DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
        DST.updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET
    THEN INSERT (EmployeeID_NK, SOR_SK_FK, LastName, FirstName, Title, TitleOfCourtesy, BirthDate, HireDate, Address, City, Region, PostalCode, Country, HomePhone, Extension, Notes, ReportsTo_NK, PhotoPath, staging_raw_id_nk, updated_at)
    VALUES (SRC.EmployeeID, @sor_sk, SRC.LastName, SRC.FirstName, SRC.Title, SRC.TitleOfCourtesy, SRC.BirthDate, SRC.HireDate, SRC.Address, SRC.City, SRC.Region, SRC.PostalCode, SRC.Country, SRC.HomePhone, SRC.Extension, SRC.Notes, SRC.ReportsTo, SRC.PhotoPath, SRC.staging_raw_id_sk, SYSUTCDATETIME())
-- safe delete: only when NO staging row at all (quarantined ones included) exists for the key
WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (SELECT 1 FROM {database}.{schema}.{staging_table} st WHERE st.EmployeeID = DST.EmployeeID_NK)
    THEN DELETE
OUTPUT $action INTO @changes;

SET @rows_inserted = @rows_inserted + (SELECT COUNT(*) FROM @changes WHERE action = 'INSERT');
SET @rows_updated = @rows_updated + (SELECT COUNT(*) FROM @changes WHERE action = 'UPDATE');
SET @rows_deleted = @rows_deleted + (SELECT COUNT(*) FROM @changes WHERE action = 'DELETE');

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted, @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
