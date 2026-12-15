/* ============================================================================
   staging_raw_table_creation.sql  (DS 206 Group Project 2 - Group 4)
   Static DDL for the staging raw tables (one per source table of Table 1).
   Every table carries:
     staging_raw_id_sk  IDENTITY surrogate (row lineage into dims/fact)
     is_quarantined     set to 1 by the Pydantic validation task for bad rows;
                        all downstream SQL ignores quarantined rows
     loaded_at          load timestamp
     execution_id       the pipeline run that staged the row (audit.pipeline_runs)
     start_date_param   start of that run's OrderDate window (inclusive)
     end_date_param     end of that run's OrderDate window (inclusive)
                        (added by the ALTER block at the end, so existing databases get them too)
   Idempotent: tables are only created when missing.
   ============================================================================ */
USE ORDER_DDS;
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Categories', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Categories (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Categories PRIMARY KEY,
    CategoryID         INT            NULL,
    CategoryName       NVARCHAR(100)  NULL,
    Description        NVARCHAR(500)  NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Categories_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Categories_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Customers', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Customers (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Customers PRIMARY KEY,
    CustomerID         NVARCHAR(10)   NULL,
    CompanyName        NVARCHAR(200)  NULL,
    ContactName        NVARCHAR(200)  NULL,
    ContactTitle       NVARCHAR(200)  NULL,
    Address            NVARCHAR(300)  NULL,
    City               NVARCHAR(100)  NULL,
    Region             NVARCHAR(100)  NULL,
    PostalCode         NVARCHAR(50)   NULL,
    Country            NVARCHAR(100)  NULL,
    Phone              NVARCHAR(50)   NULL,
    Fax                NVARCHAR(50)   NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Customers_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Customers_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Employees', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Employees (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Employees PRIMARY KEY,
    EmployeeID         INT            NULL,
    LastName           NVARCHAR(100)  NULL,
    FirstName          NVARCHAR(100)  NULL,
    Title              NVARCHAR(200)  NULL,
    TitleOfCourtesy    NVARCHAR(50)   NULL,
    BirthDate          DATE           NULL,
    HireDate           DATE           NULL,
    Address            NVARCHAR(300)  NULL,
    City               NVARCHAR(100)  NULL,
    Region             NVARCHAR(100)  NULL,
    PostalCode         NVARCHAR(50)   NULL,
    Country            NVARCHAR(100)  NULL,
    HomePhone          NVARCHAR(50)   NULL,
    Extension          NVARCHAR(20)   NULL,
    Notes              NVARCHAR(MAX)  NULL,
    ReportsTo          INT            NULL,
    PhotoPath          NVARCHAR(500)  NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Employees_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Employees_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_OrderDetails', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_OrderDetails (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_OrderDetails PRIMARY KEY,
    OrderID            INT            NULL,
    ProductID          INT            NULL,
    UnitPrice          DECIMAL(19,4)  NULL,
    Quantity           INT            NULL,
    Discount           DECIMAL(9,4)   NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_OrderDetails_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_OrderDetails_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Orders', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Orders (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Orders PRIMARY KEY,
    OrderID            INT            NULL,
    CustomerID         NVARCHAR(10)   NULL,
    EmployeeID         INT            NULL,
    OrderDate          DATE           NULL,
    RequiredDate       DATE           NULL,
    ShippedDate        DATE           NULL,
    ShipVia            INT            NULL,
    Freight            DECIMAL(19,4)  NULL,
    ShipName           NVARCHAR(200)  NULL,
    ShipAddress        NVARCHAR(300)  NULL,
    ShipCity           NVARCHAR(100)  NULL,
    ShipRegion         NVARCHAR(100)  NULL,
    ShipPostalCode     NVARCHAR(50)   NULL,
    ShipCountry        NVARCHAR(100)  NULL,
    TerritoryID        NVARCHAR(20)   NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Orders_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Orders_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Products', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Products (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Products PRIMARY KEY,
    ProductID          INT            NULL,
    ProductName        NVARCHAR(200)  NULL,
    SupplierID         INT            NULL,
    CategoryID         INT            NULL,
    QuantityPerUnit    NVARCHAR(100)  NULL,
    UnitPrice          DECIMAL(19,4)  NULL,
    UnitsInStock       INT            NULL,
    UnitsOnOrder       INT            NULL,
    ReorderLevel       INT            NULL,
    Discontinued       BIT            NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Products_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Products_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Region', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Region (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Region PRIMARY KEY,
    RegionID           INT            NULL,
    RegionDescription  NVARCHAR(100)  NULL,
    RegionCategory     NVARCHAR(100)  NULL,
    RegionImportance   NVARCHAR(100)  NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Region_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Region_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Shippers', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Shippers (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Shippers PRIMARY KEY,
    ShipperID          INT            NULL,
    CompanyName        NVARCHAR(200)  NULL,
    Phone              NVARCHAR(50)   NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Shippers_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Shippers_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Suppliers', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Suppliers (
    staging_raw_id_sk  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Suppliers PRIMARY KEY,
    SupplierID         INT            NULL,
    CompanyName        NVARCHAR(200)  NULL,
    ContactName        NVARCHAR(200)  NULL,
    ContactTitle       NVARCHAR(200)  NULL,
    Address            NVARCHAR(300)  NULL,
    City               NVARCHAR(100)  NULL,
    Region             NVARCHAR(100)  NULL,
    PostalCode         NVARCHAR(50)   NULL,
    Country            NVARCHAR(100)  NULL,
    Phone              NVARCHAR(50)   NULL,
    Fax                NVARCHAR(50)   NULL,
    HomePage           NVARCHAR(MAX)  NULL,
    is_quarantined     BIT            NOT NULL CONSTRAINT DF_Stg_Suppliers_q DEFAULT 0,
    loaded_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_Stg_Suppliers_ts DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'dbo.Staging_Raw_Territories', N'U') IS NULL
CREATE TABLE dbo.Staging_Raw_Territories (
    staging_raw_id_sk    INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Staging_Raw_Territories PRIMARY KEY,
    TerritoryID          NVARCHAR(20)  NULL,
    TerritoryDescription NVARCHAR(200) NULL,
    TerritoryCode        NVARCHAR(20)  NULL,
    RegionID             INT           NULL,
    is_quarantined       BIT           NOT NULL CONSTRAINT DF_Stg_Territories_q DEFAULT 0,
    loaded_at            DATETIME2(3)  NOT NULL CONSTRAINT DF_Stg_Territories_ts DEFAULT SYSUTCDATETIME()
);
GO

/* run lineage: which run and which [start_date, end_date] window staged each row */
IF COL_LENGTH(N'dbo.Staging_Raw_Categories', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Categories ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Categories', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Categories ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Categories', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Categories ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Customers', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Customers ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Customers', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Customers ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Customers', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Customers ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Employees', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Employees ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Employees', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Employees ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Employees', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Employees ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_OrderDetails', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_OrderDetails ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_OrderDetails', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_OrderDetails ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_OrderDetails', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_OrderDetails ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Orders', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Orders ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Orders', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Orders ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Orders', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Orders ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Products', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Products ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Products', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Products ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Products', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Products ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Region', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Region ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Region', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Region ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Region', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Region ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Shippers', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Shippers ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Shippers', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Shippers ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Shippers', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Shippers ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Suppliers', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Suppliers ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Suppliers', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Suppliers ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Suppliers', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Suppliers ADD end_date_param DATE NULL;
GO
IF COL_LENGTH(N'dbo.Staging_Raw_Territories', N'execution_id') IS NULL
    ALTER TABLE dbo.Staging_Raw_Territories ADD execution_id UNIQUEIDENTIFIER NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Territories', N'start_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Territories ADD start_date_param DATE NULL;
IF COL_LENGTH(N'dbo.Staging_Raw_Territories', N'end_date_param') IS NULL
    ALTER TABLE dbo.Staging_Raw_Territories ADD end_date_param DATE NULL;
GO
