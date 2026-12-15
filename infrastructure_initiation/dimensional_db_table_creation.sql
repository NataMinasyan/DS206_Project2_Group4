/* ============================================================================
   dimensional_db_table_creation.sql
   DS 206 Group Project 2 - Group 4.
   Dimensional model for ORDER_DDS, Table 3 variation for Group 4.

   Key naming:
     <X>_DURABLE_SK   durable surrogate key, drawn from a SEQUENCE (same for every version of a member)
     <X>_TABLE_SK     row-version surrogate key (IDENTITY) - SCD2 dimensions and the SCD4 history tables
     <X>_NK           natural / business key
     SOR_SK_FK        system of record (-> Dim_SOR)

     Dim_Categories_SCD1    SCD1                 (overwrite in place, members are never deleted)
     Dim_Customers_SCD2     SCD2                 (versions with ValidFrom / ValidTo / IsCurrent)
     Dim_Employees_SCD1     SCD1 with delete     (overwrite; members missing from the source are deleted)
     Dim_Products_SCD2      SCD2
     Dim_Region_SCD4        SCD4                 (current table + Dim_Region_SCD4_History)
     Dim_Shippers_SCD1      SCD1 with delete
     Dim_Suppliers_SCD3     SCD3 with delete     (one attribute, City, kept as City_Current / City_Prior)
     Dim_Territories_SCD4   SCD4                 (current table + Dim_Territories_SCD4_History)
     Dim_Date               static calendar 1900-01-01..9999-12-31 (loaded once, never refreshed)
     Fact_Orders            SNAPSHOT (grain = OrderID + ProductID)
     Fact_Error             order lines that could not enter the fact table

   Durable keys come from SEQUENCEs; for SCD1/3/4 they are column DEFAULTs (T-SQL only allows
   NEXT VALUE FOR inside MERGE through a DEFAULT), for SCD2 the ETL script draws them explicitly.

   Fact -> dimension foreign keys are declared only for dimensions whose rows are never physically
   deleted. Dim_Employees_SCD1, Dim_Shippers_SCD1 and Dim_Territories_SCD4 delete members (and
   Dim_Suppliers_SCD3 is not referenced by the fact), so the pipeline routes unresolved keys to
   Fact_Error instead. The SCD4 history tables keep the durable key of a deleted member, so they
   have no foreign key to their current table either (as in the course SCD4/SCD7 pattern).

   Idempotent: objects are created only when missing.
   ============================================================================ */
USE ORDER_DDS;
GO

/* ------------------------------ Audit schema ------------------------------ */
IF SCHEMA_ID(N'audit') IS NULL EXEC(N'CREATE SCHEMA audit;');
GO

IF OBJECT_ID(N'audit.pipeline_runs', N'U') IS NULL
CREATE TABLE audit.pipeline_runs (
    execution_id     UNIQUEIDENTIFIER NOT NULL CONSTRAINT PK_pipeline_runs PRIMARY KEY,
    start_date_param DATE             NULL,
    end_date_param   DATE             NULL,
    started_at       DATETIME2(3)     NOT NULL CONSTRAINT DF_pipeline_runs_started DEFAULT SYSUTCDATETIME(),
    ended_at         DATETIME2(3)     NULL,
    status           VARCHAR(10)      NOT NULL CONSTRAINT DF_pipeline_runs_status DEFAULT 'RUNNING',
    error_message    NVARCHAR(MAX)    NULL,
    CONSTRAINT CK_pipeline_runs_status CHECK (status IN ('RUNNING','SUCCESS','FAILED'))
);
GO

IF OBJECT_ID(N'audit.task_logs', N'U') IS NULL
CREATE TABLE audit.task_logs (
    task_log_id      INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_task_logs PRIMARY KEY,
    execution_id     UNIQUEIDENTIFIER  NOT NULL,
    task_name        VARCHAR(200)      NOT NULL,
    source_table     VARCHAR(200)      NULL,
    target_table     VARCHAR(200)      NULL,
    started_at       DATETIME2(3)      NOT NULL CONSTRAINT DF_task_logs_started DEFAULT SYSUTCDATETIME(),
    ended_at         DATETIME2(3)      NULL,
    rows_read        INT               NULL,
    rows_inserted    INT               NULL,
    rows_updated     INT               NULL,
    rows_deleted     INT               NULL,
    rows_quarantined INT               NULL,
    status           VARCHAR(10)       NOT NULL CONSTRAINT DF_task_logs_status DEFAULT 'RUNNING',
    error_message    NVARCHAR(MAX)     NULL,
    CONSTRAINT FK_task_logs_run FOREIGN KEY (execution_id) REFERENCES audit.pipeline_runs (execution_id),
    CONSTRAINT CK_task_logs_status CHECK (status IN ('RUNNING','SUCCESS','FAILED','SKIPPED'))
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_task_logs_execution_id' AND object_id = OBJECT_ID(N'audit.task_logs'))
    CREATE INDEX IX_task_logs_execution_id ON audit.task_logs (execution_id);
GO

/* Rows rejected by the Pydantic validators (extra table, not required by the brief). */
IF OBJECT_ID(N'audit.quarantine', N'U') IS NULL
CREATE TABLE audit.quarantine (
    quarantine_id     INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_quarantine PRIMARY KEY,
    execution_id      UNIQUEIDENTIFIER  NOT NULL,
    source_table      VARCHAR(200)      NOT NULL,
    staging_raw_id_sk INT               NOT NULL,
    record_json       NVARCHAR(MAX)     NULL,
    error_details     NVARCHAR(MAX)     NOT NULL,
    quarantined_at    DATETIME2(3)      NOT NULL CONSTRAINT DF_quarantine_ts DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_quarantine_run FOREIGN KEY (execution_id) REFERENCES audit.pipeline_runs (execution_id)
);
GO

/* ---------------------------------- Dim_SOR -------------------------------- */
IF OBJECT_ID(N'dbo.Dim_SOR', N'U') IS NULL
CREATE TABLE dbo.Dim_SOR (
    SOR_SK                 INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Dim_SOR PRIMARY KEY,
    staging_raw_table_name VARCHAR(128)      NOT NULL CONSTRAINT UQ_Dim_SOR_name UNIQUE
);
GO

INSERT INTO dbo.Dim_SOR (staging_raw_table_name)
SELECT v.n
FROM (VALUES ('Staging_Raw_Categories'), ('Staging_Raw_Customers'), ('Staging_Raw_Employees'),
             ('Staging_Raw_OrderDetails'), ('Staging_Raw_Orders'), ('Staging_Raw_Products'),
             ('Staging_Raw_Region'), ('Staging_Raw_Shippers'), ('Staging_Raw_Suppliers'),
             ('Staging_Raw_Territories')) AS v(n)
WHERE NOT EXISTS (SELECT 1 FROM dbo.Dim_SOR d WHERE d.staging_raw_table_name = v.n);
GO

/* --------------------------------- Sequences ------------------------------- */
/* durable surrogate keys of the dimensions: seq_<table name> */
IF OBJECT_ID(N'dbo.seq_Dim_Categories_SCD1',  N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Categories_SCD1  AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Customers_SCD2',   N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Customers_SCD2   AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Employees_SCD1',   N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Employees_SCD1   AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Products_SCD2',    N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Products_SCD2    AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Region_SCD4',      N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Region_SCD4      AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Shippers_SCD1',    N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Shippers_SCD1    AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Suppliers_SCD3',   N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Suppliers_SCD3   AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Dim_Territories_SCD4', N'SO') IS NULL CREATE SEQUENCE dbo.seq_Dim_Territories_SCD4 AS INT    START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Fact_Orders',          N'SO') IS NULL CREATE SEQUENCE dbo.seq_Fact_Orders          AS BIGINT START WITH 1 INCREMENT BY 1;
IF OBJECT_ID(N'dbo.seq_Fact_Error',           N'SO') IS NULL CREATE SEQUENCE dbo.seq_Fact_Error           AS BIGINT START WITH 1 INCREMENT BY 1;
GO

/* ------------------------------ Dim_Categories_SCD1 ------------------------ */
/* SCD1 without delete: changed attributes are overwritten, members missing from the source are kept */
IF OBJECT_ID(N'dbo.Dim_Categories_SCD1', N'U') IS NULL
CREATE TABLE dbo.Dim_Categories_SCD1 (
    Category_DURABLE_SK INT          NOT NULL CONSTRAINT DF_Dim_Categories_SCD1_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Categories_SCD1)
                                     CONSTRAINT PK_Dim_Categories_SCD1 PRIMARY KEY,
    CategoryID_NK      INT           NOT NULL CONSTRAINT UQ_Dim_Categories_SCD1_NK UNIQUE,
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Dim_Categories_SCD1_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    CategoryName       NVARCHAR(100) NULL,
    Description        NVARCHAR(500) NULL,
    staging_raw_id_nk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Categories_SCD1_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Categories_SCD1_u DEFAULT SYSUTCDATETIME()
);
GO

/* ------------------------------ Dim_Customers_SCD2 ------------------------- */
IF OBJECT_ID(N'dbo.Dim_Customers_SCD2', N'U') IS NULL
CREATE TABLE dbo.Dim_Customers_SCD2 (
    Customer_TABLE_SK   INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Dim_Customers_SCD2 PRIMARY KEY,
    Customer_DURABLE_SK INT           NOT NULL,
    CustomerID_NK       NVARCHAR(10)  NOT NULL,
    SOR_SK_FK           INT           NOT NULL CONSTRAINT FK_Dim_Customers_SCD2_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    CompanyName         NVARCHAR(200) NULL,
    ContactName         NVARCHAR(200) NULL,
    ContactTitle        NVARCHAR(200) NULL,
    Address             NVARCHAR(300) NULL,
    City                NVARCHAR(100) NULL,
    Region              NVARCHAR(100) NULL,
    PostalCode          NVARCHAR(50)  NULL,
    Country             NVARCHAR(100) NULL,
    Phone               NVARCHAR(50)  NULL,
    Fax                 NVARCHAR(50)  NULL,
    ValidFrom           DATE          NOT NULL,
    ValidTo             DATE          NULL,        -- NULL while the version is current
    IsCurrent           BIT           NOT NULL,
    staging_raw_id_nk   INT           NOT NULL,
    created_at          DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Customers_SCD2_c DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Customers_SCD2_u DEFAULT SYSUTCDATETIME()
);
GO
/* exactly one current version per natural key */
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'UX_Dim_Customers_SCD2_current' AND object_id = OBJECT_ID(N'dbo.Dim_Customers_SCD2'))
    CREATE UNIQUE INDEX UX_Dim_Customers_SCD2_current ON dbo.Dim_Customers_SCD2 (CustomerID_NK) WHERE IsCurrent = 1;
GO

/* ------------------------------ Dim_Employees_SCD1 ------------------------- */
/* SCD1 with delete: overwrite in place, members missing from the source are deleted */
IF OBJECT_ID(N'dbo.Dim_Employees_SCD1', N'U') IS NULL
CREATE TABLE dbo.Dim_Employees_SCD1 (
    Employee_DURABLE_SK INT          NOT NULL CONSTRAINT DF_Dim_Employees_SCD1_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Employees_SCD1)
                                     CONSTRAINT PK_Dim_Employees_SCD1 PRIMARY KEY,
    EmployeeID_NK      INT           NOT NULL CONSTRAINT UQ_Dim_Employees_SCD1_NK UNIQUE,
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Dim_Employees_SCD1_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    LastName           NVARCHAR(100) NULL,
    FirstName          NVARCHAR(100) NULL,
    Title              NVARCHAR(200) NULL,
    TitleOfCourtesy    NVARCHAR(50)  NULL,
    BirthDate          DATE          NULL,
    HireDate           DATE          NULL,
    Address            NVARCHAR(300) NULL,
    City               NVARCHAR(100) NULL,
    Region             NVARCHAR(100) NULL,
    PostalCode         NVARCHAR(50)  NULL,
    Country            NVARCHAR(100) NULL,
    HomePhone          NVARCHAR(50)  NULL,
    Extension          NVARCHAR(20)  NULL,
    Notes              NVARCHAR(MAX) NULL,
    ReportsTo_NK       INT           NULL,
    PhotoPath          NVARCHAR(500) NULL,
    staging_raw_id_nk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Employees_SCD1_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Employees_SCD1_u DEFAULT SYSUTCDATETIME()
);
GO

/* ------------------------------ Dim_Products_SCD2 -------------------------- */
IF OBJECT_ID(N'dbo.Dim_Products_SCD2', N'U') IS NULL
CREATE TABLE dbo.Dim_Products_SCD2 (
    Product_TABLE_SK    INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Dim_Products_SCD2 PRIMARY KEY,
    Product_DURABLE_SK  INT           NOT NULL,
    ProductID_NK        INT           NOT NULL,
    SOR_SK_FK           INT           NOT NULL CONSTRAINT FK_Dim_Products_SCD2_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    ProductName         NVARCHAR(200) NULL,
    SupplierID_NK       INT           NULL,
    CategoryID_NK       INT           NULL,
    QuantityPerUnit     NVARCHAR(100) NULL,
    UnitPrice           DECIMAL(19,4) NULL,
    Discontinued        BIT           NULL,
    ValidFrom           DATE          NOT NULL,
    ValidTo             DATE          NULL,        -- NULL while the version is current
    IsCurrent           BIT           NOT NULL,
    staging_raw_id_nk   INT           NOT NULL,
    created_at          DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Products_SCD2_c DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Products_SCD2_u DEFAULT SYSUTCDATETIME()
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'UX_Dim_Products_SCD2_current' AND object_id = OBJECT_ID(N'dbo.Dim_Products_SCD2'))
    CREATE UNIQUE INDEX UX_Dim_Products_SCD2_current ON dbo.Dim_Products_SCD2 (ProductID_NK) WHERE IsCurrent = 1;
GO

/* ------------------------------ Dim_Region_SCD4 (+ history) ---------------- */
/* SCD4: the current table holds one row per region; every overwritten state is archived to the history table */
IF OBJECT_ID(N'dbo.Dim_Region_SCD4', N'U') IS NULL
CREATE TABLE dbo.Dim_Region_SCD4 (
    Region_DURABLE_SK  INT           NOT NULL CONSTRAINT DF_Dim_Region_SCD4_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Region_SCD4)
                                     CONSTRAINT PK_Dim_Region_SCD4 PRIMARY KEY,
    RegionID_NK        INT           NOT NULL CONSTRAINT UQ_Dim_Region_SCD4_NK UNIQUE,
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Dim_Region_SCD4_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    RegionDescription  NVARCHAR(100) NULL,
    RegionCategory     NVARCHAR(100) NULL,
    RegionImportance   NVARCHAR(100) NULL,
    staging_raw_id_nk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Region_SCD4_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Region_SCD4_u DEFAULT SYSUTCDATETIME()   -- = start of validity of the current state
);
GO

IF OBJECT_ID(N'dbo.Dim_Region_SCD4_History', N'U') IS NULL
CREATE TABLE dbo.Dim_Region_SCD4_History (
    Region_TABLE_SK        INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Dim_Region_SCD4_History PRIMARY KEY,
    Region_DURABLE_SK_FK   INT           NOT NULL,   -- no FK: a deleted member's history outlives it
    RegionID_NK            INT           NOT NULL,
    SOR_SK_FK              INT           NOT NULL,
    RegionDescription      NVARCHAR(100) NULL,
    RegionCategory         NVARCHAR(100) NULL,
    RegionImportance       NVARCHAR(100) NULL,
    staging_raw_id_nk      INT           NOT NULL,
    ValidFrom              DATETIME2(3)  NOT NULL,
    ValidTo                DATETIME2(3)  NOT NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_Dim_Region_SCD4_History_NK' AND object_id = OBJECT_ID(N'dbo.Dim_Region_SCD4_History'))
    CREATE INDEX IX_Dim_Region_SCD4_History_NK ON dbo.Dim_Region_SCD4_History (RegionID_NK, ValidFrom);
GO

/* ------------------------------ Dim_Shippers_SCD1 -------------------------- */
/* SCD1 with delete: overwrite in place, members missing from the source are deleted */
IF OBJECT_ID(N'dbo.Dim_Shippers_SCD1', N'U') IS NULL
CREATE TABLE dbo.Dim_Shippers_SCD1 (
    Shipper_DURABLE_SK INT           NOT NULL CONSTRAINT DF_Dim_Shippers_SCD1_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Shippers_SCD1)
                                     CONSTRAINT PK_Dim_Shippers_SCD1 PRIMARY KEY,
    ShipperID_NK       INT           NOT NULL CONSTRAINT UQ_Dim_Shippers_SCD1_NK UNIQUE,
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Dim_Shippers_SCD1_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    CompanyName        NVARCHAR(200) NULL,
    Phone              NVARCHAR(50)  NULL,
    staging_raw_id_nk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Shippers_SCD1_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Shippers_SCD1_u DEFAULT SYSUTCDATETIME()
);
GO

/* ------------------------------ Dim_Suppliers_SCD3 ------------------------ */
/* SCD3 with delete: SCD1 MERGE (update / insert / delete) + one tracked attribute, City,
   kept as current and prior value. When City changes: City_Prior = old City_Current, City_Current = new value. */
IF OBJECT_ID(N'dbo.Dim_Suppliers_SCD3', N'U') IS NULL
CREATE TABLE dbo.Dim_Suppliers_SCD3 (
    Supplier_DURABLE_SK INT          NOT NULL CONSTRAINT DF_Dim_Suppliers_SCD3_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Suppliers_SCD3)
                                     CONSTRAINT PK_Dim_Suppliers_SCD3 PRIMARY KEY,
    SupplierID_NK      INT           NOT NULL CONSTRAINT UQ_Dim_Suppliers_SCD3_NK UNIQUE,
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Dim_Suppliers_SCD3_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    CompanyName        NVARCHAR(200) NULL,
    ContactName        NVARCHAR(200) NULL,
    ContactTitle       NVARCHAR(200) NULL,
    Address            NVARCHAR(300) NULL,
    City_Current       NVARCHAR(100) NULL,
    City_Prior         NVARCHAR(100) NULL,
    City_Prior_ValidTo CHAR(8)       NULL,      -- yyyymmdd: last day City_Prior was valid
    Region             NVARCHAR(100) NULL,
    PostalCode         NVARCHAR(50)  NULL,
    Country            NVARCHAR(100) NULL,
    Phone              NVARCHAR(50)  NULL,
    Fax                NVARCHAR(50)  NULL,
    HomePage           NVARCHAR(MAX) NULL,
    staging_raw_id_nk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Suppliers_SCD3_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Suppliers_SCD3_u DEFAULT SYSUTCDATETIME()
);
GO

/* ------------------------------ Dim_Territories_SCD4 (+ history) ----------- */
/* SCD4: current table + history table of prior states, linked by the durable key */
IF OBJECT_ID(N'dbo.Dim_Territories_SCD4', N'U') IS NULL
CREATE TABLE dbo.Dim_Territories_SCD4 (
    Territory_DURABLE_SK  INT           NOT NULL CONSTRAINT DF_Dim_Territories_SCD4_SK DEFAULT (NEXT VALUE FOR dbo.seq_Dim_Territories_SCD4)
                                        CONSTRAINT PK_Dim_Territories_SCD4 PRIMARY KEY,
    TerritoryID_NK        NVARCHAR(20)  NOT NULL CONSTRAINT UQ_Dim_Territories_SCD4_NK UNIQUE,
    SOR_SK_FK             INT           NOT NULL CONSTRAINT FK_Dim_Territories_SCD4_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    TerritoryDescription  NVARCHAR(200) NULL,
    TerritoryCode         NVARCHAR(20)  NULL,
    RegionID_NK           INT           NULL,
    staging_raw_id_nk     INT           NOT NULL,
    created_at            DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Territories_SCD4_c DEFAULT SYSUTCDATETIME(),
    updated_at            DATETIME2(3)  NOT NULL CONSTRAINT DF_Dim_Territories_SCD4_u DEFAULT SYSUTCDATETIME()   -- = start of validity of the current state
);
GO

IF OBJECT_ID(N'dbo.Dim_Territories_SCD4_History', N'U') IS NULL
CREATE TABLE dbo.Dim_Territories_SCD4_History (
    Territory_TABLE_SK       INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Dim_Territories_SCD4_History PRIMARY KEY,
    Territory_DURABLE_SK_FK  INT           NOT NULL,   -- no FK: a deleted member's history outlives it
    TerritoryID_NK           NVARCHAR(20)  NOT NULL,
    SOR_SK_FK                INT           NOT NULL,
    TerritoryDescription     NVARCHAR(200) NULL,
    TerritoryCode            NVARCHAR(20)  NULL,
    RegionID_NK              INT           NULL,
    staging_raw_id_nk        INT           NOT NULL,
    ValidFrom                DATETIME2(3)  NOT NULL,
    ValidTo                  DATETIME2(3)  NOT NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_Dim_Territories_SCD4_History_NK' AND object_id = OBJECT_ID(N'dbo.Dim_Territories_SCD4_History'))
    CREATE INDEX IX_Dim_Territories_SCD4_History_NK ON dbo.Dim_Territories_SCD4_History (TerritoryID_NK, ValidFrom);
GO

/* ------------------------------ Dim_Date (static calendar) ------------------ */
/* One row per calendar day, 1900-01-01 .. 9999-12-31 (2,958,464 rows). Generated once here;
   the pipeline never touches it, so it needs no daily refresh. Date_SK is the smart key yyyymmdd.
   Names are generated with SET LANGUAGE English so they do not depend on the server locale. */
IF OBJECT_ID(N'dbo.Dim_Date', N'U') IS NULL
CREATE TABLE dbo.Dim_Date (
    Date_SK            INT          NOT NULL CONSTRAINT PK_Dim_Date PRIMARY KEY,   -- yyyymmdd
    FullDate           DATE         NOT NULL CONSTRAINT UQ_Dim_Date_FullDate UNIQUE,
    [Year]             SMALLINT     NOT NULL,
    [Quarter]          TINYINT      NOT NULL,
    QuarterName        CHAR(2)      NOT NULL,
    [Month]            TINYINT      NOT NULL,
    MonthName          VARCHAR(9)   NOT NULL,
    MonthNameShort     CHAR(3)      NOT NULL,
    YearMonth          CHAR(7)      NOT NULL,   -- yyyy-MM
    [Day]              TINYINT      NOT NULL,
    DayOfWeek          TINYINT      NOT NULL,   -- 1 = Monday .. 7 = Sunday (ISO)
    DayName            VARCHAR(9)   NOT NULL,
    DayOfYear          SMALLINT     NOT NULL,
    ISOWeek            TINYINT      NOT NULL,
    IsWeekend          BIT          NOT NULL,
    IsLeapYear         BIT          NOT NULL,
    FirstDayOfMonth    DATE         NOT NULL,
    LastDayOfMonth     DATE         NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM dbo.Dim_Date)
BEGIN
    SET LANGUAGE English;
    SET DATEFIRST 1;
    DECLARE @first DATE = '1900-01-01', @last DATE = '9999-12-31';
    DECLARE @days INT = DATEDIFF(DAY, @first, @last) + 1;

    WITH n0 AS (SELECT 1 AS x UNION ALL SELECT 1),                       -- 2
         n1 AS (SELECT 1 AS x FROM n0 a CROSS JOIN n0 b),                -- 4
         n2 AS (SELECT 1 AS x FROM n1 a CROSS JOIN n1 b),                -- 16
         n3 AS (SELECT 1 AS x FROM n2 a CROSS JOIN n2 b),                -- 256
         n4 AS (SELECT 1 AS x FROM n3 a CROSS JOIN n3 b),                -- 65,536
         n5 AS (SELECT 1 AS x FROM n4 a CROSS JOIN n2 b CROSS JOIN n2 c),-- 16,777,216
         nums AS (SELECT TOP (@days) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n FROM n5),
         d AS (SELECT DATEADD(DAY, n, @first) AS dt FROM nums)
    INSERT INTO dbo.Dim_Date WITH (TABLOCK)
        (Date_SK, FullDate, [Year], [Quarter], QuarterName, [Month], MonthName, MonthNameShort, YearMonth, [Day],
         DayOfWeek, DayName, DayOfYear, ISOWeek, IsWeekend, IsLeapYear, FirstDayOfMonth, LastDayOfMonth)
    SELECT YEAR(dt) * 10000 + MONTH(dt) * 100 + DAY(dt), dt, YEAR(dt), DATEPART(QUARTER, dt),
           'Q' + CAST(DATEPART(QUARTER, dt) AS CHAR(1)), MONTH(dt), DATENAME(MONTH, dt), LEFT(DATENAME(MONTH, dt), 3),
           CONVERT(CHAR(7), dt, 126), DAY(dt), DATEPART(WEEKDAY, dt), DATENAME(WEEKDAY, dt), DATEPART(DAYOFYEAR, dt),
           DATEPART(ISO_WEEK, dt), CASE WHEN DATEPART(WEEKDAY, dt) >= 6 THEN 1 ELSE 0 END,
           CASE WHEN (YEAR(dt) % 4 = 0 AND YEAR(dt) % 100 <> 0) OR YEAR(dt) % 400 = 0 THEN 1 ELSE 0 END,
           DATEFROMPARTS(YEAR(dt), MONTH(dt), 1), EOMONTH(dt)
    FROM d
    OPTION (MAXDOP 1);
END;
GO

/* ------------------------------ Fact_Orders (SNAPSHOT) --------------------- */
IF OBJECT_ID(N'dbo.Fact_Orders', N'U') IS NULL
CREATE TABLE dbo.Fact_Orders (
    Fact_Orders_SK       BIGINT      NOT NULL CONSTRAINT DF_Fact_Orders_SK DEFAULT (NEXT VALUE FOR dbo.seq_Fact_Orders)
                                     CONSTRAINT PK_Fact_Orders PRIMARY KEY,
    OrderID_NK           INT         NOT NULL,
    ProductID_NK         INT         NOT NULL,
    Customer_TABLE_SK    INT         NOT NULL CONSTRAINT FK_Fact_Orders_Customer REFERENCES dbo.Dim_Customers_SCD2 (Customer_TABLE_SK),
    Employee_DURABLE_SK  INT         NOT NULL,   -- no FK: Dim_Employees_SCD1 deletes members
    Product_TABLE_SK     INT         NOT NULL CONSTRAINT FK_Fact_Orders_Product  REFERENCES dbo.Dim_Products_SCD2 (Product_TABLE_SK),
    Shipper_DURABLE_SK   INT         NOT NULL,   -- no FK: Dim_Shippers_SCD1 deletes members
    Territory_DURABLE_SK INT         NOT NULL,   -- no FK: Dim_Territories_SCD4 deletes members
    OrderDate            DATE        NOT NULL,
    RequiredDate         DATE        NULL,
    ShippedDate          DATE        NULL,
    OrderDate_SK         INT         NOT NULL CONSTRAINT FK_Fact_Orders_OrderDate    REFERENCES dbo.Dim_Date (Date_SK),
    RequiredDate_SK      INT         NULL     CONSTRAINT FK_Fact_Orders_RequiredDate REFERENCES dbo.Dim_Date (Date_SK),
    ShippedDate_SK       INT         NULL     CONSTRAINT FK_Fact_Orders_ShippedDate  REFERENCES dbo.Dim_Date (Date_SK),
    UnitPrice            DECIMAL(19,4) NOT NULL,
    Quantity             INT         NOT NULL,
    Discount             DECIMAL(9,4) NOT NULL,
    LineTotal            DECIMAL(19,4) NOT NULL,   -- UnitPrice * Quantity * (1 - Discount)
    Freight_Allocated    DECIMAL(19,4) NOT NULL,   -- order freight spread over lines pro-rata to LineTotal
    SOR_SK_FK            INT         NOT NULL CONSTRAINT FK_Fact_Orders_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_sk    INT         NOT NULL,
    created_at           DATETIME2(3) NOT NULL CONSTRAINT DF_Fact_Orders_c DEFAULT SYSUTCDATETIME(),
    updated_at           DATETIME2(3) NOT NULL CONSTRAINT DF_Fact_Orders_u DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_Fact_Orders_NK UNIQUE (OrderID_NK, ProductID_NK)
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_Fact_Orders_OrderDate' AND object_id = OBJECT_ID(N'dbo.Fact_Orders'))
    CREATE INDEX IX_Fact_Orders_OrderDate ON dbo.Fact_Orders (OrderDate);
GO

/* ------------------------------ Fact_Error --------------------------------- */
IF OBJECT_ID(N'dbo.Fact_Error', N'U') IS NULL
CREATE TABLE dbo.Fact_Error (
    Fact_Error_SK      BIGINT        NOT NULL CONSTRAINT DF_Fact_Error_SK DEFAULT (NEXT VALUE FOR dbo.seq_Fact_Error)
                                     CONSTRAINT PK_Fact_Error PRIMARY KEY,
    OrderID_NK         INT           NOT NULL,
    ProductID_NK       INT           NOT NULL,
    CustomerID_NK      NVARCHAR(10)  NULL,
    EmployeeID_NK      INT           NULL,
    ShipVia_NK         INT           NULL,
    TerritoryID_NK     NVARCHAR(20)  NULL,
    OrderDate          DATE          NULL,
    UnitPrice          DECIMAL(19,4) NULL,
    Quantity           INT           NULL,
    Discount           DECIMAL(9,4)  NULL,
    error_reason       NVARCHAR(500) NOT NULL,   -- ';'-separated list of failed lookups
    SOR_SK_FK          INT           NOT NULL CONSTRAINT FK_Fact_Error_SOR REFERENCES dbo.Dim_SOR (SOR_SK),
    staging_raw_id_sk  INT           NOT NULL,
    created_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Fact_Error_c DEFAULT SYSUTCDATETIME(),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_Fact_Error_u DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_Fact_Error_NK UNIQUE (OrderID_NK, ProductID_NK)
);
GO

/* databases created before SCD4 deletes: drop the foreign keys that a delete would violate */
IF OBJECT_ID(N'dbo.FK_Fact_Orders_Territory', N'F') IS NOT NULL
    ALTER TABLE dbo.Fact_Orders DROP CONSTRAINT FK_Fact_Orders_Territory;
IF OBJECT_ID(N'dbo.FK_Dim_Region_SCD4_History_cur', N'F') IS NOT NULL
    ALTER TABLE dbo.Dim_Region_SCD4_History DROP CONSTRAINT FK_Dim_Region_SCD4_History_cur;
IF OBJECT_ID(N'dbo.FK_Dim_Territories_SCD4_History_cur', N'F') IS NOT NULL
    ALTER TABLE dbo.Dim_Territories_SCD4_History DROP CONSTRAINT FK_Dim_Territories_SCD4_History_cur;
GO
