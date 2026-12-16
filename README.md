# DS206_Project2_Group4 – Dimensional Data Pipeline (ORDER_DDS)

DS 206 Group Project #2, Group 4.

A Python + SQL Server pipeline that loads the Northwind-style workbook `data/raw_data_source.xlsx` into the
dimensional data store **ORDER_DDS**. Every run: reload staging (Orders and their OrderDetails only for
OrderDate in `[start_date, end_date]`, both ends inclusive; the master-data sheets in full; every staged row is stamped with the run's `execution_id`, `start_date_param` and
`end_date_param`) → validate with Pydantic → update the 8 dimensions
(SCD1–SCD4) → MERGE the order lines of a date window into `Fact_Orders`, and route lines whose keys do not resolve
to `Fact_Error`. Every step is one transaction and is written to the `audit` schema and to a log file.

```
raw_data_source.xlsx
   │  (10 sheets)
   ▼
Staging_Raw_<Sheet>  ──►  Pydantic validation  ──►  Dim_* (SCD1 / SCD2 / SCD3 / SCD4)  ──►  Fact_Orders
 truncate + reload        bad rows → audit.quarantine                                     └─►  Fact_Error
                          > 20 % bad → run halts
                     every task: one transaction + a row in audit.task_logs + a line in logs/*.txt
```

**Team:** Silva (ssilvardanyan): Docker, DDL, fact SQL, integration, README · Natali (NataMinasyan): config, utils,
logger, CLI · Milena (Milena-Sargsyan): Pydantic validators · Anahit Mehrabyan: dimension SQL, integration tests ·
Anahit (anazaretian): tasks, flow, config.

---

## Contents
1. [Dimensional model (Group 4)](#1-dimensional-model-group-4)
2. [Repository layout](#2-repository-layout)
3. [Setup](#3-setup)
4. [Running the pipeline](#4-running-the-pipeline)
5. [Data quality rules](#5-data-quality-rules)
6. [Audit schema](#6-audit-schema)
7. [Logging](#7-logging)
8. [Testing](#8-testing)
9. [Design decisions](#9-design-decisions)
10. [Troubleshooting](#10-troubleshooting)
11. [Power BI dashboard (bonus)](#11-power-bi-dashboard-bonus)

---

## 1. Dimensional model (Group 4)

| Table | Type | Keys / notes |
|---|---|---|
| `Dim_Categories_SCD1` | SCD1, no delete | `Category_DURABLE_SK`, `CategoryID_NK`; overwrite in place |
| `Dim_Customers_SCD2` | SCD2 | `Customer_TABLE_SK` (one per version), `Customer_DURABLE_SK` (one per customer), `CustomerID_NK`, `ValidFrom` / `ValidTo` (NULL = current) / `IsCurrent`; all attributes tracked |
| `Dim_Employees_SCD1` | SCD1 with delete | `Employee_DURABLE_SK`, `EmployeeID_NK`, `ReportsTo_NK` |
| `Dim_Products_SCD2` | SCD2 | `Product_TABLE_SK`, `Product_DURABLE_SK`, `ProductID_NK`; tracked: ProductName, SupplierID_NK, CategoryID_NK, QuantityPerUnit, UnitPrice, Discontinued |
| `Dim_Region_SCD4` | SCD4 with delete (a removed member is archived to history, then deleted) | current table + `Dim_Region_SCD4_History` (old state, `ValidFrom` / `ValidTo`) |
| `Dim_Shippers_SCD1` | SCD1 with delete | `Shipper_DURABLE_SK`, `ShipperID_NK` |
| `Dim_Suppliers_SCD3` | SCD3 with delete | tracked attribute **City**: `City_Current`, `City_Prior`, `City_Prior_ValidTo` (yyyymmdd) |
| `Dim_Territories_SCD4` | SCD4 with delete (a removed member is archived to history, then deleted) | current table + `Dim_Territories_SCD4_History`; `TerritoryID_NK` is text (`01581`) |
| `Dim_Date` | static calendar | `Date_SK` = yyyymmdd, 1900-01-01 … 9999-12-31, generated once by the DDL |
| `Dim_SOR` | lineage | one row per staging table; every dimension / fact row points to it (`SOR_SK_FK`) |
| `Fact_Orders` | SNAPSHOT | grain = one order line (`OrderID_NK` + `ProductID_NK`, unique); see below |
| `Fact_Error` | error fact | valid order lines whose natural keys do not resolve, with `error_reason` |

**`Fact_Orders` columns:** `Customer_TABLE_SK`, `Product_TABLE_SK` (current SCD2 versions), `Employee_DURABLE_SK`,
`Shipper_DURABLE_SK`, `Territory_DURABLE_SK`, `OrderDate` / `RequiredDate` / `ShippedDate` and their `*_SK` date keys,
`UnitPrice`, `Quantity`, `Discount`, `LineTotal` = UnitPrice × Quantity × (1 − Discount), `Freight_Allocated` (the
order's freight split over its lines pro-rata to `LineTotal`; the parts add up to the order's freight),
`SOR_SK_FK`, `staging_raw_id_sk`.

**`Fact_Error.error_reason`** lists every failed lookup, separated by `;`, for example
`CUSTOMER_NOT_FOUND:ZZZZZ;PRODUCT_NOT_FOUND:99`. Possible reasons: `ORDER_NOT_FOUND`, `CUSTOMER_NOT_FOUND`,
`EMPLOYEE_NOT_FOUND`, `SHIPPER_NOT_FOUND`, `TERRITORY_NOT_FOUND`, `PRODUCT_NOT_FOUND`.

---

## 2. Repository layout

```
README.md
main.py                         CLI entry point
utils.py                        config, connections, SQL templating, dates, Excel reading, local DB bootstrap
logger.py                       logger with execution_id on every line
sql_server_config.cfg           connection settings ([local], [docker]) and pipeline settings ([pipeline])
requirements.txt                pinned Python dependencies (Python 3.12)
.env.example                    template for .env (SQL Server password, port); .env itself is git-ignored
data/raw_data_source.xlsx       source workbook (10 sheets)
docker/
  docker-compose.yml            SQL Server 2022 + one-shot init job + optional pipeline container
  init_db.sh                    runs the three DDL scripts inside the init container
  Dockerfile.pipeline           image for running main.py in Docker
  inspect_last_run.sql          summary of the latest run (status, tasks, quarantine, Fact_Error, counts)
infrastructure_initiation/
  dimensional_db_creation.sql       CREATE DATABASE
  staging_raw_table_creation.sql    10 staging tables
  dimensional_db_table_creation.sql sequences, Dim_SOR, Dim_Date, dimensions, facts, audit schema
pipeline_dimensional_data/
  config.py                     staging tables, dimensions (with SCD type and script), fact scripts, order
  validators.py                 Pydantic models + validate_staging_table (quarantine / halt)
  tasks.py                      atomic, audited tasks (load, validate, update_dimension, update_fact, update_fact_error)
  flow.py                       DimensionalDataFlow: runs the tasks in order, stops at the first failure
  queries/
    update_dim_<Dimension>_SCD<n>.sql   one script per dimension (8)
    update_fact.sql                     Fact_Orders MERGE
    update_fact_error.sql               Fact_Error MERGE
tests/
  conftest.py, test_utils.py, test_validators.py, test_tasks.py, test_flow.py   unit tests (no database)
  test_integration.py                                                          end-to-end tests (Docker SQL Server)
logs/
  logs_dimensional_data_pipeline.txt   written at runtime
dashboard/
  group4_dashboard.pbix         Power BI dashboard on ORDER_DDS_DOCKER (bonus)
```

---

## 3. Setup

### 3.1 SQL Server in Docker (recommended)

Requirements: Docker Desktop (on Apple-silicon Macs enable *Use Rosetta for x86/amd64 emulation*).

```bash
cp .env.example .env          # then set your own MSSQL_SA_PASSWORD (≥ 8 chars, upper + lower + digit + symbol)
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml logs sqlserver-init
```

The `sqlserver-init` job waits until SQL Server is healthy, then runs
`dimensional_db_creation.sql` → `staging_raw_table_creation.sql` → `dimensional_db_table_creation.sql`
against the database **`ORDER_DDS_DOCKER`**. The scripts are idempotent, so `up -d` can be repeated safely.
The first start takes about a minute because `Dim_Date` (≈ 2.96 M rows) is generated once.

Connection settings for SSMS / Azure Data Studio / DBeaver / VS Code:

| Setting | Value |
|---|---|
| Server | `localhost,14333` (port from `MSSQL_PORT` in `.env`) |
| Authentication | SQL login, user `sa`, password from `.env` |
| Database | `ORDER_DDS_DOCKER` |
| Encryption | trust server certificate (dev certificate) |

Stop with `docker compose --env-file .env -f docker/docker-compose.yml down` (data is kept in the volume
`sqlserver_data`; add `-v` to delete it).

### 3.2 SQL Server installed locally (alternative)

`--mode local` uses section `[local]` of `sql_server_config.cfg` (default: `localhost`, Windows authentication,
database **`ORDER_DDS`**). On the first run `main.py` creates the database and all tables itself from
`infrastructure_initiation/` if they are missing. For SQL authentication set `auth = sql`, `username`, and the
environment variable `LOCAL_MSSQL_PASSWORD`.

### 3.3 Python environment

Python **3.12** and the **Microsoft ODBC Driver 18 for SQL Server**:
- Windows: [ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server)
- macOS: `brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release && HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18`
- Linux: [Install the ODBC driver on Linux](https://learn.microsoft.com/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server)

```bash
python3.12 -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3.4 Configuration

`sql_server_config.cfg` holds the connection settings; **passwords are never stored in it**. Every value can be
overridden by an environment variable (the variable wins). `main.py` also reads `.env` from the repository root.

| Mode | Section | Database | Environment overrides |
|---|---|---|---|
| `docker` | `[docker]` | `ORDER_DDS_DOCKER` on `localhost,14333` | `MSSQL_SERVER`, `MSSQL_PORT`, `MSSQL_DATABASE`, `MSSQL_AUTH`, `MSSQL_USER`, `MSSQL_SA_PASSWORD`, `MSSQL_DRIVER` |
| `local` | `[local]` | `ORDER_DDS` | `LOCAL_MSSQL_SERVER`, `LOCAL_MSSQL_PORT`, `LOCAL_MSSQL_DATABASE`, `LOCAL_MSSQL_AUTH`, `LOCAL_MSSQL_USER`, `LOCAL_MSSQL_PASSWORD`, `LOCAL_MSSQL_DRIVER` |

`[pipeline]`: `source_file = data/raw_data_source.xlsx`, `max_invalid_ratio = 0.20`.

---

## 4. Running the pipeline

```bash
# SQL Server in Docker, full date range of the source data
python main.py --mode docker --start_date=1996-07-01 --end_date=1998-05-31

# local SQL Server (default mode)
python main.py --start_date=1996-07-01 --end_date=1998-05-31

# only the orders of Q1 1997, another workbook, more detail in the log
python main.py --mode docker --start_date=1997-01-01 --end_date=1997-03-31 --source data/other.xlsx --log-level DEBUG

# the pipeline itself inside Docker (no local Python / ODBC needed)
docker compose --env-file .env -f docker/docker-compose.yml --profile app run --rm pipeline \
    --start_date=1996-07-01 --end_date=1998-05-31
```

| Argument | Required | Meaning |
|---|---|---|
| `--start_date` | yes | first `OrderDate` (inclusive), `YYYY-MM-DD` |
| `--end_date` | yes | last `OrderDate` (inclusive), `YYYY-MM-DD`; must not be before `--start_date` |
| `--mode` | no | `local` or `docker`; default: environment variable `PIPELINE_MODE`, else `local` |
| `--config` | no | connection config file (default `sql_server_config.cfg`) |
| `--source` | no | source workbook (default `source_file` from `[pipeline]`) |
| `--log-level` | no | `DEBUG`, `INFO` (default), `WARNING`, `ERROR`, `CRITICAL` |

| Exit code | Meaning |
|---|---|
| `0` | every task succeeded |
| `1` | the pipeline failed (a task failed; the rest were skipped) |
| `2` | bad arguments or configuration (e.g. invalid date, missing password) |

**Task order** (30 tasks). A task runs only if every task before it succeeded; after the first failure the
remaining tasks are logged as `SKIPPED` and the run is `FAILED`.

1. `load_staging:<table>` × 10: truncate the staging table and insert the sheet
2. `validate_staging:<table>` × 10: Pydantic validation, quarantine, halt above 20 % invalid rows
3. `update_dim:` Dim_Categories_SCD1 → Dim_Region_SCD4 → Dim_Territories_SCD4 → Dim_Shippers_SCD1 →
   Dim_Suppliers_SCD3 → Dim_Employees_SCD1 → Dim_Customers_SCD2 → Dim_Products_SCD2
4. `update_fact:Fact_Orders`: order lines with `OrderDate` in the window
5. `update_fact_error:Fact_Error`

Dimensions are always loaded in full; the date window only limits which order lines are merged into the facts.

**After a run**, in your SQL client (database `ORDER_DDS_DOCKER`) open `docker/inspect_last_run.sql`, or:

```bash
docker exec -i ds206-g4-sqlserver sh -c '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -W -d ORDER_DDS_DOCKER' < docker/inspect_last_run.sql
```

Expected result for the full range with the provided workbook: all 30 tasks `SUCCESS`, 2,155 rows in
`Fact_Orders`, 0 in `Fact_Error`, 0 quarantined. Running the same command again reports 0 inserted / updated /
deleted for every dimension and fact (idempotency).

---

## 5. Data quality rules

Validation runs right after staging and **before** any dimension or fact script
(`pipeline_dimensional_data/validators.py`). Models are strict: no `"5"` → 5, no bool-as-int, no ISO string as a
date; unknown columns are rejected; whitespace is stripped; control characters other than tab / CR / LF are
rejected; text length is capped at the staging column size.

| Model | Staging table | Rules |
|---|---|---|
| CategoryRecord | Staging_Raw_Categories | CategoryID key; CategoryName required |
| CustomerRecord | Staging_Raw_Customers | CustomerID `^[A-Z0-9]{1,10}$`; CompanyName and Country required; PostalCode / Phone / Fax formats |
| EmployeeRecord | Staging_Raw_Employees | EmployeeID key; LastName, FirstName required; BirthDate ≤ today; HireDate ≤ today + 1 year; HireDate > BirthDate; age at hire ≥ 16; ReportsTo ≠ EmployeeID; Extension digits only |
| OrderDetailRecord | Staging_Raw_OrderDetails | OrderID, ProductID keys; UnitPrice > 0; Quantity ≥ 1; 0 ≤ Discount ≤ 1 |
| OrderRecord | Staging_Raw_Orders | OrderID key; OrderDate required, 1900-01-01 … today; ShippedDate in the same range; RequiredDate ≤ today + 1 year; RequiredDate ≥ OrderDate; ShippedDate ≥ OrderDate; Freight ≥ 0; CustomerID, EmployeeID, ShipVia, TerritoryID type-checked but nullable (a missing / unknown key goes to `Fact_Error`, it is not quarantined) |
| ProductRecord | Staging_Raw_Products | ProductID key; ProductName required; UnitPrice and stock counters ≥ 0; Discontinued is a real bool |
| RegionRecord | Staging_Raw_Region | RegionID key; RegionDescription required |
| ShipperRecord | Staging_Raw_Shippers | ShipperID key; CompanyName required; Phone format |
| SupplierRecord | Staging_Raw_Suppliers | SupplierID key; CompanyName and Country required; PostalCode / Phone / Fax formats |
| TerritoryRecord | Staging_Raw_Territories | TerritoryID alphanumeric; TerritoryDescription required; RegionID > 0 |

Batch rule: a primary key may appear only once per staging table; the first valid occurrence wins.

Validation runs **step by step**, and a step only runs if the steps before it passed:

| Step | Where | Checks | On failure |
|---|---|---|---|
| 1 COLUMNS | `load_staging`, before staging is touched | the sheet has exactly the model's columns | load task FAILED, run stops, staging keeps its previous content |
| 2 TYPES | `load_staging`, before staging is touched | every non-empty cell has its column's type (whole number, number, date, text, true/false) | load task FAILED with row, column and value; run stops |
| 3 RULES | `validate_staging` | required values, formats, ranges, cross-field rules (Pydantic) | row quarantined, `error_details.step = "RULES"` |
| 4 KEYS | `validate_staging` | duplicate primary keys among rows that passed step 3 | row quarantined, `error_details.step = "KEYS"` |

After steps 3–4 the batch halts if more than `max_invalid_ratio` of the rows are invalid.

**Severity and handling**

| Case | Severity | What happens |
|---|---|---|
| Error on a primary-key field (null, wrong type, duplicate) | `CRITICAL` | row quarantined |
| Any other rule broken | `ERROR` | row quarantined |
| Staging table is empty, or invalid rows > `max_invalid_ratio` (0.20) | – | **halt**: the task rolls back, the run is `FAILED`, every later task is `SKIPPED`, no dimension or fact changes |

A quarantined row is copied to `audit.quarantine` (record as JSON + field-level reasons), flagged
`is_quarantined = 1` in staging (every SQL script ignores flagged rows), and logged as a warning:

```
WARNING | <execution_id> | ...tasks | QUARANTINED Staging_Raw_OrderDetails row 1 key=OrderID=10508, ProductID=39 severity=ERROR: Quantity: Input should be greater than or equal to 1
```

---

## 6. Audit schema

| Table | Columns |
|---|---|
| `audit.pipeline_runs` | `execution_id` (UUID, PK), `start_date_param`, `end_date_param`, `started_at`, `ended_at`, `status` (RUNNING / SUCCESS / FAILED), `error_message` |
| `audit.task_logs` | `task_log_id`, `execution_id` (FK), `task_name`, `source_table`, `target_table`, `started_at`, `ended_at`, `rows_read`, `rows_inserted`, `rows_updated`, `rows_deleted`, `rows_quarantined`, `status` (RUNNING / SUCCESS / FAILED / SKIPPED), `error_message` |
| `audit.quarantine` | `quarantine_id`, `execution_id` (FK), `source_table`, `staging_raw_id_sk`, `record_json`, `error_details`, `quarantined_at` |

The `RUNNING` row of a task is committed before the task starts and closed after it, so the audit trail survives
a rolled-back task.

Useful queries:

```sql
-- last runs
SELECT TOP 10 execution_id, status, start_date_param, end_date_param, started_at, ended_at, error_message
FROM audit.pipeline_runs ORDER BY started_at DESC;

-- tasks of the last run
SELECT task_name, status, rows_read, rows_inserted, rows_updated, rows_deleted, rows_quarantined, error_message
FROM audit.task_logs
WHERE execution_id = (SELECT TOP 1 execution_id FROM audit.pipeline_runs ORDER BY started_at DESC)
ORDER BY task_log_id;

-- failed tasks of all runs
SELECT r.started_at, t.task_name, t.error_message
FROM audit.task_logs t JOIN audit.pipeline_runs r ON r.execution_id = t.execution_id
WHERE t.status = 'FAILED' ORDER BY r.started_at DESC;

-- quarantined rows and their reasons
SELECT source_table, staging_raw_id_sk, error_details, quarantined_at FROM audit.quarantine ORDER BY quarantined_at DESC;

-- Fact_Error by reason
SELECT error_reason, COUNT(*) AS order_lines FROM dbo.Fact_Error GROUP BY error_reason ORDER BY order_lines DESC;
```

---

## 7. Logging

`logger.py` writes every record to the console and to `logs/logs_dimensional_data_pipeline.txt`
(rotating, 5 MB × 5 files):

```
%(asctime)s | %(levelname)-8s | %(execution_id)s | %(name)s | %(message)s
```

The `execution_id` of the run (the same UUID as in `audit.pipeline_runs`) is on every line, so a log line can be
joined to the audit tables. Example:

```
2026-12-13 18:23:02,314 | INFO     | 907119c8-ca5f-4743-95db-43fe66de5c6b | dimensional_data_pipeline.tasks | SUCCESS update_dim:Dim_Customers_SCD2 rows_read=91 rows_inserted=91 rows_updated=0 rows_deleted=0
```

---

## 8. Testing

```bash
pytest -m "not integration"     # unit tests, no database needed
pytest                          # everything; the integration tests need the Docker SQL Server (section 3.1)
pytest --cov                    # with coverage
```

The integration tests create a throw-away database `ORDER_DDS_TEST`, drop it at the end, and are skipped
automatically when SQL Server is unreachable.

| File | Tests | What it covers |
|---|---|---|
| `tests/test_utils.py` | 121 | config parsing (modes, env overrides, empty config → `ValueError`), connections (`pyodbc.Error` propagates), `read_sql_file` (`FileNotFoundError`), `render_sql` identifier checks (SQL injection), dates, `.env`, Excel cleaning, local DB bootstrap, logger, CLI exit codes |
| `tests/test_validators.py` | 245 | every model: valid record, wrong types, missing keys (CRITICAL), ranges, formats, extra columns; duplicates; quarantine and halt with a mocked connection; the real workbook has 0 false positives |
| `tests/test_tasks.py` | 12 | each task type: success path, rollback + FAILED audit on `pyodbc.Error`, missing SQL file, invalid parameters |
| `tests/test_flow.py` | 3 | task order, gating (later tasks not called, logged SKIPPED, run FAILED), exceptions, one UUID passed to every task |
| `tests/test_integration.py` | 16 | full load; every SCD transition (overwrite, delete, new SCD2 version with the same durable key, SCD3 prior value, SCD4 history); a quarantined row never deletes a member; `Fact_Error` reasons; one audit row per task; idempotency (no row, key or timestamp changes); halt above 20 %; rollback of a failing dimension script |

Total: 397 tests.

---

## 9. Design decisions

**Key naming.** `_NK` = natural key from the source; `_DURABLE_SK` = surrogate key of a member that never changes
(from a sequence); `_TABLE_SK` = surrogate key of one row / version (IDENTITY, SCD2 and SCD4 history only);
`SOR_SK_FK` → `Dim_SOR` (which staging table the row came from); `staging_raw_id_nk` / `staging_raw_id_sk` = the
staging row it was built from.

**SCD patterns** (`pipeline_dimensional_data/queries/`):
- *SCD1*: `MERGE` that overwrites changed attributes; *with delete* adds
  `WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (<any staging row for the key>) THEN DELETE`.
- *SCD2*: four steps in one script: (0) expire current versions whose key left the source, (1) expire changed
  versions, (2) insert new members with a new durable key, (3) insert a new version for changed or returning
  members, reusing the durable key of their latest version. A unique filtered index guarantees one
  `IsCurrent = 1` row per natural key.
- *SCD3*: `MERGE` where a change of `City` moves the old value to `City_Prior` and stamps `City_Prior_ValidTo`;
  changes of other columns leave the prior value untouched.
- *SCD4*: `MERGE` on the current table; the overwritten state is captured with `OUTPUT DELETED.*` and inserted
  into the `_History` table with its validity period.

**Change detection** is NULL-safe: `EXISTS (SELECT src.cols EXCEPT SELECT dst.cols)`.

**Idempotency.** Every script compares before it writes, so a second run with the same data changes 0 rows
(verified by the integration tests, including surrogate keys and timestamps).

**Atomicity.** Every task is one transaction: commit on success, rollback on any error. SQL scripts contain no
`GO`, `USE` or `BEGIN TRAN`; the Python task owns the transaction. Audit rows are committed separately so that they
survive a rollback.

**Safe deletes.** A "with delete" dimension deletes a member only if **no** staging row exists for its key,
quarantined rows included, so a row that is merely invalid never deletes a member.

**Fact snapshot.** `update_fact.sql` builds the order lines of the window, looks up the **current** SCD2 versions
and the durable keys of the SCD1 / SCD4 dimensions, computes the date keys, `LineTotal` and `Freight_Allocated`,
then `MERGE`s: new lines are inserted, changed lines updated, and lines in the window that disappeared or no longer
resolve are deleted. Those lines are written to `Fact_Error` by `update_fact_error.sql`, which also removes errors
that have been fixed by a later load (self-healing). Each order line is therefore in exactly one of the two tables.

**SQL injection.** Table and database names cannot be bound as parameters in T-SQL, so `render_sql` only accepts
identifiers matching `^[A-Za-z_][A-Za-z0-9_]*$`; all values are passed as bound parameters.

---

## 10. Troubleshooting

| Problem | Fix |
|---|---|
| `MSSQL_SA_PASSWORD` not set / exit code 2 "Missing required SQL Server settings ... password" | `cp .env.example .env` and set the password; run from the repository root |
| SQL Server container exits right after start | the password does not meet SQL Server's complexity rules; change it in `.env`, then `down -v` and `up -d` |
| Apple-silicon Mac: container does not start | Docker Desktop → Settings → General → enable *Use Rosetta for x86/amd64 emulation* |
| `Can't open lib 'ODBC Driver 18 for SQL Server'` | install the ODBC driver (section 3.3) |
| `Login timeout expired` / connection refused | the container is still starting: `docker compose --env-file .env -f docker/docker-compose.yml ps` until `healthy` |
| Port 14333 already in use | change `MSSQL_PORT` in `.env` and `port` in `[docker]` |
| `There is insufficient system memory` / error 17300 | give Docker Desktop more memory (Settings → Resources) or stop other containers |
| Tables missing in `ORDER_DDS_DOCKER` | `docker compose --env-file .env -f docker/docker-compose.yml logs sqlserver-init`, then `up -d` again (the scripts are idempotent) |
| Run `FAILED` at `validate_staging:...` | more than 20 % of that sheet is invalid; see `audit.quarantine` and the WARNING lines in the log |

---

## 11. Power BI dashboard (bonus)

`dashboard/group4_dashboard.pbix` reads the dimensional database `ORDER_DDS_DOCKER` from the Docker SQL Server
(import mode, so the data is saved in the file and the report opens without a database connection).
To refresh it against your own container: Home → Transform data → Data source settings → change the server
(for example `localhost,14333`) → Refresh.

| Page | Visuals | Slicers |
|---|---|---|
| Sales overview | 4 KPI cards, sales by category (bar), sales by month with 3-month average (line), share of sales by customer country (treemap) | Year, Category |
| Products & suppliers | 4 KPI cards, share of sales by discount level (donut), sales by supplier country (columns), share of sales sold with a discount by month (line) | Year, Supplier country |
| Employees & shipping | 4 KPI cards, late shipments % by employee (bar), freight by shipper (columns), sales by employee and year (matrix) | Year, Employee |
| Customer country detail (drill-through) | customers with orders, sales and late shipments % (table), where the country's sales come from (decomposition tree) | Year, Shipper |

- **Tooltip:** hovering a bar in *Sales ($) by category* shows the *Category tooltip* page (sales, orders,
  average order value and discounted share of that category).
- **Drill-through:** right-click a country in the treemap → *Drill through* → *Customer country detail*;
  the *Back* button returns to the overview.
- **Reset all slicers:** a button on every page.
- **Date Intelligence measures:** `m_Sales_YTD`, `m_Sales_QTD`, `m_Sales_MTD`, `m_Sales_PY`, `m_Sales_PY_YTD`,
  `m_Sales_YoY_%`, `m_Sales_YTD_YoY_%`, `m_Sales_PM`, `m_Sales_PMTD`, `m_Sales_Rolling_3M`,
  `m_Sales_Rolling_3M_Avg`, `m_Sales_Fiscal_YTD`.
- **CALCULATE() + FILTER() measures:** `m_Sales_Discontinued`, `m_Sales_Discounted`, `m_Sales_USA`,
  `m_Sales_Beverages`, `m_Orders_Late`, `m_Orders_Not_Shipped`, `m_Sales_Big_Orders`, `m_Sales_PY_YTD`.
- May 1998 contains only 6 days of orders, so it is marked as a partial month on the monthly line chart.
