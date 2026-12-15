"""End-to-end tests of the dimensional pipeline against a real SQL Server.

Run with the Docker database up (see README):  ``pytest -m integration``

* A throw-away database ``ORDER_DDS_TEST`` is created once per test session from the three
  scripts in ``infrastructure_initiation/`` and dropped at the end.
* The data is cleared before every test, so tests do not depend on each other.
* Every test is skipped automatically when SQL Server is unreachable or no password is set.
* The pipeline is driven through ``DimensionalDataFlow`` / ``tasks`` with small seeded workbooks.
"""
from __future__ import annotations

import copy
import datetime as dt
import itertools
import re
from pathlib import Path

import pandas as pd
import pytest

pyodbc = pytest.importorskip("pyodbc")

import utils  # noqa: E402  (tests/conftest.py puts the repository root on sys.path)
from pipeline_dimensional_data import config, tasks  # noqa: E402
from pipeline_dimensional_data.flow import DimensionalDataFlow  # noqa: E402

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "sql_server_config.cfg"
TEST_DB = "ORDER_DDS_TEST"
START, END = "1996-01-01", "1998-12-31"

# every table that holds pipeline data, children first (foreign keys), cleared before each test
FACT_AND_DIM_TABLES = [
    "Fact_Orders", "Fact_Error",
    "Dim_Region_SCD4_History", "Dim_Territories_SCD4_History",
    "Dim_Categories_SCD1", "Dim_Customers_SCD2", "Dim_Employees_SCD1", "Dim_Products_SCD2",
    "Dim_Region_SCD4", "Dim_Shippers_SCD1", "Dim_Suppliers_SCD3", "Dim_Territories_SCD4",
]
AUDIT_TABLES = ["audit.quarantine", "audit.task_logs", "audit.pipeline_runs"]
# tables compared before / after a run (data and keys, never Dim_Date / Dim_SOR)
SNAPSHOT_TABLES = FACT_AND_DIM_TABLES


# --------------------------------------------------------------------------- #
# database fixtures
# --------------------------------------------------------------------------- #
class Db:
    """Small helper around one autocommit connection to the test database."""

    def __init__(self, cfg: dict):
        self.conn = utils.get_connection(cfg, autocommit=True)
        self.conn.cursor().execute("SET LOCK_TIMEOUT 15000")  # fail instead of hanging on a leaked lock

    def execute(self, sql: str, *params) -> None:
        self.conn.cursor().execute(sql, *params)

    def rows(self, sql: str, *params) -> list[tuple]:
        cursor = self.conn.cursor()
        cursor.execute(sql, *params)
        return [tuple(row) for row in cursor.fetchall()]

    def scalar(self, sql: str, *params):
        return self.rows(sql, *params)[0][0]

    def close(self) -> None:
        self.conn.close()


def _run_ddl(cfg: dict, database: str) -> None:
    """Run the three DDL scripts (split on GO, autocommit) with ORDER_DDS replaced by ``database``."""
    conn = utils.get_connection(cfg, database="master", autocommit=True)
    try:
        cursor = conn.cursor()
        for name in utils.DDL_SCRIPTS:
            script = utils.read_sql_file(str(utils.INFRASTRUCTURE_DIR / name))
            script = re.sub(rf"\b{utils.DDL_TEMPLATE_DATABASE}\b", database, script)
            for batch in utils.split_sql_batches(script):
                cursor.execute(batch)
                while cursor.nextset():
                    pass
    finally:
        conn.close()


def _drop_database(cfg: dict, database: str) -> None:
    utils.validate_identifier(database, "database")
    conn = utils.get_connection(cfg, database="master", autocommit=True)
    try:
        conn.cursor().execute(
            f"IF DB_ID(N'{database}') IS NOT NULL BEGIN "
            f"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
            f"DROP DATABASE [{database}]; END"
        )
    finally:
        conn.close()


@pytest.fixture(scope="session")
def server_cfg() -> dict:
    """Docker-mode connection settings; skips the whole module when SQL Server is unreachable."""
    utils.load_env_file()
    try:
        cfg = utils.parse_db_config(str(CONFIG_PATH), "docker")
        cfg["login_timeout"] = 5
        utils.get_connection(cfg, database="master", autocommit=True).close()
    except (ValueError, pyodbc.Error) as exc:
        pytest.skip(f"SQL Server is not reachable or not configured: {exc}")
    return cfg


@pytest.fixture(scope="session")
def test_cfg(server_cfg):
    """Create ORDER_DDS_TEST, point the pipeline at it, and drop it again at the end."""
    _drop_database(server_cfg, TEST_DB)  # leftovers of a crashed run
    _run_ddl(server_cfg, TEST_DB)
    patch = pytest.MonkeyPatch()
    patch.setenv("MSSQL_DATABASE", TEST_DB)  # DimensionalDataFlow reads this through parse_db_config
    cfg = {**server_cfg, "database": TEST_DB, "login_timeout": 30}
    yield cfg
    patch.undo()
    _drop_database(server_cfg, TEST_DB)


@pytest.fixture(scope="session")
def db(test_cfg):
    helper = Db(test_cfg)
    yield helper
    helper.close()


@pytest.fixture(autouse=True)
def clean_db(db):
    """Empty every data and audit table before each test (Dim_SOR and Dim_Date stay)."""
    for table in AUDIT_TABLES:  # children first
        db.execute(f"DELETE FROM {table}")
    for table in FACT_AND_DIM_TABLES:
        db.execute(f"DELETE FROM dbo.{table}")
    for table in config.STAGING_TABLES.values():
        db.execute(f"TRUNCATE TABLE dbo.{table}")


# --------------------------------------------------------------------------- #
# seeded data (small DataFrames -> Excel workbook -> pipeline)
# --------------------------------------------------------------------------- #
def _frame(columns: list[str], rows: list[tuple]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=columns, dtype=object)


def d(text: str) -> dt.date:
    return dt.date.fromisoformat(text)


def base_data() -> dict[str, pd.DataFrame]:
    """A small, valid data set. Orders 10250-10252 are built to end up in Fact_Error."""
    return {
        "Categories": _frame(["CategoryID", "CategoryName", "Description"], [
            (1, "Beverages", "Soft drinks, coffees, teas"),
            (2, "Condiments", "Sweet and savory sauces"),
        ]),
        "Customers": _frame(
            ["CustomerID", "CompanyName", "ContactName", "ContactTitle", "Address", "City", "Region",
             "PostalCode", "Country", "Phone", "Fax"], [
                ("ALFKI", "Alfreds Futterkiste", "Maria Anders", "Sales Representative", "Obere Str. 57",
                 "Berlin", None, "12209", "Germany", "030-0074321", "030-0076545"),
                ("ANATR", "Ana Trujillo Emparedados", "Ana Trujillo", "Owner", "Avda. de la Constitucion 2222",
                 "Mexico D.F.", None, "05021", "Mexico", "(5) 555-4729", "(5) 555-3745"),
                ("BONAP", "Bon app", "Laurence Lebihan", "Owner", "12 rue des Bouchers",
                 "Marseille", None, "13008", "France", "91.24.45.40", "91.24.45.41"),
            ]),
        "Employees": _frame(
            ["EmployeeID", "LastName", "FirstName", "Title", "TitleOfCourtesy", "BirthDate", "HireDate",
             "Address", "City", "Region", "PostalCode", "Country", "HomePhone", "Extension", "Notes",
             "ReportsTo", "PhotoPath"], [
                (1, "Davolio", "Nancy", "Sales Representative", "Ms.", d("1968-12-08"), d("1992-05-01"),
                 "507 20th Ave. E.", "Seattle", "WA", "98122", "USA", "(206) 555-9857", "5467", "Notes 1", 2, None),
                (2, "Fuller", "Andrew", "Vice President", "Dr.", d("1952-02-19"), d("1992-08-14"),
                 "908 W. Capital Way", "Tacoma", "WA", "98401", "USA", "(206) 555-9482", "3457", "Notes 2", None, None),
                (3, "Leverling", "Janet", "Sales Representative", "Ms.", d("1963-08-30"), d("1992-04-01"),
                 "722 Moss Bay Blvd.", "Kirkland", "WA", "98033", "USA", "(206) 555-3412", "3355", "Notes 3", 2, None),
                (4, "Peacock", "Margaret", "Sales Representative", "Mrs.", d("1958-09-19"), d("1993-05-03"),
                 "4110 Old Redmond Rd.", "Redmond", "WA", "98052", "USA", "(206) 555-8122", "5176", "Notes 4", 2, None),
                (9, "Dodsworth", "Anne", "Sales Representative", "Ms.", d("1966-01-27"), d("1994-11-15"),
                 "7 Houndstooth Rd.", "London", None, "WG2 7LT", "UK", "(71) 555-4444", "452", "Notes 9", 2, None),
            ]),
        "OrderDetails": _frame(["OrderID", "ProductID", "UnitPrice", "Quantity", "Discount"], [
            (10248, 1, 14.0, 12, 0.0),
            (10248, 2, 9.8, 10, 0.0),
            (10249, 3, 18.6, 9, 0.0),
            (10250, 99, 7.7, 10, 0.0),   # unknown product AND unknown customer
            (10251, 98, 16.8, 6, 0.0),   # unknown product only
            (10252, 1, 14.0, 5, 0.0),    # unknown customer only
        ]),
        "Orders": _frame(
            ["OrderID", "CustomerID", "EmployeeID", "OrderDate", "RequiredDate", "ShippedDate", "ShipVia",
             "Freight", "ShipName", "ShipAddress", "ShipCity", "ShipRegion", "ShipPostalCode", "ShipCountry",
             "TerritoryID"], [
                (10248, "ALFKI", 1, d("1996-07-04"), d("1996-08-01"), d("1996-07-16"), 1, 32.38,
                 "Vins et alcools", "59 rue de l'Abbaye", "Reims", None, "51100", "France", "01581"),
                (10249, "ANATR", 2, d("1996-07-05"), d("1996-08-16"), d("1996-07-10"), 2, 11.61,
                 "Toms Spezialitaten", "Luisenstr. 48", "Munster", None, "44087", "Germany", "02116"),
                (10250, "ZZZZZ", 1, d("1996-07-08"), d("1996-08-05"), d("1996-07-12"), 1, 65.83,
                 "Hanari Carnes", "Rua do Paco 67", "Rio de Janeiro", "RJ", "05454", "Brazil", "01581"),
                (10251, "ALFKI", 2, d("1996-07-08"), d("1996-08-05"), d("1996-07-15"), 2, 41.34,
                 "Victuailles en stock", "2 rue du Commerce", "Lyon", None, "69004", "France", "98004"),
                (10252, "QQQQQ", 1, d("1996-07-09"), d("1996-08-06"), d("1996-07-11"), 1, 51.30,
                 "Supremes delices", "Boulevard Tirou 255", "Charleroi", None, "6000", "Belgium", "01581"),
            ]),
        "Products": _frame(
            ["ProductID", "ProductName", "SupplierID", "CategoryID", "QuantityPerUnit", "UnitPrice",
             "UnitsInStock", "UnitsOnOrder", "ReorderLevel", "Discontinued"], [
                (1, "Chai", 1, 1, "10 boxes x 20 bags", 18.0, 39, 0, 10, False),
                (2, "Chang", 1, 1, "24 - 12 oz bottles", 19.0, 17, 40, 25, False),
                (3, "Aniseed Syrup", 2, 2, "12 - 550 ml bottles", 10.0, 13, 70, 25, False),
            ]),
        "Region": _frame(["RegionID", "RegionDescription", "RegionCategory", "RegionImportance"], [
            (1, "Eastern", "East coast", "High"),
            (2, "Western", "West coast", "Medium"),
        ]),
        "Shippers": _frame(["ShipperID", "CompanyName", "Phone"], [
            (1, "Speedy Express", "(503) 555-9831"),
            (2, "United Package", "(503) 555-3199"),
            (3, "Federal Shipping", "(503) 555-9931"),
        ]),
        "Suppliers": _frame(
            ["SupplierID", "CompanyName", "ContactName", "ContactTitle", "Address", "City", "Region",
             "PostalCode", "Country", "Phone", "Fax", "HomePage"], [
                (1, "Exotic Liquids", "Charlotte Cooper", "Purchasing Manager", "49 Gilbert St.", "London",
                 None, "EC1 4SD", "UK", "(171) 555-2222", None, None),
                (2, "New Orleans Cajun Delights", "Shelley Burke", "Order Administrator", "P.O. Box 78934",
                 "New Orleans", "LA", "70117", "USA", "(100) 555-4822", None, None),
            ]),
        "Territories": _frame(["TerritoryID", "TerritoryDescription", "TerritoryCode", "RegionID"], [
            ("01581", "Westboro", "01581", 1),
            ("02116", "Boston", "02116", 1),
            ("98004", "Bellevue", "98004", 2),
        ]),
    }


def set_value(data: dict, sheet: str, key_column: str, key, column: str, value) -> None:
    frame = data[sheet]
    mask = frame[key_column] == key
    assert mask.any(), f"{sheet}: no row with {key_column} = {key!r}"
    frame.loc[mask, column] = value


def drop_row(data: dict, sheet: str, key_column: str, key) -> None:
    frame = data[sheet]
    assert (frame[key_column] == key).any(), f"{sheet}: no row with {key_column} = {key!r}"
    data[sheet] = frame[frame[key_column] != key].reset_index(drop=True)


@pytest.fixture
def run(test_cfg, tmp_path):
    """``run(data)`` writes the data as a workbook and runs the whole flow on it."""
    counter = itertools.count(1)

    def _run(data: dict, start: str = START, end: str = END) -> dict:
        path = tmp_path / f"source_{next(counter)}.xlsx"
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            for sheet, frame in data.items():
                frame.to_excel(writer, sheet_name=sheet, index=False)
        flow = DimensionalDataFlow(config_path=str(CONFIG_PATH), mode="docker", source_file=str(path))
        return flow.exec(start, end)

    return _run


@pytest.fixture
def loaded(run) -> dict:
    """A first full load has succeeded; returns a private copy of the data that was loaded."""
    data = base_data()
    result = run(copy.deepcopy(data))
    assert result["success"], result
    return data


def task_row(db: Db, execution_id: str, task_name: str) -> tuple:
    rows = db.rows(
        "SELECT rows_read, rows_inserted, rows_updated, rows_deleted, status FROM audit.task_logs "
        "WHERE execution_id = ? AND task_name = ?", execution_id, task_name)
    assert len(rows) == 1, f"expected one task_logs row for {task_name}, found {len(rows)}"
    return rows[0]


def snapshot(db: Db) -> dict[str, list[tuple]]:
    """Every row of every data table (ordered by the first column), to compare before / after."""
    return {table: db.rows(f"SELECT * FROM dbo.{table} ORDER BY 1") for table in SNAPSHOT_TABLES}


# --------------------------------------------------------------------------- #
# 1. full load
# --------------------------------------------------------------------------- #
def test_full_load_populates_dimensions_fact_and_audit(db, run):
    result = run(base_data())
    assert result["success"], result
    assert result["failed_task"] is None

    run_row = db.rows("SELECT status, ended_at FROM audit.pipeline_runs WHERE execution_id = ?",
                      result["execution_id"])
    assert run_row[0][0] == "SUCCESS" and run_row[0][1] is not None

    expected_counts = {
        "Dim_Categories_SCD1": 2, "Dim_Customers_SCD2": 3, "Dim_Employees_SCD1": 5, "Dim_Products_SCD2": 3,
        "Dim_Region_SCD4": 2, "Dim_Shippers_SCD1": 3, "Dim_Suppliers_SCD3": 2, "Dim_Territories_SCD4": 3,
    }
    for table, expected in expected_counts.items():
        assert db.scalar(f"SELECT COUNT(*) FROM dbo.{table}") == expected, table
    # a first load creates no history
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Region_SCD4_History") == 0
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Territories_SCD4_History") == 0
    # every SCD2 member has exactly one current version
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Customers_SCD2 WHERE IsCurrent = 1") == 3
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Products_SCD2 WHERE IsCurrent = 1") == 3

    assert db.scalar("SELECT COUNT(*) FROM dbo.Fact_Orders") == 3
    assert db.scalar("SELECT COUNT(*) FROM dbo.Fact_Error") == 3
    line_total = db.scalar("SELECT LineTotal FROM dbo.Fact_Orders WHERE OrderID_NK = 10248 AND ProductID_NK = 1")
    assert float(line_total) == pytest.approx(14.0 * 12 * (1 - 0.0))

    # lineage: every dimension row points to its system of record and a staging row
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Categories_SCD1 c JOIN dbo.Dim_SOR s ON s.SOR_SK = c.SOR_SK_FK "
                     "WHERE s.staging_raw_table_name = 'Staging_Raw_Categories' AND c.staging_raw_id_nk > 0") == 2


# --------------------------------------------------------------------------- #
# 2. SCD transitions (task sheet, step 6)
# --------------------------------------------------------------------------- #
def test_scd1_overwrite_keeps_durable_key(db, run, loaded):
    before = db.rows("SELECT Category_DURABLE_SK, Description FROM dbo.Dim_Categories_SCD1 WHERE CategoryID_NK = 1")[0]
    set_value(loaded, "Categories", "CategoryID", 1, "Description", "Changed description")
    result = run(loaded)
    assert result["success"], result

    after = db.rows("SELECT Category_DURABLE_SK, Description FROM dbo.Dim_Categories_SCD1 WHERE CategoryID_NK = 1")[0]
    assert after[0] == before[0], "durable key must not change"
    assert after[1] == "Changed description"
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Categories_SCD1") == 2
    _, inserted, updated, deleted, status = task_row(db, result["execution_id"], "update_dim:Dim_Categories_SCD1")
    assert (inserted, updated, deleted, status) == (0, 1, 0, "SUCCESS")


def test_scd1_category_is_never_deleted(db, run, loaded):
    drop_row(loaded, "Categories", "CategoryID", 2)
    result = run(loaded)
    assert result["success"], result
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Categories_SCD1 WHERE CategoryID_NK = 2") == 1


def test_scd1_with_delete_removes_missing_members(db, run, loaded):
    drop_row(loaded, "Employees", "EmployeeID", 9)
    drop_row(loaded, "Shippers", "ShipperID", 3)
    result = run(loaded)
    assert result["success"], result

    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Employees_SCD1 WHERE EmployeeID_NK = 9") == 0
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Employees_SCD1") == 4
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Shippers_SCD1 WHERE ShipperID_NK = 3") == 0
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Shippers_SCD1") == 2
    assert task_row(db, result["execution_id"], "update_dim:Dim_Employees_SCD1")[3] == 1
    assert task_row(db, result["execution_id"], "update_dim:Dim_Shippers_SCD1")[3] == 1


def test_quarantined_row_never_deletes_a_member(db, run, loaded):
    # employee 9 is still in the source but invalid (1 of 5 rows = 20%, exactly at the limit): it is
    # quarantined, and "no valid staging row" must NOT be mistaken for "member was removed"
    set_value(loaded, "Employees", "EmployeeID", 9, "LastName", None)
    result = run(loaded)
    assert result["success"], result
    assert db.scalar("SELECT COUNT(*) FROM audit.quarantine WHERE source_table = 'Staging_Raw_Employees'") == 1
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Employees_SCD1 WHERE EmployeeID_NK = 9") == 1
    assert task_row(db, result["execution_id"], "update_dim:Dim_Employees_SCD1")[3] == 0


def test_scd1_employee_reports_to_is_mapped(db, loaded):
    assert db.scalar("SELECT ReportsTo_NK FROM dbo.Dim_Employees_SCD1 WHERE EmployeeID_NK = 1") == 2
    assert db.scalar("SELECT ReportsTo_NK FROM dbo.Dim_Employees_SCD1 WHERE EmployeeID_NK = 2") is None


def test_scd2_new_version_reuses_durable_key(db, run, loaded):
    set_value(loaded, "Customers", "CustomerID", "ALFKI", "City", "Munich")
    set_value(loaded, "Products", "ProductID", 1, "UnitPrice", 20.0)
    result = run(loaded)
    assert result["success"], result

    customers = db.rows(
        "SELECT Customer_TABLE_SK, Customer_DURABLE_SK, City, IsCurrent, ValidFrom, ValidTo "
        "FROM dbo.Dim_Customers_SCD2 WHERE CustomerID_NK = 'ALFKI' ORDER BY Customer_TABLE_SK")
    assert len(customers) == 2
    old, new = customers
    assert old[1] == new[1], "both versions share the durable key"
    assert old[0] != new[0]
    assert (old[2], bool(old[3]), old[5] is not None) == ("Berlin", False, True)
    assert (new[2], bool(new[3]), new[5]) == ("Munich", True, None)
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Customers_SCD2 WHERE CustomerID_NK = 'ALFKI' AND IsCurrent = 1") == 1
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Customers_SCD2") == 4  # untouched members are not versioned

    products = db.rows(
        "SELECT Product_DURABLE_SK, UnitPrice, IsCurrent FROM dbo.Dim_Products_SCD2 "
        "WHERE ProductID_NK = 1 ORDER BY Product_TABLE_SK")
    assert len(products) == 2 and products[0][0] == products[1][0]
    assert [float(p[1]) for p in products] == [18.0, 20.0]
    assert [bool(p[2]) for p in products] == [False, True]
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Products_SCD2 WHERE ProductID_NK = 1 AND IsCurrent = 1") == 1

    _, inserted, updated, _, _ = task_row(db, result["execution_id"], "update_dim:Dim_Customers_SCD2")
    assert (inserted, updated) == (1, 1)  # one version created, one version expired


def test_scd2_member_removed_from_source_is_expired(db, run, loaded):
    drop_row(loaded, "Customers", "CustomerID", "BONAP")  # BONAP has no orders
    result = run(loaded)
    assert result["success"], result
    rows = db.rows("SELECT IsCurrent, ValidTo FROM dbo.Dim_Customers_SCD2 WHERE CustomerID_NK = 'BONAP'")
    assert len(rows) == 1 and not rows[0][0] and rows[0][1] is not None


def test_scd3_keeps_prior_city_and_its_date(db, run, loaded):
    first = db.rows("SELECT City_Current, City_Prior, City_Prior_ValidTo FROM dbo.Dim_Suppliers_SCD3 WHERE SupplierID_NK = 1")[0]
    assert first == ("London", None, None)

    set_value(loaded, "Suppliers", "SupplierID", 1, "City", "Paris")
    assert run(loaded)["success"]
    current, prior, valid_to = db.rows(
        "SELECT City_Current, City_Prior, City_Prior_ValidTo FROM dbo.Dim_Suppliers_SCD3 WHERE SupplierID_NK = 1")[0]
    assert (current, prior) == ("Paris", "London")
    assert re.fullmatch(r"\d{8}", valid_to)
    assert abs((dt.date.today() - dt.datetime.strptime(valid_to, "%Y%m%d").date()).days) <= 2

    # a change of another column must not touch City_Prior / City_Prior_ValidTo
    set_value(loaded, "Suppliers", "SupplierID", 1, "Phone", "(171) 555-0000")
    assert run(loaded)["success"]
    row = db.rows("SELECT City_Current, City_Prior, City_Prior_ValidTo, Phone FROM dbo.Dim_Suppliers_SCD3 "
                  "WHERE SupplierID_NK = 1")[0]
    assert row == ("Paris", "London", valid_to, "(171) 555-0000")


def test_scd3_supplier_removed_from_source_is_deleted(db, run, loaded):
    drop_row(loaded, "Suppliers", "SupplierID", 2)
    set_value(loaded, "Products", "ProductID", 3, "SupplierID", 1)  # keep the product data consistent
    result = run(loaded)
    assert result["success"], result
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Suppliers_SCD3 WHERE SupplierID_NK = 2") == 0
    assert task_row(db, result["execution_id"], "update_dim:Dim_Suppliers_SCD3")[3] == 1


def test_scd4_archives_the_old_state(db, run, loaded):
    region_before = db.rows("SELECT Region_DURABLE_SK, RegionDescription FROM dbo.Dim_Region_SCD4 WHERE RegionID_NK = 2")[0]
    set_value(loaded, "Region", "RegionID", 2, "RegionDescription", "Far West")
    set_value(loaded, "Territories", "TerritoryID", "01581", "TerritoryDescription", "Westborough")
    result = run(loaded)
    assert result["success"], result

    region_now = db.rows("SELECT Region_DURABLE_SK, RegionDescription FROM dbo.Dim_Region_SCD4 WHERE RegionID_NK = 2")[0]
    assert region_now == (region_before[0], "Far West")
    history = db.rows("SELECT Region_DURABLE_SK_FK, RegionDescription, ValidFrom, ValidTo "
                      "FROM dbo.Dim_Region_SCD4_History WHERE RegionID_NK = 2")
    assert len(history) == 1
    assert history[0][0] == region_before[0] and history[0][1] == region_before[1]
    assert history[0][2] <= history[0][3]
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Region_SCD4_History WHERE RegionID_NK = 1") == 0

    territory = db.rows("SELECT TerritoryDescription FROM dbo.Dim_Territories_SCD4 WHERE TerritoryID_NK = '01581'")
    assert territory == [("Westborough",)]
    t_history = db.rows("SELECT TerritoryDescription FROM dbo.Dim_Territories_SCD4_History WHERE TerritoryID_NK = '01581'")
    assert t_history == [("Westboro",)]  # TerritoryID is text: leading zero survives
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Territories_SCD4_History") == 1

    _, inserted, updated, deleted, _ = task_row(db, result["execution_id"], "update_dim:Dim_Region_SCD4")
    assert (inserted, updated, deleted) == (1, 1, 0)  # one archived row, one updated member


def test_scd4_member_removed_from_source_is_archived_then_deleted(db, run, loaded):
    drop_row(loaded, "Territories", "TerritoryID", "98004")
    result = run(loaded)
    assert result["success"], result

    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Territories_SCD4 WHERE TerritoryID_NK = '98004'") == 0
    assert db.rows("SELECT TerritoryDescription FROM dbo.Dim_Territories_SCD4_History "
                   "WHERE TerritoryID_NK = '98004'") == [("Bellevue",)]   # last state archived
    _, inserted, updated, deleted, _ = task_row(db, result["execution_id"], "update_dim:Dim_Territories_SCD4")
    assert (inserted, updated, deleted) == (1, 0, 1)   # one archived row, one deleted member

    again = run(loaded)                                  # already gone: nothing happens
    assert task_row(db, again["execution_id"], "update_dim:Dim_Territories_SCD4")[1:4] == (0, 0, 0)


# --------------------------------------------------------------------------- #
# 3. Fact_Error routing
# --------------------------------------------------------------------------- #
def test_unresolved_keys_go_to_fact_error_not_fact_orders(db, loaded):
    errors = {(o, p): reason for o, p, reason in db.rows(
        "SELECT OrderID_NK, ProductID_NK, error_reason FROM dbo.Fact_Error")}
    assert set(errors) == {(10250, 99), (10251, 98), (10252, 1)}

    assert "CUSTOMER_NOT_FOUND:ZZZZZ" in errors[(10250, 99)]
    assert "PRODUCT_NOT_FOUND:99" in errors[(10250, 99)]
    assert "PRODUCT_NOT_FOUND:98" in errors[(10251, 98)] and "CUSTOMER_NOT_FOUND" not in errors[(10251, 98)]
    assert "CUSTOMER_NOT_FOUND:QQQQQ" in errors[(10252, 1)] and "PRODUCT_NOT_FOUND" not in errors[(10252, 1)]

    assert db.scalar("SELECT COUNT(*) FROM dbo.Fact_Orders WHERE OrderID_NK IN (10250, 10251, 10252)") == 0
    good = db.rows("SELECT OrderID_NK, ProductID_NK FROM dbo.Fact_Orders ORDER BY 1, 2")
    assert good == [(10248, 1), (10248, 2), (10249, 3)]


def test_lines_of_a_quarantined_order_are_reported_as_quarantined(db, run, loaded):
    data = copy.deepcopy(loaded)
    set_value(data, "Orders", "OrderID", 10248, "Freight", -1)   # step 3 rule: Freight >= 0
    result = run(data)
    assert result["success"], result

    errors = dict(((o, p), r) for o, p, r in db.rows(
        "SELECT OrderID_NK, ProductID_NK, error_reason FROM dbo.Fact_Error WHERE OrderID_NK = 10248"))
    assert set(errors) == {(10248, 1), (10248, 2)}
    assert all(r == "ORDER_QUARANTINED:10248" for r in errors.values()), errors
    assert db.scalar("SELECT COUNT(*) FROM dbo.Fact_Orders WHERE OrderID_NK = 10248") == 0


# --------------------------------------------------------------------------- #
# 4. audit
# --------------------------------------------------------------------------- #
def test_one_task_log_row_per_task_with_counters(db, run):
    data = base_data()
    result = run(copy.deepcopy(data))
    assert result["success"], result

    expected = (
        [f"load_staging:{t}" for t in config.STAGING_TABLES.values()]
        + [f"validate_staging:{t}" for t in config.STAGING_TABLES.values()]
        + [f"update_dim:{dim['table']}" for dim in config.DIMENSIONS]
        + [f"update_fact:{config.FACT['table']}", f"update_fact_error:{config.FACT_ERROR['table']}"]
    )
    logged = db.rows("SELECT task_name, status, ended_at FROM audit.task_logs WHERE execution_id = ?",
                     result["execution_id"])
    assert sorted(name for name, _, _ in logged) == sorted(expected), "exactly one row per task"
    assert all(status == "SUCCESS" and ended is not None for _, status, ended in logged)

    for sheet, table in config.STAGING_TABLES.items():
        rows_read, rows_inserted, *_ = task_row(db, result["execution_id"], f"load_staging:{table}")
        assert rows_read == rows_inserted == len(data[sheet]), table
        v_read, *_ = task_row(db, result["execution_id"], f"validate_staging:{table}")
        assert v_read == len(data[sheet]), table
    for name in [n for n in expected if n.startswith(("update_dim:", "update_fact"))]:
        assert None not in task_row(db, result["execution_id"], name)[:4], f"{name}: counters must be filled"


# --------------------------------------------------------------------------- #
# 5. idempotency
# --------------------------------------------------------------------------- #
def test_second_run_changes_nothing_and_keeps_surrogate_keys(db, run, loaded):
    before = snapshot(db)
    result = run(copy.deepcopy(loaded))
    assert result["success"], result

    rows = db.rows(
        "SELECT task_name, rows_inserted, rows_updated, rows_deleted FROM audit.task_logs "
        "WHERE execution_id = ? AND (task_name LIKE 'update_dim:%' OR task_name LIKE 'update_fact%')",
        result["execution_id"])
    assert len(rows) == len(config.DIMENSIONS) + 2
    for name, inserted, updated, deleted in rows:
        assert (inserted, updated, deleted) == (0, 0, 0), name

    after = snapshot(db)
    assert after == before, "second run must not change any row, surrogate key or timestamp"


# --------------------------------------------------------------------------- #
# 6. halt on bad data
# --------------------------------------------------------------------------- #
def test_invalid_staging_table_halts_the_run_and_changes_no_dimension(db, run, loaded):
    before = snapshot(db)

    bad = copy.deepcopy(loaded)
    bad["Categories"] = _frame(["CategoryID", "CategoryName", "Description"], [
        (1, "Beverages", "Soft drinks, coffees, teas"),
        (2, "Condiments", "Sweet and savory sauces"),
        (3, "Confections", "Desserts and candies"),
        (4, None, "name missing"),
        (5, None, "name missing"),   # 2 of 5 invalid = 40% > 20%
    ])
    result = run(bad)

    assert result["success"] is False
    assert result["failed_task"] == "validate_staging:Staging_Raw_Categories"
    run_row = db.rows("SELECT status, error_message FROM audit.pipeline_runs WHERE execution_id = ?",
                      result["execution_id"])[0]
    assert run_row[0] == "FAILED" and run_row[1]

    statuses = dict(db.rows("SELECT task_name, status FROM audit.task_logs WHERE execution_id = ?",
                            result["execution_id"]))
    assert statuses["validate_staging:Staging_Raw_Categories"] == "FAILED"
    downstream = [f"update_dim:{dim['table']}" for dim in config.DIMENSIONS] + [
        f"update_fact:{config.FACT['table']}", f"update_fact_error:{config.FACT_ERROR['table']}"]
    for name in downstream:
        assert statuses[name] == "SKIPPED", name

    assert snapshot(db) == before, "no dimension or fact table may change when the run halts"
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Categories_SCD1") == 2


def _statuses(db: Db, execution_id: str) -> dict:
    return dict(db.rows("SELECT task_name, status FROM audit.task_logs WHERE execution_id = ?", execution_id))


def test_step2_wrong_type_stops_the_run_before_staging_is_replaced(db, run, loaded):
    before = snapshot(db)
    staged_before = db.scalar("SELECT COUNT(*) FROM dbo.Staging_Raw_OrderDetails")

    bad = copy.deepcopy(loaded)
    set_value(bad, "OrderDetails", "ProductID", 2, "Quantity", "ten")
    result = run(bad)

    assert result["success"] is False
    assert result["failed_task"] == "load_staging:Staging_Raw_OrderDetails"
    error = db.scalar("SELECT error_message FROM audit.task_logs WHERE execution_id = ? AND task_name = ?",
                      result["execution_id"], "load_staging:Staging_Raw_OrderDetails")
    assert "step TYPES" in error and "Quantity='ten'" in error

    statuses = _statuses(db, result["execution_id"])
    for table in config.STAGING_TABLES.values():   # step 3 never ran
        assert statuses[f"validate_staging:{table}"] == "SKIPPED", table
    assert db.scalar("SELECT COUNT(*) FROM dbo.Staging_Raw_OrderDetails") == staged_before
    assert db.scalar("SELECT COUNT(*) FROM audit.quarantine WHERE execution_id = ?", result["execution_id"]) == 0
    assert snapshot(db) == before


def test_step1_missing_column_stops_the_run(db, run, loaded):
    before = snapshot(db)
    bad = copy.deepcopy(loaded)
    bad["Categories"] = bad["Categories"].drop(columns=["Description"])
    result = run(bad)

    assert result["success"] is False
    assert result["failed_task"] == "load_staging:Staging_Raw_Categories"
    error = db.scalar("SELECT error_message FROM audit.task_logs WHERE execution_id = ? AND task_name = ?",
                      result["execution_id"], "load_staging:Staging_Raw_Categories")
    assert "step COLUMNS" in error and "missing column Description" in error
    statuses = _statuses(db, result["execution_id"])
    assert all(status == "SKIPPED" for name, status in statuses.items()
               if name != "load_staging:Staging_Raw_Categories")
    assert snapshot(db) == before


def test_steps3_and_4_quarantine_rows_and_record_the_step(db, run, loaded):
    data = copy.deepcopy(loaded)
    set_value(data, "Employees", "EmployeeID", 9, "LastName", None)              # step 3: RULES
    details = data["OrderDetails"]
    data["OrderDetails"] = pd.concat([details, details.iloc[[0]]], ignore_index=True)  # step 4: KEYS
    result = run(data)
    assert result["success"], result

    steps = dict(db.rows("SELECT source_table, JSON_VALUE(error_details, '$.step') FROM audit.quarantine "
                         "WHERE execution_id = ?", result["execution_id"]))
    assert steps == {"Staging_Raw_Employees": "RULES", "Staging_Raw_OrderDetails": "KEYS"}
    # the duplicate line is quarantined, so the fact still has one row for that key
    order_id, product_id = int(details.iloc[0]["OrderID"]), int(details.iloc[0]["ProductID"])
    assert db.scalar("SELECT COUNT(*) FROM dbo.Fact_Orders WHERE OrderID_NK = ? AND ProductID_NK = ?",
                     order_id, product_id) == 1


# --------------------------------------------------------------------------- #
# 7. atomic rollback
# --------------------------------------------------------------------------- #
def test_failing_dimension_script_leaves_the_dimension_unchanged(db, test_cfg, loaded, tmp_path):
    before = db.rows("SELECT * FROM dbo.Dim_Categories_SCD1 ORDER BY 1")
    broken = tmp_path / "broken_dim.sql"
    broken.write_text(
        "SET NOCOUNT ON;\n"
        "UPDATE {database}.{schema}.{table} SET CategoryName = 'BROKEN';\n"
        "THROW 50001, N'simulated failure after changing rows', 1;\n",
        encoding="utf-8")
    dim = {"table": "Dim_Categories_SCD1", "staging_table": "Staging_Raw_Categories", "scd": "SCD1",
           "sql": str(broken)}  # an absolute path replaces the queries folder

    execution_id = utils.generate_uuid()
    conn = utils.get_connection(test_cfg)  # autocommit off, like the pipeline
    try:
        conn.cursor().execute(
            "INSERT INTO audit.pipeline_runs (execution_id, start_date_param, end_date_param) VALUES (?, ?, ?)",
            execution_id, d(START), d(END))
        conn.commit()
        result = tasks.update_dimension(conn, dim, execution_id)
    finally:
        conn.close()

    assert result["success"] is False
    assert "simulated failure" in result["error"]
    assert db.rows("SELECT * FROM dbo.Dim_Categories_SCD1 ORDER BY 1") == before
    assert db.scalar("SELECT COUNT(*) FROM dbo.Dim_Categories_SCD1 WHERE CategoryName = 'BROKEN'") == 0
    # the audit row is committed separately, so it survives the rollback
    status, message = db.rows("SELECT status, error_message FROM audit.task_logs WHERE execution_id = ?",
                              execution_id)[0]
    assert status == "FAILED" and "simulated failure" in message
