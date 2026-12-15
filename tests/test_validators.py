"""Tests for pipeline_dimensional_data.validators (no database needed).

Run from the repository root:  pytest tests/test_validators.py
"""
import copy
import datetime as dt
import json
import re
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:  # lets plain `pytest` import the package without a conftest
    sys.path.insert(0, str(ROOT))

from pipeline_dimensional_data import validators as v  # noqa: E402

TODAY = dt.date.today()
D = Decimal

# --------------------------------------------------------------------------- #
# one valid record per staging table, typed the way pyodbc returns them:
# INT -> int, DECIMAL -> Decimal, DATE -> date, BIT -> bool, NVARCHAR -> str
# --------------------------------------------------------------------------- #
VALID = {
    "Staging_Raw_Categories": {"CategoryID": 1, "CategoryName": "Beverages", "Description": "Soft drinks, teas"},
    "Staging_Raw_Customers": {
        "CustomerID": "ALFKI", "CompanyName": "Alfreds Futterkiste", "ContactName": "Maria Anders",
        "ContactTitle": "Sales Representative", "Address": "Obere Str. 57", "City": "Berlin", "Region": None,
        "PostalCode": "12209", "Country": "Germany", "Phone": "030-0074321", "Fax": "030-0076545",
    },
    "Staging_Raw_Employees": {
        "EmployeeID": 1, "LastName": "Davolio", "FirstName": "Nancy", "Title": "Sales Representative",
        "TitleOfCourtesy": "Ms.", "BirthDate": dt.date(1948, 12, 8), "HireDate": dt.date(1992, 5, 1),
        "Address": "507 20th Ave. E.", "City": "Seattle", "Region": "WA", "PostalCode": "98122",
        "Country": "USA", "HomePhone": "(206) 555-9857", "Extension": "5467", "Notes": "BA in psychology",
        "ReportsTo": 2, "PhotoPath": "http://example.com/1.bmp",
    },
    "Staging_Raw_OrderDetails": {
        "OrderID": 10248, "ProductID": 11, "UnitPrice": D("14.0000"), "Quantity": 12, "Discount": D("0.0500"),
    },
    "Staging_Raw_Orders": {
        "OrderID": 10248, "CustomerID": "VINET", "EmployeeID": 5, "OrderDate": dt.date(1996, 7, 4),
        "RequiredDate": dt.date(1996, 8, 1), "ShippedDate": dt.date(1996, 7, 16), "ShipVia": 3,
        "Freight": D("32.3800"), "ShipName": "Vins et alcools", "ShipAddress": "59 rue de l'Abbaye",
        "ShipCity": "Reims", "ShipRegion": None, "ShipPostalCode": "51100", "ShipCountry": "France",
        "TerritoryID": "19713",
    },
    "Staging_Raw_Products": {
        "ProductID": 1, "ProductName": "Chai", "SupplierID": 1, "CategoryID": 1,
        "QuantityPerUnit": "10 boxes x 20 bags", "UnitPrice": D("18.0000"), "UnitsInStock": 39,
        "UnitsOnOrder": 0, "ReorderLevel": 10, "Discontinued": False,
    },
    "Staging_Raw_Region": {
        "RegionID": 1, "RegionDescription": "Eastern", "RegionCategory": "Gold", "RegionImportance": "High",
    },
    "Staging_Raw_Shippers": {"ShipperID": 1, "CompanyName": "Speedy Express", "Phone": "(503) 555-9831"},
    "Staging_Raw_Suppliers": {
        "SupplierID": 1, "CompanyName": "Exotic Liquids", "ContactName": "Charlotte Cooper",
        "ContactTitle": "Purchasing Manager", "Address": "49 Gilbert St.", "City": "London", "Region": None,
        "PostalCode": "EC1 4SD", "Country": "UK", "Phone": "(171) 555-2222", "Fax": None, "HomePage": None,
    },
    "Staging_Raw_Territories": {
        "TerritoryID": "01581", "TerritoryDescription": "Westboro", "TerritoryCode": "WE", "RegionID": 1,
    },
}
TABLES = sorted(VALID)
PK_CASES = [(t, f) for t in TABLES for f in v.MODELS[t].primary_key]


def good(table, **override):
    """A fresh valid record for ``table`` with some fields overridden."""
    record = copy.deepcopy(VALID[table])
    record.update(override)
    return record


def with_technical(record, row_id=1):
    """Add the three technical staging columns, as `SELECT *` returns them."""
    return {"staging_raw_id_sk": row_id, **record, "is_quarantined": False, "loaded_at": dt.datetime(2026, 12, 1)}


def rejects(table, **override):
    with pytest.raises(ValidationError):
        v.MODELS[table].model_validate(good(table, **override))


def accepts(table, **override):
    return v.MODELS[table].model_validate(good(table, **override))


# --------------------------------------------------------------------------- #
# registry and generic rules (every model)
# --------------------------------------------------------------------------- #
def test_registry_covers_all_ten_staging_tables():
    assert set(v.MODELS) == set(VALID) and len(v.MODELS) == 10
    for name in ("CategoryRecord", "CustomerRecord", "EmployeeRecord", "OrderDetailRecord", "OrderRecord",
                 "ProductRecord", "RegionRecord", "ShipperRecord", "SupplierRecord", "TerritoryRecord"):
        assert hasattr(v, name)


def test_primary_keys_match_the_contract():
    keys = {t: v.MODELS[t].primary_key for t in v.MODELS}
    assert keys["Staging_Raw_OrderDetails"] == ("OrderID", "ProductID")
    assert keys["Staging_Raw_Customers"] == ("CustomerID",)
    assert keys["Staging_Raw_Territories"] == ("TerritoryID",)
    assert all(len(k) >= 1 for k in keys.values())


def test_model_fields_equal_staging_ddl_columns():
    ddl = ROOT / "infrastructure_initiation" / "staging_raw_table_creation.sql"
    if not ddl.exists():
        pytest.skip("infrastructure_initiation/staging_raw_table_creation.sql not found")
    sql = ddl.read_text(encoding="utf-8")
    checked = 0
    for match in re.finditer(r"CREATE TABLE dbo\.(\w+) \((.*?)\n\s*\);", sql, re.S):
        table, body = match.group(1), match.group(2)
        columns = {line.split()[0] for line in body.splitlines() if line.strip() and not line.strip().startswith("--")}
        columns -= set(v.TECHNICAL_COLUMNS)
        assert set(v.MODELS[table].model_fields) == columns, table
        checked += 1
    assert checked == 10


@pytest.mark.parametrize("table", TABLES)
def test_valid_record_is_accepted(table):
    accepts(table)


@pytest.mark.parametrize("table", TABLES)
def test_unknown_extra_column_is_rejected(table):
    rejects(table, Surprise=1)
    _, invalid = v.validate_records(table, [with_technical(good(table, Surprise=1))])
    assert invalid[0]["severity"] == "ERROR"
    assert invalid[0]["errors"][0]["field"] == "Surprise"


@pytest.mark.parametrize("table", TABLES)
def test_missing_column_is_rejected(table):
    record = good(table)
    optional = next(f for f in record if f not in v.MODELS[table].primary_key)
    del record[optional]
    with pytest.raises(ValidationError):
        v.MODELS[table].model_validate(record)


@pytest.mark.parametrize("table,field", PK_CASES)
def test_missing_primary_key_is_critical(table, field):
    record = good(table)
    del record[field]
    _, invalid = v.validate_records(table, [with_technical(record)])
    assert len(invalid) == 1 and invalid[0]["severity"] == "CRITICAL"
    assert field in {e["field"] for e in invalid[0]["errors"]}


@pytest.mark.parametrize("table,field", PK_CASES)
def test_null_primary_key_is_critical(table, field):
    _, invalid = v.validate_records(table, [with_technical(good(table, **{field: None}))])
    assert len(invalid) == 1 and invalid[0]["severity"] == "CRITICAL"


@pytest.mark.parametrize("table,field", PK_CASES)
def test_wrong_type_primary_key_is_critical(table, field):
    is_text_key = isinstance(VALID[table][field], str)
    wrong_values = [5, True] if is_text_key else ["5", True, 5.0]
    for wrong in wrong_values:
        _, invalid = v.validate_records(table, [with_technical(good(table, **{field: wrong}))])
        assert len(invalid) == 1, (table, field, wrong)
        assert invalid[0]["severity"] == "CRITICAL"


@pytest.mark.parametrize("table,field", [(t, f) for t, f in PK_CASES if isinstance(VALID[t][f], int)])
@pytest.mark.parametrize("bad", [0, -1, 2**31])
def test_integer_keys_must_be_positive_and_fit_sql_int(table, field, bad):
    rejects(table, **{field: bad})


# --------------------------------------------------------------------------- #
# strict typing, one check per pyodbc type
# --------------------------------------------------------------------------- #
class TestStrictTypes:
    def test_int_rejects_str_float_bool(self):
        for bad in ("5", 5.0, True):
            rejects("Staging_Raw_OrderDetails", Quantity=bad)

    def test_decimal_accepts_decimal_only(self):
        accepts("Staging_Raw_OrderDetails", UnitPrice=D("9.9900"))
        for bad in (9.99, "9.99", 10):
            rejects("Staging_Raw_OrderDetails", UnitPrice=bad)

    def test_decimal_places_are_capped_at_four(self):
        rejects("Staging_Raw_OrderDetails", UnitPrice=D("1.23456"))

    def test_date_accepts_date_only(self):
        accepts("Staging_Raw_Orders", OrderDate=dt.date(1996, 7, 5))
        for bad in ("1996-07-05", dt.datetime(1996, 7, 5), 19960705):
            rejects("Staging_Raw_Orders", OrderDate=bad)

    def test_bool_accepts_bool_only(self):
        accepts("Staging_Raw_Products", Discontinued=True)
        accepts("Staging_Raw_Products", Discontinued=None)
        for bad in (0, 1, "false", "True"):
            rejects("Staging_Raw_Products", Discontinued=bad)

    def test_str_rejects_numbers(self):
        for bad in (123, 1.5, True):
            rejects("Staging_Raw_Categories", CategoryName=bad)

    def test_whitespace_is_stripped_and_blank_required_text_is_rejected(self):
        assert accepts("Staging_Raw_Categories", CategoryName="  Beverages  ").CategoryName == "Beverages"
        rejects("Staging_Raw_Categories", CategoryName="   ")
        rejects("Staging_Raw_Categories", CategoryName="")

    def test_control_characters_rejected_but_tab_cr_lf_allowed(self):
        rejects("Staging_Raw_Categories", Description="bad\x00text")
        rejects("Staging_Raw_Categories", Description="bell\x07")
        accepts("Staging_Raw_Categories", Description="line1\r\nline2\tend")

    def test_length_is_capped_at_staging_column_size(self):
        accepts("Staging_Raw_Categories", CategoryName="x" * 100)
        rejects("Staging_Raw_Categories", CategoryName="x" * 101)
        rejects("Staging_Raw_Categories", Description="x" * 501)
        accepts("Staging_Raw_Employees", Notes="x" * 50_000)  # NVARCHAR(MAX)


# --------------------------------------------------------------------------- #
# model-specific rules
# --------------------------------------------------------------------------- #
class TestCategory:
    def test_name_required(self):
        rejects("Staging_Raw_Categories", CategoryName=None)

    def test_description_nullable(self):
        accepts("Staging_Raw_Categories", Description=None)


class TestCustomer:
    T = "Staging_Raw_Customers"

    @pytest.mark.parametrize("bad", ["alfki", "AL FKI", "TOOLONGCODE1", "", "ALF-K", None])
    def test_bad_customer_id(self, bad):
        rejects(self.T, CustomerID=bad)

    @pytest.mark.parametrize("field,bad", [
        ("Phone", "abc"), ("Phone", "call me"), ("Fax", "12#45"),
        ("PostalCode", "12@09"), ("PostalCode", "12_09"),
        ("Country", "Germany1"), ("Country", "Ger#many"), ("Country", None),
        ("CompanyName", None), ("CompanyName", ""),
    ])
    def test_bad_values(self, field, bad):
        rejects(self.T, **{field: bad})

    @pytest.mark.parametrize("field,ok", [
        ("Phone", "(5) 555-4729"), ("Phone", "+49 30 1234.56 x12"), ("Fax", None),
        ("PostalCode", "WX1 6LT"), ("PostalCode", "S-958 22"), ("PostalCode", None),
        ("Country", "Cote d'Ivoire"), ("Country", "U.S.A."), ("CustomerID", "A1B2C3"),
    ])
    def test_good_values(self, field, ok):
        accepts(self.T, **{field: ok})


class TestEmployee:
    T = "Staging_Raw_Employees"

    def test_birthdate_cannot_be_in_the_future(self):
        rejects(self.T, BirthDate=TODAY + dt.timedelta(days=1))
        accepts(self.T, BirthDate=dt.date(1990, 1, 1), HireDate=dt.date(2015, 1, 1))

    def test_hiredate_limit_is_one_year_ahead(self):
        accepts(self.T, HireDate=TODAY + dt.timedelta(days=300))
        rejects(self.T, HireDate=TODAY + dt.timedelta(days=400))

    def test_hire_before_birth_rejected(self):
        rejects(self.T, BirthDate=dt.date(1990, 1, 1), HireDate=dt.date(1989, 1, 1))
        rejects(self.T, BirthDate=dt.date(1990, 1, 1), HireDate=dt.date(1990, 1, 1))

    def test_age_at_hire_must_be_at_least_16(self):
        rejects(self.T, BirthDate=dt.date(1980, 6, 1), HireDate=dt.date(1996, 5, 31))
        accepts(self.T, BirthDate=dt.date(1980, 6, 1), HireDate=dt.date(1996, 6, 1))

    def test_cannot_report_to_self(self):
        rejects(self.T, EmployeeID=4, ReportsTo=4)
        accepts(self.T, EmployeeID=4, ReportsTo=None)
        accepts(self.T, EmployeeID=4, ReportsTo=2)

    @pytest.mark.parametrize("field,bad", [
        ("Extension", "54a7"), ("Extension", "x5467"), ("HomePhone", "phone"), ("PostalCode", "98#22"),
        ("LastName", None), ("FirstName", ""), ("BirthDate", "1948-12-08"), ("HireDate", "1992-05-01"),
        ("BirthDate", dt.date(1850, 1, 1)), ("ReportsTo", "2"), ("ReportsTo", 0),
    ])
    def test_bad_values(self, field, bad):
        rejects(self.T, **{field: bad})


class TestOrderDetail:
    T = "Staging_Raw_OrderDetails"

    @pytest.mark.parametrize("field,bad", [
        ("UnitPrice", D("0")), ("UnitPrice", D("-1.5")), ("UnitPrice", D("1000000.01")),
        ("Quantity", 0), ("Quantity", -3), ("Quantity", 1_000_001),
        ("Discount", D("1.5")), ("Discount", D("1.0001")), ("Discount", D("-0.01")),
        ("UnitPrice", None), ("Quantity", None), ("Discount", None),
    ])
    def test_out_of_range_or_missing(self, field, bad):
        rejects(self.T, **{field: bad})

    def test_boundaries_are_inclusive_where_allowed(self):
        accepts(self.T, Discount=D("0"))
        accepts(self.T, Discount=D("1"))
        accepts(self.T, Quantity=1)
        accepts(self.T, UnitPrice=D("0.0001"))


class TestOrder:
    T = "Staging_Raw_Orders"

    @pytest.mark.parametrize("override", [
        {"ShippedDate": dt.date(1996, 7, 1)},                       # before OrderDate
        {"RequiredDate": dt.date(1996, 7, 1)},                      # before OrderDate
        {"OrderDate": TODAY + dt.timedelta(days=1), "RequiredDate": None, "ShippedDate": None},
        {"OrderDate": dt.date(1850, 1, 1), "RequiredDate": None, "ShippedDate": None},
        {"ShippedDate": TODAY + dt.timedelta(days=1)},
        {"RequiredDate": TODAY + dt.timedelta(days=400)},
        {"OrderDate": None}, {"OrderDate": "1996-07-04"},
        {"Freight": D("-0.01")}, {"Freight": 32.38},
        {"OrderID": None},
    ])
    def test_rejects_bad_dates_money_and_key(self, override):
        rejects(self.T, **override)

    def test_unshipped_order_is_valid(self):
        accepts(self.T, ShippedDate=None)

    def test_required_date_up_to_one_year_ahead_is_valid(self):
        accepts(self.T, OrderDate=TODAY, RequiredDate=TODAY + dt.timedelta(days=300), ShippedDate=None)

    @pytest.mark.parametrize("field", ["CustomerID", "EmployeeID", "ShipVia", "TerritoryID"])
    def test_foreign_keys_are_nullable(self, field):
        accepts(self.T, **{field: None})

    def test_unknown_foreign_key_values_are_not_quarantined(self):
        # they are routed to Fact_Error (*_NOT_FOUND) later, so they must pass here
        accepts(self.T, CustomerID="ZZZZZ", EmployeeID=999, ShipVia=99, TerritoryID="99999")

    @pytest.mark.parametrize("field,bad", [
        ("CustomerID", 5), ("EmployeeID", "3"), ("ShipVia", "x"), ("ShipVia", True), ("TerritoryID", 19713),
        ("CustomerID", "TOOLONGKEY123"),
    ])
    def test_foreign_keys_are_type_checked(self, field, bad):
        rejects(self.T, **{field: bad})

    @pytest.mark.parametrize("field,bad", [("ShipPostalCode", "51@00"), ("ShipCountry", "France1")])
    def test_ship_formats(self, field, bad):
        rejects(self.T, **{field: bad})


class TestProduct:
    T = "Staging_Raw_Products"

    @pytest.mark.parametrize("field,bad", [
        ("UnitPrice", D("-1")), ("UnitsInStock", -1), ("UnitsOnOrder", -5), ("ReorderLevel", -1),
        ("ProductName", None), ("ProductName", " "), ("Discontinued", 0), ("UnitsInStock", "39"),
        ("SupplierID", 0), ("CategoryID", "1"),
    ])
    def test_bad_values(self, field, bad):
        rejects(self.T, **{field: bad})

    def test_zero_price_and_stock_are_allowed(self):
        accepts(self.T, UnitPrice=D("0"), UnitsInStock=0, UnitsOnOrder=0, ReorderLevel=0)


class TestRegionShipperTerritorySupplier:
    def test_region(self):
        rejects("Staging_Raw_Region", RegionDescription=None)
        rejects("Staging_Raw_Region", RegionID=0)

    def test_shipper(self):
        rejects("Staging_Raw_Shippers", CompanyName=None)
        rejects("Staging_Raw_Shippers", Phone="not a phone")
        accepts("Staging_Raw_Shippers", Phone=None)

    def test_supplier(self):
        rejects("Staging_Raw_Suppliers", CompanyName=None)
        rejects("Staging_Raw_Suppliers", Country=None)
        rejects("Staging_Raw_Suppliers", PostalCode="EC1@4SD")
        rejects("Staging_Raw_Suppliers", Phone="phone")
        accepts("Staging_Raw_Suppliers", HomePage="#CAJUN.HTM#")

    @pytest.mark.parametrize("bad", ["01-581", "01 581", "", None, 1581])
    def test_territory_id_must_be_alphanumeric_text(self, bad):
        rejects("Staging_Raw_Territories", TerritoryID=bad)

    def test_territory_other_rules(self):
        rejects("Staging_Raw_Territories", TerritoryDescription=None)
        rejects("Staging_Raw_Territories", RegionID=0)
        rejects("Staging_Raw_Territories", RegionID="1")
        accepts("Staging_Raw_Territories", TerritoryID="ABC123", TerritoryCode=None)


# --------------------------------------------------------------------------- #
# validate_records
# --------------------------------------------------------------------------- #
class TestValidateRecords:
    def test_unknown_table_raises(self):
        with pytest.raises(KeyError):
            v.validate_records("Staging_Raw_Nope", [])

    def test_empty_input(self):
        assert v.validate_records("Staging_Raw_Categories", []) == ([], [])

    def test_technical_columns_are_ignored_and_valid_rows_returned_unchanged(self):
        rows = [with_technical(good("Staging_Raw_Categories", CategoryID=i), row_id=i) for i in (1, 2, 3)]
        valid, invalid = v.validate_records("Staging_Raw_Categories", rows)
        assert invalid == [] and valid == rows

    def test_invalid_item_shape(self):
        bad = with_technical(good("Staging_Raw_OrderDetails", Quantity=0, Discount=D("1.5")), row_id=7)
        valid, invalid = v.validate_records("Staging_Raw_OrderDetails", [bad])
        assert valid == [] and len(invalid) == 1
        item = invalid[0]
        assert set(item) == {"staging_raw_id_sk", "key", "severity", "step", "errors", "record"}
        assert item["staging_raw_id_sk"] == 7
        assert item["key"] == {"OrderID": 10248, "ProductID": 11}
        assert item["severity"] == "ERROR"
        assert {e["field"] for e in item["errors"]} == {"Quantity", "Discount"}
        assert all(set(e) == {"field", "message"} and e["message"] for e in item["errors"])
        assert "staging_raw_id_sk" not in item["record"] and "loaded_at" not in item["record"]

    def test_field_level_reasons_for_cross_field_rule(self):
        bad = with_technical(good("Staging_Raw_Orders", ShippedDate=dt.date(1996, 7, 1)))
        _, invalid = v.validate_records("Staging_Raw_Orders", [bad])
        assert invalid[0]["severity"] == "ERROR"
        assert "ShippedDate" in invalid[0]["errors"][0]["message"]

    def test_primary_key_error_wins_severity(self):
        bad = with_technical(good("Staging_Raw_Categories", CategoryID=None, CategoryName=None))
        _, invalid = v.validate_records("Staging_Raw_Categories", [bad])
        assert invalid[0]["severity"] == "CRITICAL"
        assert len(invalid[0]["errors"]) == 2

    def test_duplicate_key_first_wins_second_is_invalid(self):
        first = with_technical(good("Staging_Raw_Categories", CategoryName="First"), row_id=1)
        second = with_technical(good("Staging_Raw_Categories", CategoryName="Second"), row_id=2)
        valid, invalid = v.validate_records("Staging_Raw_Categories", [first, second])
        assert valid == [first]
        assert len(invalid) == 1 and invalid[0]["staging_raw_id_sk"] == 2
        assert invalid[0]["severity"] == "CRITICAL"
        assert "duplicate" in invalid[0]["errors"][0]["message"]

    def test_composite_key_duplicates(self):
        rows = [
            with_technical(good("Staging_Raw_OrderDetails"), 1),
            with_technical(good("Staging_Raw_OrderDetails", ProductID=12), 2),   # different product: fine
            with_technical(good("Staging_Raw_OrderDetails", Quantity=99), 3),    # same (order, product): duplicate
        ]
        valid, invalid = v.validate_records("Staging_Raw_OrderDetails", rows)
        assert [r["staging_raw_id_sk"] for r in valid] == [1, 2]
        assert [i["staging_raw_id_sk"] for i in invalid] == [3]

    def test_duplicate_detected_after_whitespace_is_stripped(self):
        rows = [
            with_technical(good("Staging_Raw_Territories", TerritoryID="01581"), 1),
            with_technical(good("Staging_Raw_Territories", TerritoryID=" 01581 "), 2),
        ]
        valid, invalid = v.validate_records("Staging_Raw_Territories", rows)
        assert len(valid) == 1 and len(invalid) == 1

    def test_invalid_first_occurrence_does_not_claim_the_key(self):
        bad_first = with_technical(good("Staging_Raw_Categories", CategoryName=None), 1)
        ok_second = with_technical(good("Staging_Raw_Categories"), 2)
        valid, invalid = v.validate_records("Staging_Raw_Categories", [bad_first, ok_second])
        assert [r["staging_raw_id_sk"] for r in valid] == [2]
        assert [i["staging_raw_id_sk"] for i in invalid] == [1]

    def test_input_rows_are_not_modified(self):
        row = with_technical(good("Staging_Raw_Categories"))
        snapshot = copy.deepcopy(row)
        v.validate_records("Staging_Raw_Categories", [row])
        assert row == snapshot


# --------------------------------------------------------------------------- #
# validate_staging_table with a mocked connection
# --------------------------------------------------------------------------- #
TABLE = "Staging_Raw_Categories"
EXEC_ID = "11111111-2222-3333-4444-555555555555"


def mock_conn(table_rows):
    """A fake pyodbc connection whose SELECT returns ``table_rows`` (dicts)."""
    columns = list(table_rows[0]) if table_rows else ["staging_raw_id_sk"]
    cursor = MagicMock()
    cursor.description = [(c, None, None, None, None, None, None) for c in columns]
    cursor.fetchall.return_value = [tuple(r[c] for c in columns) for r in table_rows]
    conn = MagicMock()
    conn.cursor.return_value = cursor
    return conn, cursor


def category_rows(n, bad_ids=()):
    rows = []
    for i in range(1, n + 1):
        rec = good(TABLE, CategoryID=i, CategoryName=None if i in bad_ids else f"Cat {i}")
        rows.append(with_technical(rec, row_id=100 + i))
    return rows


def executemany_sql(cursor):
    return [call.args[0] for call in cursor.executemany.call_args_list]


class TestValidateStagingTable:
    def test_all_valid_succeeds_and_writes_nothing(self):
        conn, cursor = mock_conn(category_rows(10))
        logger = MagicMock()
        result = v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, logger)
        assert result == {"success": True, "rows_read": 10, "rows_quarantined": 0, "error": None}
        cursor.execute.assert_called_once_with(f"SELECT * FROM dbo.{TABLE} ORDER BY staging_raw_id_sk")
        cursor.executemany.assert_not_called()
        logger.warning.assert_not_called()
        conn.commit.assert_not_called()

    def test_one_bad_row_of_ten_is_quarantined(self):
        conn, cursor = mock_conn(category_rows(10, bad_ids={3}))
        logger = MagicMock()
        result = v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, logger)
        assert result == {"success": True, "rows_read": 10, "rows_quarantined": 1, "error": None}

        insert_sql, update_sql = executemany_sql(cursor)
        assert insert_sql.startswith("INSERT INTO audit.quarantine")
        assert "?" in insert_sql and "execution_id" in insert_sql
        assert update_sql == f"UPDATE dbo.{TABLE} SET is_quarantined = 1 WHERE staging_raw_id_sk = ?"

        (params,) = cursor.executemany.call_args_list[0].args[1]
        assert params[0] == EXEC_ID and params[1] == TABLE and params[2] == 103
        assert json.loads(params[3])["CategoryID"] == 3
        details = json.loads(params[4])
        assert details["severity"] == "ERROR"
        assert details["errors"][0]["field"] == "CategoryName"
        assert cursor.executemany.call_args_list[1].args[1] == [(103,)]
        conn.commit.assert_not_called()

        message = logger.warning.call_args.args[0] % logger.warning.call_args.args[1:]
        assert message.startswith("QUARANTINED Staging_Raw_Categories row 103")
        assert "CategoryID=3" in message and "severity=ERROR" in message and "CategoryName" in message

    def test_five_bad_rows_of_ten_halts_the_batch(self):
        conn, cursor = mock_conn(category_rows(10, bad_ids={1, 2, 3, 4, 5}))
        result = v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, MagicMock())
        assert result["success"] is False
        assert result["rows_read"] == 10 and result["rows_quarantined"] == 5
        assert result["error"] == "5/10 rows invalid (> 20%)"
        conn.commit.assert_not_called()

    def test_ratio_exactly_at_threshold_is_accepted(self):
        conn, _ = mock_conn(category_rows(10, bad_ids={1, 2}))
        assert v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, MagicMock())["success"] is True

    def test_empty_table_halts(self):
        conn, cursor = mock_conn([])
        result = v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, MagicMock())
        assert result == {"success": False, "rows_read": 0, "rows_quarantined": 0, "error": "staging table is empty"}
        cursor.executemany.assert_not_called()

    def test_unknown_table_name_never_touches_the_database(self):
        conn, cursor = mock_conn(category_rows(1))
        result = v.validate_staging_table(conn, "Staging_Raw_Categories; DROP TABLE x", EXEC_ID, 0.2, MagicMock())
        assert result["success"] is False and "unknown staging table" in result["error"]
        conn.cursor.assert_not_called()

    def test_duplicates_are_quarantined_as_critical(self):
        rows = category_rows(4)
        rows[3] = with_technical(good(TABLE, CategoryID=1, CategoryName="Again"), row_id=104)
        conn, cursor = mock_conn(rows)
        result = v.validate_staging_table(conn, TABLE, EXEC_ID, 0.5, MagicMock())
        assert result["success"] is True and result["rows_quarantined"] == 1
        (params,) = cursor.executemany.call_args_list[0].args[1]
        assert params[2] == 104 and json.loads(params[4])["severity"] == "CRITICAL"

    def test_record_json_handles_dates_and_decimals(self):
        table = "Staging_Raw_Orders"
        bad = with_technical(good(table, ShippedDate=dt.date(1996, 7, 1)), row_id=9)
        conn, cursor = mock_conn([bad] + [with_technical(good(table, OrderID=i), i) for i in range(2, 12)])
        v.validate_staging_table(conn, table, EXEC_ID, 0.2, MagicMock())
        (params,) = cursor.executemany.call_args_list[0].args[1]
        record = json.loads(params[3])
        assert record["OrderDate"] == "1996-07-04" and record["Freight"] == "32.3800"

    def test_works_without_a_logger(self):
        conn, _ = mock_conn(category_rows(10, bad_ids={2}))
        assert v.validate_staging_table(conn, TABLE, EXEC_ID, 0.2, None)["success"] is True


# --------------------------------------------------------------------------- #
# no false positives on the real source data
# --------------------------------------------------------------------------- #
SOURCE = ROOT / "data" / "raw_data_source.xlsx"
SHEET_TO_TABLE = {
    "Categories": "Staging_Raw_Categories", "Customers": "Staging_Raw_Customers",
    "Employees": "Staging_Raw_Employees", "OrderDetails": "Staging_Raw_OrderDetails",
    "Orders": "Staging_Raw_Orders", "Products": "Staging_Raw_Products", "Region": "Staging_Raw_Region",
    "Shippers": "Staging_Raw_Shippers", "Suppliers": "Staging_Raw_Suppliers",
    "Territories": "Staging_Raw_Territories",
}
DECIMAL_COLUMNS = {"UnitPrice", "Freight", "Discount"}
DATE_COLUMNS = {"BirthDate", "HireDate", "OrderDate", "RequiredDate", "ShippedDate"}


def _as_sql_value(column, value):
    """Convert an Excel cell to the Python type pyodbc returns for the staging column."""
    if value is None:
        return None
    if column in DECIMAL_COLUMNS:
        # Excel stores floats like 0.20000000298; DECIMAL(x,4) rounds them to 0.2000 on load
        return D(str(value)).quantize(D("0.0001"), rounding=ROUND_HALF_UP)
    if column in DATE_COLUMNS:
        return value.date() if isinstance(value, dt.datetime) else value
    if isinstance(value, str):
        return value.strip()
    return value


def load_source_rows():
    from openpyxl import load_workbook

    workbook = load_workbook(SOURCE, read_only=True, data_only=True)
    tables = {}
    for sheet in workbook.worksheets:
        rows = list(sheet.iter_rows(values_only=True))
        header, body = rows[0], rows[1:]
        tables[SHEET_TO_TABLE[sheet.title]] = [
            with_technical({h: _as_sql_value(h, cell) for h, cell in zip(header, row)}, row_id=i)
            for i, row in enumerate(body, start=1)
        ]
    return tables


@pytest.fixture(scope="module")
def source():
    if not SOURCE.exists():
        pytest.skip("data/raw_data_source.xlsx not found")
    return load_source_rows()


class TestRealSourceData:

    def test_all_ten_sheets_are_present(self, source):
        assert set(source) == set(v.MODELS)
        assert all(len(rows) > 0 for rows in source.values())

    @pytest.mark.parametrize("table", TABLES)
    def test_every_row_passes(self, source, table):
        valid, invalid = v.validate_records(table, source[table])
        assert invalid == [], f"false positives in {table}: {invalid[:3]}"
        assert len(valid) == len(source[table])

    @pytest.mark.parametrize("table", TABLES)
    def test_validate_staging_table_quarantines_nothing(self, source, table):
        conn, cursor = mock_conn(source[table])
        result = v.validate_staging_table(conn, table, EXEC_ID, 0.2, MagicMock())
        assert result == {"success": True, "rows_read": len(source[table]), "rows_quarantined": 0, "error": None}
        cursor.executemany.assert_not_called()


def test_run_lineage_columns_are_not_validated():
    row = with_technical(good(TABLE, CategoryID=1, CategoryName="Cat 1"))
    row.update(execution_id=EXEC_ID, start_date_param=dt.date(1996, 7, 1), end_date_param=dt.date(1998, 5, 31))
    valid, invalid = v.validate_records(TABLE, [row])
    assert invalid == [] and len(valid) == 1


# --------------------------------------------------------------------------- #
# validation steps 1 (columns) and 2 (types)
# --------------------------------------------------------------------------- #
import pandas as pd  # noqa: E402


class TestStepColumns:
    def test_exact_columns_pass(self):
        assert v.check_columns("Staging_Raw_Categories", ["CategoryID", "CategoryName", "Description"]) == []

    def test_technical_columns_are_ignored(self):
        cols = ["staging_raw_id_sk", "CategoryID", "CategoryName", "Description", "execution_id"]
        assert v.check_columns("Staging_Raw_Categories", cols) == []

    def test_missing_and_unknown_columns_are_reported(self):
        problems = v.check_columns("Staging_Raw_Categories", ["CategoryID", "CategoryName", "Colour"])
        assert problems == ["missing column Description", "unknown column Colour"]


class TestStepTypes:
    def frame(self, **columns):
        return pd.DataFrame(columns, dtype=object)

    def test_correct_types_and_empty_cells_pass(self):
        df = self.frame(OrderID=[1, 2], ProductID=[3, 4], UnitPrice=[18.0, 5], Quantity=[2.0, 1], Discount=[0.1, None])
        assert v.check_column_types("Staging_Raw_OrderDetails", df) == []

    @pytest.mark.parametrize("column,value,expected", [
        ("Quantity", "ten", "whole number"),
        ("Quantity", 1.5, "whole number"),
        ("Quantity", True, "whole number"),
        ("UnitPrice", "18", "number"),
    ])
    def test_wrong_type_is_reported_with_excel_row(self, column, value, expected):
        values = {"OrderID": [1, 2], "ProductID": [3, 4], "UnitPrice": [1, 2], "Quantity": [1, 2], "Discount": [0, 0]}
        values[column] = [values[column][0], value]
        issues = v.check_column_types("Staging_Raw_OrderDetails", self.frame(**values))
        assert issues == [{"row": 3, "column": column, "value": repr(value), "expected": expected}]

    def test_dates_text_and_bools(self):
        df = self.frame(ProductID=[1], ProductName=[42], SupplierID=[1], CategoryID=[1], QuantityPerUnit=["box"],
                        UnitPrice=[1], UnitsInStock=[1], UnitsOnOrder=[0], ReorderLevel=[0], Discontinued=[1])
        issues = v.check_column_types("Staging_Raw_Products", df)
        assert [(i["column"], i["expected"]) for i in issues] == [("ProductName", "text"),
                                                                  ("Discontinued", "true/false")]

    def test_datetime_with_time_is_not_a_date(self):
        df = self.frame(EmployeeID=[1], LastName=["A"], FirstName=["B"],
                        HireDate=[dt.datetime(1992, 5, 1, 13, 30)], BirthDate=[dt.datetime(1960, 1, 1)])
        issues = v.check_column_types("Staging_Raw_Employees", df)
        assert [i["column"] for i in issues] == ["HireDate"]


def test_quarantined_items_name_their_step():
    rows = [with_technical(good(TABLE, CategoryID=1, CategoryName=None), row_id=1),
            with_technical(good(TABLE, CategoryID=2, CategoryName="A"), row_id=2),
            with_technical(good(TABLE, CategoryID=2, CategoryName="B"), row_id=3)]
    _, invalid = v.validate_records(TABLE, rows)
    assert [(i["staging_raw_id_sk"], i["step"]) for i in invalid] == [(1, "RULES"), (3, "KEYS")]
