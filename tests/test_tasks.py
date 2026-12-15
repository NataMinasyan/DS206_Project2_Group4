"""Unit tests for pipeline_dimensional_data.tasks (no live database)."""
import datetime as dt
from unittest.mock import MagicMock

import pandas as pd
import pyodbc
import pytest

from pipeline_dimensional_data import config, tasks

RUN_ID = "11111111-1111-1111-1111-111111111111"
START, END = dt.date(1996, 7, 1), dt.date(1998, 5, 31)
DIM = config.DIMENSIONS[0]
COUNTS = {"rows_read": 8, "rows_inserted": 3, "rows_updated": 1, "rows_deleted": 0}


class FakeCursor:
    def __init__(self, error=None):
        self.error, self.executed, self.description, self._row = error, [], None, None
        self.executemany = MagicMock()

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        self.description = None
        if "OUTPUT INSERTED" in sql:
            self._row = (7,)
        elif sql == "SELECT DB_NAME()":
            self._row = ("ORDER_DDS",)
        elif sql.startswith((tasks.SQL_PRELUDE, "TRUNCATE")):
            if self.error:
                raise self.error
            if sql.startswith(tasks.SQL_PRELUDE):
                self.description = [(name,) for name in COUNTS]
                self._row = tuple(COUNTS.values())
        return self

    def fetchone(self):
        return self._row

    def nextset(self):
        return False


def make_conn(error=None):
    conn = MagicMock()
    conn.cursor.return_value = FakeCursor(error)
    return conn


def executed(conn):
    return conn.cursor().executed


def audit_status(conn):
    return [p[5] for s, p in executed(conn) if s.startswith("UPDATE audit.task_logs")]


@pytest.fixture(autouse=True)
def queries(tmp_path, monkeypatch):
    for item in [*config.DIMENSIONS, config.FACT, config.FACT_ERROR]:
        (tmp_path / item["sql"]).write_text("SELECT 1 FROM {database}.{schema}.{table};")
    monkeypatch.setattr(config, "QUERIES_DIR", tmp_path)
    return tmp_path


def region_df(*rows):
    """A Region sheet with all four columns; ``rows`` are (RegionID, RegionDescription)."""
    return pd.DataFrame([(rid, desc, None, None) for rid, desc in rows],
                        columns=["RegionID", "RegionDescription", "RegionCategory", "RegionImportance"],
                        dtype=object)


def test_load_staging_success():
    conn = make_conn()
    df = region_df((1, "East"), (2, None))
    result = tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID)
    assert result == {"success": True, "rows_read": 2, "rows_inserted": 2}
    assert conn.cursor().executemany.call_args.args[1] == [(1, "East", None, None, RUN_ID, None, None),
                                                          (2, None, None, None, RUN_ID, None, None)]
    assert audit_status(conn) == ["SUCCESS"]
    conn.commit.assert_called()


@pytest.mark.parametrize("call", [
    lambda c: tasks.update_dimension(c, DIM, RUN_ID),
    lambda c: tasks.update_fact(c, START, END, RUN_ID),
    lambda c: tasks.update_fact_error(c, START, END, RUN_ID),
])
def test_script_tasks_success(call):
    conn = make_conn()
    assert call(conn) == {"success": True, **COUNTS}
    assert audit_status(conn) == ["SUCCESS"]
    conn.rollback.assert_not_called()


def test_database_error_rolls_back():
    conn = make_conn(pyodbc.Error("boom"))
    result = tasks.update_fact(conn, START, END, RUN_ID)
    assert result["success"] is False
    conn.rollback.assert_called_once()
    assert audit_status(conn) == ["FAILED"]


def test_missing_sql_file(queries):
    (queries / DIM["sql"]).unlink()
    conn = make_conn()
    result = tasks.update_dimension(conn, DIM, RUN_ID)
    assert result["success"] is False and "not found" in result["error"]
    assert audit_status(conn) == ["FAILED"]


@pytest.mark.parametrize("args", [(None, END, RUN_ID), (START, None, RUN_ID), (START, END, None), (END, START, RUN_ID)])
def test_invalid_parameters_do_not_touch_database(args):
    conn = make_conn()
    assert tasks.update_fact(conn, *args)["success"] is False
    conn.cursor.assert_not_called()


@pytest.mark.parametrize("ok", [True, False])
def test_validate_staging(monkeypatch, ok):
    outcome = {"success": ok, "rows_read": 10, "rows_quarantined": 3, "error": None if ok else "too many"}
    monkeypatch.setattr(tasks.validators, "validate_staging_table", lambda *a: outcome)
    conn = make_conn()
    result = tasks.validate_staging(conn, "Staging_Raw_Orders", RUN_ID, 0.2)
    assert result["success"] is ok
    params = [p for s, p in executed(conn) if s.startswith("UPDATE audit.task_logs")][0]
    assert (params[0], params[4], params[5]) == (10, 3, "SUCCESS" if ok else "FAILED")
    assert conn.rollback.called is not ok


# ---------------------------------------------------------------- staging date window
def _order_sheets():
    orders = pd.DataFrame({
        "OrderID": [1, 2, 3, 4, 5],
        "OrderDate": [dt.date(1996, 6, 30), dt.date(1996, 7, 1), dt.date(1996, 8, 15),
                      dt.date(1996, 9, 30), dt.date(1996, 10, 1)],
    }, dtype=object)
    details = pd.DataFrame({"OrderID": [1, 2, 3, 4, 5, 99], "ProductID": [10, 20, 30, 40, 50, 60]},
                           dtype=object)
    region = pd.DataFrame({"RegionID": [1]}, dtype=object)
    return {"Orders": orders, "OrderDetails": details, "Region": region}


def test_window_keeps_both_ends_inclusive():
    out = tasks.filter_sheets_to_window(_order_sheets(), dt.date(1996, 7, 1), dt.date(1996, 9, 30))
    assert list(out["Orders"]["OrderID"]) == [2, 3, 4]


def test_window_keeps_details_of_kept_orders_and_orphans():
    out = tasks.filter_sheets_to_window(_order_sheets(), dt.date(1996, 7, 1), dt.date(1996, 9, 30))
    assert list(out["OrderDetails"]["OrderID"]) == [2, 3, 4, 99]


def test_window_leaves_master_sheets_and_input_unchanged():
    sheets = _order_sheets()
    out = tasks.filter_sheets_to_window(sheets, dt.date(1996, 7, 1), dt.date(1996, 7, 1))
    assert out["Region"] is sheets["Region"]
    assert len(sheets["Orders"]) == 5 and list(out["Orders"]["OrderID"]) == [2]


def test_window_keeps_orders_without_a_date_for_validation():
    sheets = _order_sheets()
    sheets["Orders"].loc[0, "OrderDate"] = None
    out = tasks.filter_sheets_to_window(sheets, dt.date(1996, 7, 1), dt.date(1996, 7, 1))
    assert list(out["Orders"]["OrderID"]) == [1, 2]


def test_load_staging_reports_sheet_rows_as_read():
    conn = make_conn()
    df = region_df((1, "East"))
    result = tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID, rows_read=4)
    assert result == {"success": True, "rows_read": 4, "rows_inserted": 1}


def test_load_staging_stamps_every_row_with_run_and_window():
    conn = make_conn()
    df = region_df((1, "East"), (2, "West"))
    tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID, None, START, END)
    sql, rows = conn.cursor().executemany.call_args.args
    assert "[execution_id], [start_date_param], [end_date_param]" in sql
    assert rows == [(1, "East", None, None, RUN_ID, START, END), (2, "West", None, None, RUN_ID, START, END)]


@pytest.mark.parametrize("window", [(START, None), (None, END), (END, START)])
def test_load_staging_rejects_bad_window(window):
    conn = make_conn()
    df = region_df((1, "East"))
    assert tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID, None, *window)["success"] is False
    conn.cursor.assert_not_called()


# ---------------------------------------------------------- validation steps 1 and 2
def executed_sql(conn):
    return [sql for sql, _ in conn.cursor().executed]


def test_missing_column_stops_load_before_truncate():
    conn = make_conn()
    df = region_df((1, "East")).drop(columns=["RegionImportance"])
    result = tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID)
    assert result["success"] is False
    assert "step COLUMNS" in result["error"] and "missing column RegionImportance" in result["error"]
    assert not any("TRUNCATE" in sql for sql in executed_sql(conn))
    conn.cursor().executemany.assert_not_called()
    assert audit_status(conn) == ["FAILED"]


def test_wrong_type_stops_load_before_truncate():
    conn = make_conn()
    df = region_df((1, "East"), ("two", "West"))
    result = tasks.load_staging(conn, "Region", df, "Staging_Raw_Region", RUN_ID)
    assert result["success"] is False
    assert "step TYPES" in result["error"] and "row 3 RegionID='two'" in result["error"]
    assert not any("TRUNCATE" in sql for sql in executed_sql(conn))
    conn.cursor().executemany.assert_not_called()
