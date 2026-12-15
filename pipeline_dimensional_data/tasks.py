"""Atomic pipeline tasks with audit logging.

Every task returns a dict with at least ``success``. A task is one transaction: it commits
on success and rolls back on failure. Its ``audit.task_logs`` row is committed separately,
so it survives the rollback.
"""
from __future__ import annotations

import datetime as dt
import logging

import utils
from logger import BASE_LOGGER_NAME
from pipeline_dimensional_data import config, validators

# child of the pipeline logger; the flow attaches the handlers when a run starts
logger = logging.getLogger(f"{BASE_LOGGER_NAME}.tasks")

COUNTERS = ("rows_read", "rows_inserted", "rows_updated", "rows_deleted")

SQL_PRELUDE = (
    "SET NOCOUNT ON; DECLARE @execution_id UNIQUEIDENTIFIER = ?, @start_date DATE = ?, "
    "@end_date DATE = ?, @rows_read INT = 0, @rows_inserted INT = 0, @rows_updated INT = 0, "
    "@rows_deleted INT = 0;\n"
)


def _start_task(conn, execution_id, task_name, source_table, target_table) -> int:
    """Insert a RUNNING audit row, commit it and return its task_log_id."""
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO audit.task_logs (execution_id, task_name, source_table, target_table, status) "
        "OUTPUT INSERTED.task_log_id VALUES (?, ?, ?, ?, 'RUNNING')",
        (execution_id, task_name, source_table, target_table),
    )
    task_log_id = cursor.fetchone()[0]
    conn.commit()
    return task_log_id


def _end_task(conn, task_log_id, status, counters: dict, error=None) -> None:
    """Close the audit row with its counters and status, and commit."""
    conn.cursor().execute(
        "UPDATE audit.task_logs SET ended_at = SYSUTCDATETIME(), rows_read = ?, rows_inserted = ?, "
        "rows_updated = ?, rows_deleted = ?, rows_quarantined = ?, status = ?, error_message = ? "
        "WHERE task_log_id = ?",
        (*(counters.get(name) for name in COUNTERS), counters.get("rows_quarantined"),
         status, error, task_log_id),
    )
    conn.commit()


def _invalid(message: str) -> dict:
    logger.error(message)
    return {"success": False, "error": message}


def _run_task(conn, execution_id, task_name, source_table, target_table, work) -> dict:
    """Run ``work()`` as one audited transaction.

    ``work`` returns the counters. It may add ``success=False`` and ``error`` to fail the
    task while keeping the counters for the audit row.
    """
    log_id = None
    counters: dict = {}
    try:
        log_id = _start_task(conn, execution_id, task_name, source_table, target_table)
        counters = dict(work())
        if not counters.pop("success", True):
            raise ValueError(counters.pop("error", None) or f"{task_name} failed")
        counters.pop("error", None)
        conn.commit()
        _end_task(conn, log_id, "SUCCESS", counters)
    except Exception as exc:  # pyodbc.Error, FileNotFoundError, ValueError ...
        logger.error("FAILED %s: %s", task_name, exc)
        try:
            conn.rollback()
            if log_id is not None:
                _end_task(conn, log_id, "FAILED", counters, str(exc))
        except Exception as audit_exc:  # e.g. the connection is gone
            logger.error("Could not record the failure of %s: %s", task_name, audit_exc)
        return {"success": False, "error": str(exc)}
    logger.info("SUCCESS %s %s", task_name, " ".join(f"{k}={v}" for k, v in counters.items()))
    return {"success": True, **counters}


def _run_script(conn, sql_file, identifiers: dict, params: tuple) -> dict:
    """Render and execute one query file; return the counters from its final result row."""
    template = utils.read_sql_file(str(config.QUERIES_DIR / sql_file))
    script = utils.render_sql(template, **identifiers)
    cursor = conn.cursor()
    cursor.execute(SQL_PRELUDE + script, params)
    result = None
    while True:  # drain every result set so errors in later statements are raised
        columns = [column[0] for column in cursor.description or ()]
        if "rows_read" in columns:
            row = cursor.fetchone()
            if row is not None:
                result = dict(zip(columns, row))
        if not cursor.nextset():
            break
    if result is None:
        raise ValueError(f"{sql_file} returned no counter row")
    return {name: result[name] for name in COUNTERS}


def _identifiers(conn, table, **extra) -> dict:
    cursor = conn.cursor()
    cursor.execute("SELECT DB_NAME()")
    return {"database": cursor.fetchone()[0], "schema": config.SCHEMA, "table": table, **extra}


def _as_date(value):
    """Return ``value`` as a ``datetime.date``, or None when it is not a date."""
    if isinstance(value, dt.datetime):
        return value.date()
    return value if isinstance(value, dt.date) else None


def filter_sheets_to_window(sheets: dict, start_date, end_date) -> dict:
    """Keep only the orders in ``[start_date, end_date]`` (both ends inclusive).

    * Orders: rows with ``start_date <= OrderDate <= end_date``. Rows whose OrderDate is
      missing or not a date are kept, so validation quarantines them instead of the
      pipeline dropping them silently.
    * OrderDetails: lines of the kept orders, plus orphan lines whose OrderID is in no
      order at all, so ``update_fact_error`` still reports them.
    * Every other sheet is returned unchanged (master data for the dimensions).

    Returns a new dict; the input DataFrames are not modified.
    """
    result = dict(sheets)
    orders = sheets.get(config.ORDERS_SHEET)
    if orders is None:
        return result

    def in_window(value) -> bool:
        day = _as_date(value)
        return day is None or start_date <= day <= end_date

    kept = orders[orders[config.ORDER_DATE_COLUMN].map(in_window)]
    result[config.ORDERS_SHEET] = kept.reset_index(drop=True)

    details = sheets.get(config.ORDER_DETAILS_SHEET)
    if details is not None:
        order_id = config.ORDER_ID_COLUMN
        keep = details[order_id].isin(kept[order_id]) | ~details[order_id].isin(orders[order_id])
        result[config.ORDER_DETAILS_SHEET] = details[keep].reset_index(drop=True)
    return result


LINEAGE_COLUMNS = ("execution_id", "start_date_param", "end_date_param")
MAX_REPORTED_TYPE_ERRORS = 10


def _check_sheet(sheet_name, staging_table, df) -> None:
    """Validation steps 1 (columns) and 2 (types). Raise ValueError on the first failing step."""
    if staging_table not in validators.MODELS:
        return
    problems = validators.check_columns(staging_table, list(df.columns))
    if problems:
        raise ValueError(f"step {validators.STEP_COLUMNS} failed for sheet {sheet_name}: " + "; ".join(problems))
    issues = validators.check_column_types(staging_table, df)
    if issues:
        for issue in issues:
            logger.error("TYPE %s row %s column %s: %s is not a %s", sheet_name, issue["row"],
                         issue["column"], issue["value"], issue["expected"])
        shown = "; ".join(f"row {i['row']} {i['column']}={i['value']} (expected {i['expected']})"
                          for i in issues[:MAX_REPORTED_TYPE_ERRORS])
        more = f" (+{len(issues) - MAX_REPORTED_TYPE_ERRORS} more)" if len(issues) > MAX_REPORTED_TYPE_ERRORS else ""
        raise ValueError(f"step {validators.STEP_TYPES} failed for sheet {sheet_name}: "
                         f"{len(issues)} wrong type(s): {shown}{more}")


def load_staging(conn, sheet_name, df, staging_table, execution_id, rows_read=None,
                 start_date=None, end_date=None) -> dict:
    """Truncate a staging table and insert the rows of one Excel sheet.

    ``df`` holds the rows to insert (already cut to the date window for Orders and
    OrderDetails). ``rows_read`` is the row count of the whole sheet, for the audit log;
    it defaults to ``len(df)``. Every inserted row is stamped with the run's
    ``execution_id``, ``start_date`` and ``end_date``, so staging records which run and
    which window it holds.
    """
    if df is None or not (sheet_name and staging_table and execution_id):
        return _invalid(f"load_staging: missing parameter (sheet={sheet_name!r}, table={staging_table!r})")
    if (start_date is None) != (end_date is None) or (start_date and start_date > end_date):
        return _invalid(f"load_staging: invalid window (start={start_date!r}, end={end_date!r})")

    def work():
        table = utils.validate_identifier(staging_table, "staging_table")
        _check_sheet(sheet_name, staging_table, df)  # validation steps 1-2: stop before staging is touched
        columns = [utils.validate_identifier(column, "column") for column in df.columns]
        columns += [c for c in LINEAGE_COLUMNS if c not in columns]
        lineage = (execution_id, start_date, end_date)
        rows = [(*row, *lineage) for row in df.itertuples(index=False, name=None)]
        cursor = conn.cursor()
        cursor.execute(f"TRUNCATE TABLE {config.SCHEMA}.{table}")
        if rows:
            cursor.fast_executemany = True
            cursor.executemany(
                f"INSERT INTO {config.SCHEMA}.{table} ({', '.join(f'[{c}]' for c in columns)}) "
                f"VALUES ({', '.join('?' * len(columns))})",
                rows,
            )
        return {"rows_read": len(rows) if rows_read is None else rows_read,
                "rows_inserted": len(rows)}

    return _run_task(conn, execution_id, f"load_staging:{staging_table}", sheet_name, staging_table, work)


def validate_staging(conn, staging_table, execution_id, max_invalid_ratio) -> dict:
    """Validate one staging table; fails when the validator halts the batch."""
    if not (staging_table and execution_id) or max_invalid_ratio is None or not 0 <= max_invalid_ratio <= 1:
        return _invalid(f"validate_staging: invalid parameter (table={staging_table!r}, ratio={max_invalid_ratio!r})")

    def work():
        return validators.validate_staging_table(conn, staging_table, execution_id, max_invalid_ratio, logger)

    return _run_task(conn, execution_id, f"validate_staging:{staging_table}", staging_table, staging_table, work)


def update_dimension(conn, dim: dict, execution_id) -> dict:
    """Run the SCD script of one dimension."""
    if not (execution_id and dim and all(dim.get(k) for k in ("table", "staging_table", "sql"))):
        return _invalid(f"update_dimension: missing parameter (dim={dim!r})")

    def work():
        extra = {key: dim[key] for key in ("staging_table", "history_table") if dim.get(key)}
        return _run_script(conn, dim["sql"], _identifiers(conn, dim["table"], **extra), (execution_id, None, None))

    return _run_task(conn, execution_id, f"update_dim:{dim['table']}", dim["staging_table"], dim["table"], work)


def _load_fact(conn, fact: dict, start_date, end_date, execution_id) -> dict:
    task_name = f"update_{'fact_error' if fact is config.FACT_ERROR else 'fact'}:{fact['table']}"
    if not (execution_id and start_date and end_date) or start_date > end_date:
        return _invalid(f"{task_name}: invalid parameter (start={start_date!r}, end={end_date!r})")

    def work():
        return _run_script(conn, fact["sql"], _identifiers(conn, fact["table"]),
                           (execution_id, start_date, end_date))

    source = "Staging_Raw_Orders, Staging_Raw_OrderDetails"
    return _run_task(conn, execution_id, task_name, source, fact["table"], work)


def update_fact(conn, start_date, end_date, execution_id) -> dict:
    """MERGE the order lines of the date window into Fact_Orders."""
    return _load_fact(conn, config.FACT, start_date, end_date, execution_id)


def update_fact_error(conn, start_date, end_date, execution_id) -> dict:
    """Route the order lines of the date window with unresolved keys to Fact_Error."""
    return _load_fact(conn, config.FACT_ERROR, start_date, end_date, execution_id)
