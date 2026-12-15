"""Sequential, dependency-gated orchestration of the dimensional data pipeline."""
from __future__ import annotations

from functools import partial

import utils
from logger import get_logger, set_execution_id
from pipeline_dimensional_data import config, tasks


class DimensionalDataFlow:
    def __init__(self, config_path="sql_server_config.cfg", mode=None, source_file=None):
        self.execution_id = utils.generate_uuid()
        set_execution_id(self.execution_id)
        self.logger = get_logger("flow")
        self.db_cfg = utils.parse_db_config(config_path, mode)
        self.pipe_cfg = utils.parse_pipeline_config(config_path)
        self.source_file = source_file or self.pipe_cfg["source_file"]

    def exec(self, start_date, end_date) -> dict:
        """Run all tasks in order; a task runs only if all previous ones succeeded."""
        try:
            start_date, end_date = utils.parse_date(start_date), utils.parse_date(end_date)
            if start_date > end_date:
                raise ValueError("start_date must not be after end_date")
        except ValueError as exc:
            self.logger.error("%s", exc)
            return self._result(None, str(exc))

        conn = None
        try:
            if self.db_cfg["mode"] == "local":
                utils.ensure_database(self.db_cfg)
            conn = utils.get_connection(self.db_cfg)
            conn.cursor().execute(
                "INSERT INTO audit.pipeline_runs (execution_id, start_date_param, end_date_param, status) "
                "VALUES (?, ?, ?, 'RUNNING')",
                (self.execution_id, start_date, end_date),
            )
            conn.commit()
            failed_task, error = self._run_tasks(conn, start_date, end_date)
            conn.cursor().execute(
                "UPDATE audit.pipeline_runs SET ended_at = SYSUTCDATETIME(), status = ?, error_message = ? "
                "WHERE execution_id = ?",
                ("FAILED" if error else "SUCCESS", error, self.execution_id),
            )
            conn.commit()
            return self._result(failed_task, error)
        except Exception as exc:  # the database itself is unusable
            self.logger.error("Pipeline run failed: %s", exc)
            return self._result(None, str(exc))
        finally:
            if conn is not None:
                conn.close()

    def _result(self, failed_task, error) -> dict:
        return {"success": error is None, "execution_id": self.execution_id,
                "failed_task": failed_task, "error": error}

    def _build_tasks(self, conn, sheets, start_date, end_date) -> list:
        """``(name, source_table, target_table, callable)`` in execution order."""
        run_id = self.execution_id
        ratio = self.pipe_cfg["max_invalid_ratio"]
        windowed = tasks.filter_sheets_to_window(sheets, start_date, end_date)
        steps = [
            (f"load_staging:{table}", sheet, table,
             partial(tasks.load_staging, conn, sheet, windowed.get(sheet), table, run_id,
                     None if sheets.get(sheet) is None else len(sheets[sheet]),
                     start_date, end_date))
            for sheet, table in config.STAGING_TABLES.items()
        ]
        steps += [
            (f"validate_staging:{table}", table, table,
             partial(tasks.validate_staging, conn, table, run_id, ratio))
            for table in config.STAGING_TABLES.values()
        ]
        steps += [
            (f"update_dim:{dim['table']}", dim["staging_table"], dim["table"],
             partial(tasks.update_dimension, conn, dim, run_id))
            for dim in config.DIMENSIONS
        ]
        source = "Staging_Raw_Orders, Staging_Raw_OrderDetails"
        steps += [
            (f"update_fact:{config.FACT['table']}", source, config.FACT["table"],
             partial(tasks.update_fact, conn, start_date, end_date, run_id)),
            (f"update_fact_error:{config.FACT_ERROR['table']}", source, config.FACT_ERROR["table"],
             partial(tasks.update_fact_error, conn, start_date, end_date, run_id)),
        ]
        return steps

    def _run_tasks(self, conn, start_date, end_date):
        """Return ``(failed_task, error)``; both are None when everything succeeded."""
        failed_task = error = None
        try:
            sheets = utils.read_excel_sheets(self.source_file)
        except Exception as exc:
            sheets, failed_task, error = {}, "read_excel", str(exc)
            self.logger.error("Cannot read %s: %s", self.source_file, exc)

        for name, source, target, task in self._build_tasks(conn, sheets, start_date, end_date):
            if error is not None:
                self._log_skipped(conn, name, source, target)
                continue
            try:
                result = task()
            except Exception as exc:
                conn.rollback()
                result = {"success": False, "error": str(exc)}
            if not result.get("success"):
                failed_task = name
                error = f"{name}: {result.get('error') or 'task failed'}"
        return failed_task, error

    def _log_skipped(self, conn, name, source, target) -> None:
        conn.cursor().execute(
            "INSERT INTO audit.task_logs (execution_id, task_name, source_table, target_table, ended_at, status) "
            "VALUES (?, ?, ?, ?, SYSUTCDATETIME(), 'SKIPPED')",
            (self.execution_id, name, source, target),
        )
        conn.commit()
        self.logger.warning("SKIPPED %s", name)
