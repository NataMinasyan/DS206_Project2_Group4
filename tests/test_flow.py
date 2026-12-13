"""Orchestration tests for DimensionalDataFlow (no live database)."""
import uuid
from unittest.mock import MagicMock

import pytest

from pipeline_dimensional_data import config, flow

TASK_NAMES = ("load_staging", "validate_staging", "update_dimension", "update_fact", "update_fact_error")
TOTAL = 2 * len(config.STAGING_TABLES) + len(config.DIMENSIONS) + 2


@pytest.fixture
def env(monkeypatch):
    conn, calls = MagicMock(), []
    monkeypatch.setattr(flow, "get_logger", MagicMock())
    monkeypatch.setattr(flow, "set_execution_id", MagicMock())
    monkeypatch.setattr(flow.utils, "parse_db_config", lambda *a: {"mode": "docker"})
    monkeypatch.setattr(flow.utils, "parse_pipeline_config",
                        lambda *a: {"source_file": "data.xlsx", "max_invalid_ratio": 0.2})
    monkeypatch.setattr(flow.utils, "get_connection", lambda cfg: conn)
    monkeypatch.setattr(flow.utils, "read_excel_sheets", lambda path: {})

    def fake(name):
        def task(*args):
            calls.append((name, args))
            return {"success": True}
        return task

    for name in TASK_NAMES:
        monkeypatch.setattr(flow.tasks, name, fake(name))
    return conn, calls


def statements(conn, start):
    return [c.args[1] for c in conn.cursor().execute.call_args_list if c.args[0].startswith(start)]


def test_all_tasks_succeed_in_order(env):
    conn, calls = env
    pipeline = flow.DimensionalDataFlow()
    result = pipeline.exec("1996-07-01", "1998-05-31")
    assert result["success"] is True
    assert [name for name, _ in calls] == (
        ["load_staging"] * 10 + ["validate_staging"] * 10 + ["update_dimension"] * 8
        + ["update_fact", "update_fact_error"])
    assert all(pipeline.execution_id in args for _, args in calls)
    assert str(uuid.UUID(pipeline.execution_id)) == pipeline.execution_id
    assert statements(conn, "UPDATE audit.pipeline_runs")[0][0] == "SUCCESS"
    conn.close.assert_called_once()


@pytest.mark.parametrize("raises", [False, True])
def test_failure_gates_downstream_tasks(env, monkeypatch, raises):
    conn, calls = env

    def broken(*args):
        if raises:
            raise RuntimeError("boom")
        return {"success": False, "error": "boom"}

    monkeypatch.setattr(flow.tasks, "update_dimension", broken)
    result = flow.DimensionalDataFlow().exec("1996-07-01", "1998-05-31")
    assert result["success"] is False
    assert result["failed_task"] == "update_dim:Dim_Categories_SCD1"
    assert len(calls) == 20
    skipped = [c for c in conn.cursor().execute.call_args_list if "'SKIPPED'" in c.args[0]]
    assert len(skipped) == TOTAL - 21
    assert statements(conn, "UPDATE audit.pipeline_runs")[0][0] == "FAILED"
