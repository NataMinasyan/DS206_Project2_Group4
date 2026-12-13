"""Shared pytest fixtures and settings for the whole test suite.

* ``integration`` marker: tests that need the Dockerized SQL Server.
  Unit tests only: ``pytest -m "not integration"``.
* ``clean_env``: removes every pipeline-related environment variable for one test.
* ``config_file`` / ``make_config``: temporary ``sql_server_config.cfg`` files.
* ``mock_conn``: a MagicMock pyodbc connection whose ``cursor()`` returns ``mock_conn.cursor_mock``.
"""
from __future__ import annotations

import sys
from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from logger import set_execution_id  # needs ROOT on sys.path

# Every environment variable that utils.parse_db_config reads.
PIPELINE_ENV_VARS = (
    "PIPELINE_MODE",
    "MSSQL_SERVER", "MSSQL_PORT", "MSSQL_DATABASE", "MSSQL_AUTH", "MSSQL_USER", "MSSQL_SA_PASSWORD", "MSSQL_DRIVER",
    "LOCAL_MSSQL_SERVER", "LOCAL_MSSQL_PORT", "LOCAL_MSSQL_DATABASE", "LOCAL_MSSQL_AUTH", "LOCAL_MSSQL_USER",
    "LOCAL_MSSQL_PASSWORD", "LOCAL_MSSQL_DRIVER",
)

SAMPLE_CONFIG = """\
[local]
server   = localhost
port     =
database = ORDER_DDS
auth     = windows          ; windows | sql
username =
password =
driver   = ODBC Driver 18 for SQL Server
trust_server_certificate = yes
encrypt  = yes
login_timeout = 30

[docker]
server   = localhost
port     = 14333
database = ORDER_DDS_DOCKER
auth     = sql
username = sa
password =
driver   = ODBC Driver 18 for SQL Server
trust_server_certificate = yes
encrypt  = yes
login_timeout = 30

[pipeline]
source_file = data/raw_data_source.xlsx
max_invalid_ratio = 0.20
"""


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "integration: end-to-end tests against the Dockerized SQL Server (docker compose up -d first)",
    )


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Unset all pipeline environment variables for this test; returns ``monkeypatch`` to set new ones.

    Each variable is first set and then deleted through monkeypatch, so teardown restores the original
    state even for variables the test (or code under test, e.g. ``load_env_file``) creates.
    """
    for name in PIPELINE_ENV_VARS:
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    return monkeypatch


@pytest.fixture
def make_config(tmp_path: Path) -> Callable[..., str]:
    """Factory: ``make_config(text=SAMPLE_CONFIG, name="sql_server_config.cfg")`` -> path of a temp config file."""

    def _make(text: str = SAMPLE_CONFIG, name: str = "sql_server_config.cfg") -> str:
        path = tmp_path / name
        path.write_text(text, encoding="utf-8")
        return str(path)

    return _make


@pytest.fixture
def config_file(make_config: Callable[..., str]) -> str:
    """Path of a temporary config file with ``[local]``, ``[docker]`` and ``[pipeline]`` sections."""
    return make_config()


@pytest.fixture
def mock_conn() -> MagicMock:
    """A fake pyodbc connection.

    ``mock_conn.cursor()`` always returns the same cursor mock (also ``mock_conn.cursor_mock``);
    ``execute`` returns the cursor (like pyodbc), ``fetchone`` returns None, ``fetchall`` [] and
    ``nextset`` False. Override them per test, e.g. ``mock_conn.cursor_mock.fetchone.return_value = (1,)``.
    """
    conn = MagicMock(name="connection")
    cursor = MagicMock(name="cursor")
    cursor.execute.return_value = cursor
    cursor.fetchone.return_value = None
    cursor.fetchall.return_value = []
    cursor.nextset.return_value = False
    conn.cursor.return_value = cursor
    conn.cursor_mock = cursor
    return conn


@pytest.fixture(autouse=True)
def _reset_execution_id():
    """Keep the logging execution_id from leaking between tests."""
    set_execution_id(None)
    yield
    set_execution_id(None)
