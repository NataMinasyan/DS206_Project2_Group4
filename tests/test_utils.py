"""Unit tests for the root-level modules: utils.py, plus logger.py and the main.py CLI.

No database is needed: pyodbc and the file system are mocked, or tmp_path is used.
"""
from __future__ import annotations

import datetime as dt
import logging
import math
import os
import re
import sys
import types
import uuid
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import ClassVar
from unittest import mock

import numpy as np
import pandas as pd
import pyodbc
import pytest

import logger
import main
import utils

from .conftest import SAMPLE_CONFIG

pytestmark = pytest.mark.usefixtures("clean_env")

REPO_ROOT = Path(__file__).resolve().parents[1]
STAGING_SHEETS = [
    "Categories", "Customers", "Employees", "OrderDetails", "Orders",
    "Products", "Region", "Shippers", "Suppliers", "Territories",
]


# --------------------------------------------------------------------------- #
# parse_db_config
# --------------------------------------------------------------------------- #
class TestParseDbConfig:
    def test_local_section(self, config_file):
        cfg = utils.parse_db_config(config_file, "local")
        assert cfg == {
            "server": "localhost", "port": "", "database": "ORDER_DDS", "auth": "windows",
            "username": "", "password": "", "driver": "ODBC Driver 18 for SQL Server",
            "trust_server_certificate": "yes", "encrypt": "yes", "login_timeout": 30, "mode": "local",
        }

    def test_inline_comment_is_stripped(self, config_file):
        assert utils.parse_db_config(config_file, "local")["auth"] == "windows"

    def test_docker_section_takes_password_from_env(self, config_file, clean_env):
        clean_env.setenv("MSSQL_SA_PASSWORD", "S3cret!pass")
        cfg = utils.parse_db_config(config_file, "docker")
        assert (cfg["mode"], cfg["server"], cfg["port"], cfg["database"]) == ("docker", "localhost", "14333",
                                                                              "ORDER_DDS_DOCKER")
        assert (cfg["auth"], cfg["username"], cfg["password"]) == ("sql", "sa", "S3cret!pass")

    def test_docker_env_overrides(self, config_file, clean_env):
        for name, value in {"MSSQL_SERVER": "sqlserver", "MSSQL_PORT": "1433", "MSSQL_DATABASE": "ORDER_DDS_TEST",
                            "MSSQL_USER": "etl", "MSSQL_SA_PASSWORD": "pw", "MSSQL_DRIVER": "ODBC Driver 17"}.items():
            clean_env.setenv(name, value)
        cfg = utils.parse_db_config(config_file, "docker")
        assert (cfg["server"], cfg["port"], cfg["database"], cfg["username"], cfg["password"], cfg["driver"]) == \
            ("sqlserver", "1433", "ORDER_DDS_TEST", "etl", "pw", "ODBC Driver 17")

    def test_local_env_overrides(self, config_file, clean_env):
        for name, value in {"LOCAL_MSSQL_SERVER": "box\\SQLEXPRESS", "LOCAL_MSSQL_PORT": "1433",
                            "LOCAL_MSSQL_DATABASE": "ORDER_DDS_DEV", "LOCAL_MSSQL_AUTH": "SQL",
                            "LOCAL_MSSQL_USER": "me", "LOCAL_MSSQL_PASSWORD": "pw",
                            "LOCAL_MSSQL_DRIVER": "ODBC Driver 17 for SQL Server"}.items():
            clean_env.setenv(name, value)
        cfg = utils.parse_db_config(config_file, "local")
        assert (cfg["server"], cfg["port"], cfg["database"], cfg["auth"], cfg["username"], cfg["password"]) == \
            ("box\\SQLEXPRESS", "1433", "ORDER_DDS_DEV", "sql", "me", "pw")
        assert cfg["driver"] == "ODBC Driver 17 for SQL Server"

    def test_docker_variables_never_leak_into_local_mode(self, config_file, clean_env):
        clean_env.setenv("MSSQL_SERVER", "sqlserver")
        clean_env.setenv("MSSQL_SA_PASSWORD", "docker-secret")
        cfg = utils.parse_db_config(config_file, "local")
        assert cfg["server"] == "localhost" and cfg["password"] == ""

    def test_blank_env_variable_does_not_override(self, config_file, clean_env):
        clean_env.setenv("MSSQL_SA_PASSWORD", "pw")
        clean_env.setenv("MSSQL_SERVER", "   ")
        assert utils.parse_db_config(config_file, "docker")["server"] == "localhost"

    def test_password_in_file_is_ignored(self, make_config):
        path = make_config(SAMPLE_CONFIG.replace("username = sa\npassword =", "username = sa\npassword = in_file"))
        with pytest.raises(ValueError, match="password"):
            utils.parse_db_config(path, "docker")

    # mode selection order: argument > PIPELINE_MODE > "local"
    def test_mode_defaults_to_local(self, config_file):
        assert utils.parse_db_config(config_file)["mode"] == "local"

    def test_mode_from_environment(self, config_file, clean_env):
        clean_env.setenv("PIPELINE_MODE", "Docker")
        clean_env.setenv("MSSQL_SA_PASSWORD", "pw")
        assert utils.parse_db_config(config_file)["mode"] == "docker"

    def test_mode_argument_beats_environment(self, config_file, clean_env):
        clean_env.setenv("PIPELINE_MODE", "docker")
        assert utils.parse_db_config(config_file, "local")["mode"] == "local"

    def test_unknown_mode(self, config_file):
        with pytest.raises(ValueError, match="Unknown mode"):
            utils.parse_db_config(config_file, "cloud")

    # edge cases
    def test_empty_config_file(self, make_config):
        with pytest.raises(ValueError, match="empty"):
            utils.parse_db_config(make_config(""), "local")

    def test_missing_config_file(self, tmp_path):
        with pytest.raises(ValueError, match="not found"):
            utils.parse_db_config(str(tmp_path / "missing.cfg"), "local")

    @pytest.mark.parametrize("path", [None, "", "   "])
    def test_null_config_path(self, path):
        with pytest.raises(ValueError):
            utils.parse_db_config(path, "local")

    def test_missing_section(self, make_config):
        with pytest.raises(ValueError, match=r"no \[docker\] section"):
            utils.parse_db_config(make_config("[local]\nserver = x\n"), "docker")

    def test_empty_section(self, make_config):
        with pytest.raises(ValueError, match="empty"):
            utils.parse_db_config(make_config("[local]\nserver =\n[docker]\nserver = x\n"), "local")

    def test_not_an_ini_file(self, make_config):
        with pytest.raises(ValueError):
            utils.parse_db_config(make_config("this is not an ini file"), "local")

    def test_missing_password_docker(self, config_file):
        with pytest.raises(ValueError, match=r"Missing required SQL Server settings .*password.*MSSQL_SA_PASSWORD"):
            utils.parse_db_config(config_file, "docker")

    def test_missing_password_local_sql_auth(self, config_file, clean_env):
        clean_env.setenv("LOCAL_MSSQL_AUTH", "sql")
        clean_env.setenv("LOCAL_MSSQL_USER", "me")
        with pytest.raises(ValueError, match="LOCAL_MSSQL_PASSWORD"):
            utils.parse_db_config(config_file, "local")

    def test_missing_server(self, make_config):
        with pytest.raises(ValueError, match="server"):
            utils.parse_db_config(make_config(SAMPLE_CONFIG.replace("server   = localhost\nport     =\n",
                                                                    "server   =\nport     =\n")), "local")

    @pytest.mark.parametrize("env_name, value, message", [
        ("LOCAL_MSSQL_AUTH", "kerberos", "auth must be"),
        ("LOCAL_MSSQL_PORT", "14a", "port"),
        ("LOCAL_MSSQL_DATABASE", "ORDER_DDS; DROP DATABASE x", "Invalid SQL identifier"),
    ])
    def test_invalid_values(self, config_file, clean_env, env_name, value, message):
        clean_env.setenv(env_name, value)
        with pytest.raises(ValueError, match=message):
            utils.parse_db_config(config_file, "local")

    def test_invalid_login_timeout(self, make_config):
        with pytest.raises(ValueError, match="login_timeout"):
            utils.parse_db_config(make_config(SAMPLE_CONFIG.replace("login_timeout = 30", "login_timeout = soon", 1)),
                                  "local")

    def test_shipped_config_file(self, clean_env):
        assert utils.parse_db_config(str(REPO_ROOT / "sql_server_config.cfg"), "local")["database"] == "ORDER_DDS"
        clean_env.setenv("MSSQL_SA_PASSWORD", "pw")
        docker = utils.parse_db_config(str(REPO_ROOT / "sql_server_config.cfg"), "docker")
        assert (docker["database"], docker["port"]) == ("ORDER_DDS_DOCKER", "14333")


class TestParsePipelineConfig:
    def test_values(self, config_file):
        settings = utils.parse_pipeline_config(config_file)
        assert settings == {"source_file": str(REPO_ROOT / "data" / "raw_data_source.xlsx"),
                            "max_invalid_ratio": 0.20}

    def test_defaults_when_section_missing(self, make_config):
        settings = utils.parse_pipeline_config(make_config("[local]\nserver = x\n"))
        assert settings["max_invalid_ratio"] == 0.20
        assert settings["source_file"].endswith(str(Path("data") / "raw_data_source.xlsx"))

    def test_absolute_source_kept(self, make_config, tmp_path):
        source = tmp_path / "x.xlsx"
        settings = utils.parse_pipeline_config(make_config(f"[pipeline]\nsource_file = {source}\n"))
        assert settings["source_file"] == str(source)

    @pytest.mark.parametrize("ratio", ["1.5", "-0.1", "lots"])
    def test_invalid_ratio(self, make_config, ratio):
        with pytest.raises(ValueError, match="max_invalid_ratio"):
            utils.parse_pipeline_config(make_config(f"[pipeline]\nmax_invalid_ratio = {ratio}\n"))

    def test_shipped_source_file_exists(self):
        assert Path(utils.parse_pipeline_config(str(REPO_ROOT / "sql_server_config.cfg"))["source_file"]).is_file()


# --------------------------------------------------------------------------- #
# connections
# --------------------------------------------------------------------------- #
LOCAL_CFG = {"server": "localhost", "port": "", "database": "ORDER_DDS", "auth": "windows", "username": "",
             "password": "", "driver": "ODBC Driver 18 for SQL Server", "trust_server_certificate": "yes",
             "encrypt": "yes", "login_timeout": 30, "mode": "local"}
DOCKER_CFG = {**LOCAL_CFG, "port": "14333", "database": "ORDER_DDS_DOCKER", "auth": "sql", "username": "sa",
              "password": "Pa;ss=w}rd", "mode": "docker", "login_timeout": 15}


class TestConnection:
    def test_connection_string_windows_without_port(self):
        assert utils.build_connection_string(LOCAL_CFG) == (
            "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;DATABASE=ORDER_DDS;"
            "Encrypt=yes;TrustServerCertificate=yes;Trusted_Connection=yes;"
        )

    def test_connection_string_sql_auth_with_port_and_escaping(self):
        text = utils.build_connection_string(DOCKER_CFG)
        assert "SERVER=localhost,14333;" in text and "DATABASE=ORDER_DDS_DOCKER;" in text
        assert "UID=sa;" in text and "PWD={Pa;ss=w}}rd};" in text
        assert "Trusted_Connection" not in text

    def test_connection_string_other_database(self):
        assert "DATABASE=master;" in utils.build_connection_string(LOCAL_CFG, database="master")

    def test_get_connection_uses_manual_transactions(self, mock_conn):
        with mock.patch("utils.pyodbc.connect", return_value=mock_conn) as connect:
            assert utils.get_connection(DOCKER_CFG) is mock_conn
        connect.assert_called_once_with(utils.build_connection_string(DOCKER_CFG), autocommit=False, timeout=15)

    def test_get_connection_propagates_pyodbc_error(self):
        with mock.patch("utils.pyodbc.connect", side_effect=pyodbc.Error("08001", "server not found")), \
             pytest.raises(pyodbc.Error):
            utils.get_connection(LOCAL_CFG)

    @pytest.mark.parametrize("cfg", [None, {}, {"server": "x"}])
    def test_get_connection_rejects_empty_config(self, cfg):
        with mock.patch("utils.pyodbc.connect") as connect, pytest.raises(ValueError):
            utils.get_connection(cfg)
        connect.assert_not_called()


# --------------------------------------------------------------------------- #
# SQL files, templating, batches
# --------------------------------------------------------------------------- #
class TestReadSqlFile:
    def test_reads_file_and_drops_bom(self, tmp_path):
        path = tmp_path / "q.sql"
        path.write_text("﻿SELECT 1;", encoding="utf-8")
        assert utils.read_sql_file(str(path)) == "SELECT 1;"

    def test_reads_through_mocked_file_system(self):
        with mock.patch.object(Path, "is_file", return_value=True), \
             mock.patch.object(Path, "read_text", return_value="SELECT {table};") as read_text:
            assert utils.read_sql_file("/nowhere/update_dim_x.sql") == "SELECT {table};"
        read_text.assert_called_once_with(encoding="utf-8-sig")

    def test_missing_file_raises_file_not_found(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            utils.read_sql_file(str(tmp_path / "missing.sql"))

    def test_missing_file_mocked(self):
        with mock.patch.object(Path, "is_file", return_value=False), pytest.raises(FileNotFoundError):
            utils.read_sql_file("queries/update_fact.sql")

    def test_empty_file(self, tmp_path):
        path = tmp_path / "empty.sql"
        path.write_text("  \n", encoding="utf-8")
        with pytest.raises(ValueError, match="empty"):
            utils.read_sql_file(str(path))

    @pytest.mark.parametrize("path", [None, ""])
    def test_null_path(self, path):
        with pytest.raises(ValueError):
            utils.read_sql_file(path)


class TestRenderSql:
    def test_substitutes_all_placeholders(self):
        template = ("SELECT * FROM {database}.{schema}.{table} t JOIN {database}.{schema}.{staging_table} s "
                    "ON 1 = 1 JOIN {database}.{schema}.{history_table} h ON 1 = 1;")
        assert utils.render_sql(template, database="ORDER_DDS", schema="dbo", table="Dim_Region_SCD4",
                                staging_table="Staging_Raw_Region", history_table="Dim_Region_SCD4_History") == (
            "SELECT * FROM ORDER_DDS.dbo.Dim_Region_SCD4 t JOIN ORDER_DDS.dbo.Staging_Raw_Region s "
            "ON 1 = 1 JOIN ORDER_DDS.dbo.Dim_Region_SCD4_History h ON 1 = 1;"
        )

    def test_rejects_sql_injection(self):
        with pytest.raises(ValueError, match="Invalid SQL identifier"):
            utils.render_sql("SELECT * FROM {table};", table="x; DROP TABLE")

    @pytest.mark.parametrize("value", ["dbo.Fact_Orders", "1table", "", " table", "a-b", "[Dim]", "x'--", None, 5,
                                       "a" * 129])
    def test_rejects_invalid_identifiers(self, value):
        with pytest.raises(ValueError):
            utils.render_sql("SELECT * FROM {table};", table=value)

    def test_missing_placeholder_value(self):
        with pytest.raises(KeyError, match="schema"):
            utils.render_sql("SELECT * FROM {database}.{schema}.{table};", database="ORDER_DDS", table="T")

    def test_stray_brace(self):
        with pytest.raises(ValueError, match="braces"):
            utils.render_sql("SELECT '{' FROM {table};", table="T")

    @pytest.mark.parametrize("template", ["", "   ", None])
    def test_empty_template(self, template):
        with pytest.raises(ValueError):
            utils.render_sql(template, table="T")


class TestSplitSqlBatches:
    def test_splits_on_go_lines_only(self):
        script = "USE X;\nGO\nSELECT 1; -- GO here stays\n  go  \nSELECT 'GOTO';\nGO;\n"
        assert utils.split_sql_batches(script) == ["USE X;", "SELECT 1; -- GO here stays", "SELECT 'GOTO';"]

    def test_infrastructure_scripts_split_cleanly(self):
        for name in utils.DDL_SCRIPTS:
            batches = utils.split_sql_batches(utils.read_sql_file(str(utils.INFRASTRUCTURE_DIR / name)))
            assert batches and not any(line.strip().upper() == "GO" for b in batches for line in b.splitlines())


# --------------------------------------------------------------------------- #
# uuid, dates, env file
# --------------------------------------------------------------------------- #
def test_generate_uuid_is_valid_and_unique():
    first, second = utils.generate_uuid(), utils.generate_uuid()
    assert isinstance(first, str) and first != second
    assert str(uuid.UUID(first)) == first and uuid.UUID(first).version == 4


class TestParseDate:
    def test_valid(self):
        assert utils.parse_date("1996-07-04") == dt.date(1996, 7, 4)
        assert utils.parse_date(" 1998-05-31 ") == dt.date(1998, 5, 31)

    def test_date_objects_pass_through(self):
        assert utils.parse_date(dt.date(1997, 1, 1)) == dt.date(1997, 1, 1)
        assert utils.parse_date(dt.datetime(1997, 1, 1, 13, 5)) == dt.date(1997, 1, 1)

    @pytest.mark.parametrize("value", ["1996-13-01", "1996-02-30", "04/07/1996", "1996-7-4", "19960704",
                                       "1996-07-04T00:00", "", "   ", "abc", None, 19960704])
    def test_invalid(self, value):
        with pytest.raises(ValueError):
            utils.parse_date(value)


class TestLoadEnvFile:
    def test_loads_without_overriding(self, tmp_path, clean_env):
        env_file = tmp_path / ".env"
        env_file.write_text("# comment\nMSSQL_SA_PASSWORD='Str0ng!Pass'\nMSSQL_PORT=14333\nexport MSSQL_USER=sa\n"
                            "not a pair\n", encoding="utf-8")
        clean_env.setenv("MSSQL_PORT", "1433")
        applied = utils.load_env_file(env_file)
        assert applied == {"MSSQL_SA_PASSWORD": "Str0ng!Pass", "MSSQL_USER": "sa"}
        assert os.environ["MSSQL_PORT"] == "1433" and os.environ["MSSQL_SA_PASSWORD"] == "Str0ng!Pass"

    def test_missing_file_is_fine(self, tmp_path):
        assert utils.load_env_file(tmp_path / "nope.env") == {}


# --------------------------------------------------------------------------- #
# read_excel_sheets
# --------------------------------------------------------------------------- #
class TestReadExcelSheets:
    def test_cleans_values_with_mocked_reader(self):
        raw = pd.DataFrame({
            " OrderID ": [np.int64(1), 2, np.nan],
            "CustomerID": ["  ALFKI ", "", np.nan],
            "OrderDate": [dt.datetime(1996, 7, 4), pd.NaT, np.nan],
            "Note": ["line1_x000D_\nline2", "x\r", None],
            "Unnamed: 4": [np.nan, np.nan, np.nan],
        }, dtype=object)
        with mock.patch.object(Path, "is_file", return_value=True), \
             mock.patch("utils.pd.read_excel", return_value={"Orders": raw}) as read_excel:
            sheets = utils.read_excel_sheets("/nowhere/source.xlsx")
        read_excel.assert_called_once()
        assert read_excel.call_args.kwargs["sheet_name"] is None and read_excel.call_args.kwargs["dtype"] is object
        frame = sheets["Orders"]
        assert list(frame.columns) == ["OrderID", "CustomerID", "OrderDate", "Note"]
        assert len(frame) == 2  # the fully blank row is dropped
        assert frame.to_dict("records") == [
            {"OrderID": 1, "CustomerID": "ALFKI", "OrderDate": dt.date(1996, 7, 4), "Note": "line1\nline2"},
            {"OrderID": 2, "CustomerID": None, "OrderDate": None, "Note": "x"},
        ]
        assert type(frame.iloc[0]["OrderID"]) is int  # numpy scalar converted, pyodbc can bind it

    def test_datetimes_with_time_are_kept(self):
        raw = pd.DataFrame({"ts": [dt.datetime(1996, 7, 4, 10, 30), dt.datetime(1996, 7, 5)]}, dtype=object)
        with mock.patch.object(Path, "is_file", return_value=True), \
             mock.patch("utils.pd.read_excel", return_value={"S": raw}):
            values = utils.read_excel_sheets("x.xlsx")["S"]["ts"].tolist()
        assert values == [dt.datetime(1996, 7, 4, 10, 30), dt.datetime(1996, 7, 5)]

    def test_real_round_trip(self, tmp_path):
        path = tmp_path / "book.xlsx"
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            pd.DataFrame({"RegionID": [1, 2], "RegionDescription": [" Eastern ", None]}).to_excel(
                writer, sheet_name="Region", index=False)
            pd.DataFrame({"ShipperID": [1], "Phone": ["(503) 555-9831"]}).to_excel(
                writer, sheet_name="Shippers", index=False)
        sheets = utils.read_excel_sheets(str(path))
        assert list(sheets) == ["Region", "Shippers"]
        assert sheets["Region"].to_dict("records") == [{"RegionID": 1, "RegionDescription": "Eastern"},
                                                       {"RegionID": 2, "RegionDescription": None}]

    def test_missing_workbook(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            utils.read_excel_sheets(str(tmp_path / "missing.xlsx"))

    @pytest.mark.parametrize("path", [None, ""])
    def test_null_path(self, path):
        with pytest.raises(ValueError):
            utils.read_excel_sheets(path)

    def test_shipped_workbook(self):
        sheets = utils.read_excel_sheets(str(REPO_ROOT / "data" / "raw_data_source.xlsx"))
        assert sorted(sheets) == sorted(STAGING_SHEETS)
        for frame in sheets.values():
            assert not frame.empty
            assert all(frame[c].dtype == object for c in frame.columns)
            assert not any(isinstance(v, float) and math.isnan(v) for v in frame.to_numpy().ravel())  # no NaN left
        orders = sheets["Orders"]
        assert list(orders.columns)[:4] == ["OrderID", "CustomerID", "EmployeeID", "OrderDate"]
        assert all(type(v) is dt.date for v in orders["OrderDate"])
        assert orders["ShippedDate"].isna().any()  # unshipped orders -> None
        assert not any("_x000D_" in str(v) for v in sheets["Employees"]["Address"])
        assert sheets["Territories"]["TerritoryID"].iloc[0] == "01581"  # text key keeps its leading zero


# --------------------------------------------------------------------------- #
# ensure_database (local-mode bootstrap)
# --------------------------------------------------------------------------- #
class TestEnsureDatabase:
    def test_existing_database_is_left_alone(self, mock_conn):
        mock_conn.cursor_mock.fetchone.side_effect = [(7,), (101, 202)]
        with mock.patch("utils.pyodbc.connect", return_value=mock_conn) as connect:
            assert utils.ensure_database(LOCAL_CFG) is False
        assert "DATABASE=master;" in connect.call_args.args[0]
        assert connect.call_args.kwargs["autocommit"] is True
        assert mock_conn.cursor_mock.execute.call_count == 2  # only the two existence checks
        mock_conn.close.assert_called_once()

    def test_missing_database_runs_scripts_with_configured_name(self, mock_conn):
        mock_conn.cursor_mock.fetchone.return_value = (None,)
        with mock.patch("utils.pyodbc.connect", return_value=mock_conn):
            assert utils.ensure_database(DOCKER_CFG) is True
        batches = [c.args[0] for c in mock_conn.cursor_mock.execute.call_args_list[1:]]
        expected = sum(len(utils.split_sql_batches(utils.read_sql_file(str(utils.INFRASTRUCTURE_DIR / n))))
                       for n in utils.DDL_SCRIPTS)
        assert len(batches) == expected
        assert "CREATE DATABASE ORDER_DDS_DOCKER" in batches[0]
        assert all("ORDER_DDS_DOCKER_DOCKER" not in b for b in batches)
        assert all(not re.search(r"\bORDER_DDS\b", b) for b in batches)
        mock_conn.close.assert_called_once()

    def test_incomplete_database_is_completed(self, mock_conn, tmp_path):
        for name in utils.DDL_SCRIPTS:
            (tmp_path / name).write_text(f"USE ORDER_DDS;\nGO\nSELECT '{name}';\nGO\n", encoding="utf-8")
        mock_conn.cursor_mock.fetchone.side_effect = [(7,), (101, None)]  # database exists, a table is missing
        with mock.patch("utils.pyodbc.connect", return_value=mock_conn):
            assert utils.ensure_database(LOCAL_CFG, scripts_dir=tmp_path) is True
        assert mock_conn.cursor_mock.execute.call_count == 2 + 2 * len(utils.DDL_SCRIPTS)

    def test_sql_error_propagates_and_closes_connection(self, mock_conn, tmp_path):
        for name in utils.DDL_SCRIPTS:
            (tmp_path / name).write_text("SELECT 1;\n", encoding="utf-8")
        cursor = mock_conn.cursor_mock
        cursor.fetchone.return_value = None
        cursor.execute.side_effect = [cursor, pyodbc.ProgrammingError("42000", "syntax error")]
        with mock.patch("utils.pyodbc.connect", return_value=mock_conn), pytest.raises(pyodbc.Error):
            utils.ensure_database(LOCAL_CFG, scripts_dir=tmp_path)
        mock_conn.close.assert_called_once()

    def test_connection_error_propagates(self):
        with mock.patch("utils.pyodbc.connect", side_effect=pyodbc.Error("08001", "no server")), \
             pytest.raises(pyodbc.Error):
            utils.ensure_database(LOCAL_CFG)

    def test_invalid_database_name(self):
        with mock.patch("utils.pyodbc.connect") as connect, pytest.raises(ValueError):
            utils.ensure_database({**LOCAL_CFG, "database": "x]; DROP DATABASE y; --"})
        connect.assert_not_called()


# --------------------------------------------------------------------------- #
# logger.py
# --------------------------------------------------------------------------- #
class TestLogger:
    def test_no_duplicate_handlers(self):
        # count only the pipeline's own handlers: pytest may attach its capture handlers too
        def own_handlers(log):
            return [h for h in log.handlers if getattr(h, "_pipeline_handler", False)]

        first = logger.get_logger()
        count = len(own_handlers(first))
        second = logger.get_logger()
        assert first is second and count == len(own_handlers(second)) == 2
        logger.get_logger("tasks")
        assert len(own_handlers(logging.getLogger(logger.BASE_LOGGER_NAME))) == 2

    def test_child_loggers_share_the_pipeline_handlers(self):
        assert logger.get_logger("tasks").name == "dimensional_data_pipeline.tasks"
        assert logger.get_logger("dimensional_data_pipeline.flow").name == "dimensional_data_pipeline.flow"
        assert logger.get_logger("tasks").handlers == []  # records propagate to the base logger

    def test_file_handler_target_and_rotation(self):
        handlers = logger.get_logger().handlers
        file_handler = next(h for h in handlers if isinstance(h, RotatingFileHandler))
        assert Path(file_handler.baseFilename) == REPO_ROOT / "logs" / "logs_dimensional_data_pipeline.txt"
        assert (file_handler.maxBytes, file_handler.backupCount) == (5 * 1024 * 1024, 5)
        assert any(type(h) is logging.StreamHandler for h in handlers)

    def test_execution_id_is_on_every_record(self):
        record = logging.LogRecord("dimensional_data_pipeline.tasks", logging.INFO, __file__, 1, "hello", None, None)
        logger.set_execution_id("1234-abcd")
        logger.ExecutionIdFilter().filter(record)
        line = logging.Formatter(logger.LOG_FORMAT).format(record)
        assert line.endswith("| INFO     | 1234-abcd | dimensional_data_pipeline.tasks | hello")

    def test_default_execution_id(self):
        logger.set_execution_id("x")
        logger.set_execution_id(None)
        assert logger.get_execution_id() == "-"

    def test_line_written_to_log_file(self):
        marker = utils.generate_uuid()
        logger.set_execution_id(marker)
        log = logger.get_logger("test_utils")
        log.info("log file check")
        for handler in logging.getLogger(logger.BASE_LOGGER_NAME).handlers:
            handler.flush()
        lines = [ln for ln in logger.LOG_FILE.read_text(encoding="utf-8").splitlines() if marker in ln]
        assert len(lines) == 1 and lines[0].endswith(f"| {marker} | dimensional_data_pipeline.test_utils | log file check")

    def test_set_log_level(self):
        base = logging.getLogger(logger.BASE_LOGGER_NAME)
        try:
            logger.set_log_level("debug")
            assert base.level == logging.DEBUG
            with pytest.raises(ValueError):
                logger.set_log_level("LOUD")
        finally:
            logger.set_log_level(logging.INFO)


# --------------------------------------------------------------------------- #
# main.py (the flow is replaced by a fake module; no database)
# --------------------------------------------------------------------------- #
class FakeFlow:
    instances: ClassVar[list[FakeFlow]] = []
    result: ClassVar[dict | Exception] = {"success": True}

    def __init__(self, config_path="sql_server_config.cfg", mode=None, source_file=None):
        self.config_path, self.mode, self.source_file = config_path, mode, source_file
        self.execution_id = utils.generate_uuid()
        self.exec_args = None
        FakeFlow.instances.append(self)

    def exec(self, start_date, end_date):
        self.exec_args = (start_date, end_date)
        if isinstance(FakeFlow.result, Exception):
            raise FakeFlow.result
        return FakeFlow.result


@pytest.fixture
def fake_flow(monkeypatch):
    package = types.ModuleType("pipeline_dimensional_data")
    package.__path__ = []
    module = types.ModuleType("pipeline_dimensional_data.flow")
    module.DimensionalDataFlow = FakeFlow
    package.flow = module
    monkeypatch.setitem(sys.modules, "pipeline_dimensional_data", package)
    monkeypatch.setitem(sys.modules, "pipeline_dimensional_data.flow", module)
    monkeypatch.setattr(main.utils, "load_env_file", lambda *a, **k: {})  # ignore a developer's real .env
    FakeFlow.instances, FakeFlow.result = [], {"success": True}
    return FakeFlow


@pytest.fixture
def ensure_db():
    with mock.patch("main.utils.ensure_database", return_value=False) as patched:
        yield patched


ARGS = ["--start_date=1996-07-01", "--end_date=1998-05-31"]


class TestMain:
    def test_success_in_local_mode(self, fake_flow, ensure_db, config_file):
        assert main.main(ARGS + ["--config", config_file]) == 0
        flow = fake_flow.instances[0]
        assert (flow.config_path, flow.mode, flow.source_file) == (config_file, "local", None)
        assert flow.exec_args == (dt.date(1996, 7, 1), dt.date(1998, 5, 31))
        ensure_db.assert_called_once()
        assert logger.get_execution_id() == flow.execution_id

    def test_docker_mode_skips_database_bootstrap(self, fake_flow, ensure_db, config_file, clean_env):
        clean_env.setenv("MSSQL_SA_PASSWORD", "pw")
        assert main.main(ARGS + ["--config", config_file, "--mode", "docker", "--log-level", "debug"]) == 0
        assert fake_flow.instances[0].mode == "docker"
        ensure_db.assert_not_called()

    def test_source_is_passed_through(self, fake_flow, ensure_db, config_file):
        source = str(REPO_ROOT / "data" / "raw_data_source.xlsx")
        assert main.main(ARGS + ["--config", config_file, "--source", source]) == 0
        assert fake_flow.instances[0].source_file == source

    def test_pipeline_failure_exits_1(self, fake_flow, ensure_db, config_file):
        fake_flow.result = {"success": False, "error": "update_dim:Dim_Region_SCD4 failed"}
        assert main.main(ARGS + ["--config", config_file]) == 1

    def test_pipeline_crash_exits_1(self, fake_flow, ensure_db, config_file):
        fake_flow.result = RuntimeError("boom")
        assert main.main(ARGS + ["--config", config_file]) == 1

    def test_database_bootstrap_failure_exits_1(self, fake_flow, config_file):
        with mock.patch("main.utils.ensure_database", side_effect=pyodbc.Error("08001", "no server")):
            assert main.main(ARGS + ["--config", config_file]) == 1
        assert fake_flow.instances == []

    @pytest.mark.parametrize("argv", [
        [],                                                         # both dates missing
        ["--start_date=1996-07-01"],                                # end date missing
        ["--start_date=07/01/1996", "--end_date=1998-05-31"],       # wrong format
        ["--start_date=1996-02-30", "--end_date=1998-05-31"],       # impossible date
        ["--start_date=1998-06-01", "--end_date=1998-05-31"],       # start after end
        ARGS + ["--mode", "cloud"],
        ARGS + ["--log-level", "LOUD"],
    ])
    def test_bad_arguments_exit_2(self, fake_flow, ensure_db, argv):
        with pytest.raises(SystemExit) as exc:
            main.main(argv)
        assert exc.value.code == 2
        assert fake_flow.instances == []

    def test_missing_config_exits_2(self, fake_flow, ensure_db, tmp_path):
        assert main.main(ARGS + ["--config", str(tmp_path / "missing.cfg")]) == 2

    def test_docker_without_password_exits_2(self, fake_flow, ensure_db, config_file):
        assert main.main(ARGS + ["--config", config_file, "--mode", "docker"]) == 2
        assert fake_flow.instances == []

    def test_missing_source_exits_2(self, fake_flow, ensure_db, config_file, tmp_path):
        assert main.main(ARGS + ["--config", config_file, "--source", str(tmp_path / "none.xlsx")]) == 2
        ensure_db.assert_not_called()
