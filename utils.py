"""Flow-agnostic helpers for the ORDER_DDS pipeline.

Config parsing, SQL Server connections, SQL file reading and templating, UUIDs, date parsing,
Excel reading and the local-mode database bootstrap. Nothing in this module knows about the
dimensional flow, so any pipeline can reuse it.
"""
from __future__ import annotations

import configparser
import datetime as dt
import math
import os
import re
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pandas as pd
import pyodbc

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_CONFIG_PATH = "sql_server_config.cfg"
DEFAULT_SOURCE_FILE = "data/raw_data_source.xlsx"
DEFAULT_MAX_INVALID_RATIO = 0.20

INFRASTRUCTURE_DIR = PROJECT_ROOT / "infrastructure_initiation"
# Execution order matters: database, then staging tables, then dimensional + audit tables.
DDL_SCRIPTS = (
    "dimensional_db_creation.sql",
    "staging_raw_table_creation.sql",
    "dimensional_db_table_creation.sql",
)
# Database name hard-coded in the DDL scripts; replaced by the configured name when they run.
DDL_TEMPLATE_DATABASE = "ORDER_DDS"

MODES = ("local", "docker")
DEFAULT_MODE = "local"
AUTH_MODES = ("windows", "sql")
CONFIG_KEYS = (
    "server", "port", "database", "auth", "username", "password", "driver",
    "trust_server_certificate", "encrypt", "login_timeout",
)

# Environment variable -> config key, per mode. Separate names so that the Docker password
# can never leak into a local connection (and vice versa).
ENV_OVERRIDES: dict[str, dict[str, str]] = {
    "local": {
        "LOCAL_MSSQL_SERVER": "server",
        "LOCAL_MSSQL_PORT": "port",
        "LOCAL_MSSQL_DATABASE": "database",
        "LOCAL_MSSQL_AUTH": "auth",
        "LOCAL_MSSQL_USER": "username",
        "LOCAL_MSSQL_PASSWORD": "password",
        "LOCAL_MSSQL_DRIVER": "driver",
    },
    "docker": {
        "MSSQL_SERVER": "server",
        "MSSQL_PORT": "port",
        "MSSQL_DATABASE": "database",
        "MSSQL_AUTH": "auth",
        "MSSQL_USER": "username",
        "MSSQL_SA_PASSWORD": "password",
        "MSSQL_DRIVER": "driver",
    },
}
PASSWORD_ENV = {"local": "LOCAL_MSSQL_PASSWORD", "docker": "MSSQL_SA_PASSWORD"}

IDENTIFIER_PATTERN = r"[A-Za-z_][A-Za-z0-9_]*"
_MAX_IDENTIFIER_LENGTH = 128  # SQL Server sysname
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_GO_LINE_RE = re.compile(r"^[ \t]*GO[ \t]*;?[ \t]*$", re.IGNORECASE | re.MULTILINE)
_YES = ("yes", "true", "1", "on")
_NO = ("no", "false", "0", "off")


# --------------------------------------------------------------------------- #
# paths and environment
# --------------------------------------------------------------------------- #
def resolve_path(path: str | os.PathLike) -> Path:
    """Return ``path`` as a Path, falling back to the repository root for relative paths.

    A relative path is used as given when it exists from the current working directory,
    otherwise it is looked up under the repository root (so ``python /repo/main.py`` works
    from any directory). If neither exists, the path is returned unchanged so the caller
    raises a meaningful error.
    """
    candidate = Path(path).expanduser()
    if candidate.is_absolute() or candidate.exists():
        return candidate
    rooted = PROJECT_ROOT / candidate
    return rooted if rooted.exists() else candidate


def load_env_file(path: str | os.PathLike | None = None) -> dict[str, str]:
    """Load ``KEY=VALUE`` lines from a ``.env`` file into ``os.environ``.

    Variables that are already set are never overridden. A missing file is not an error
    (``.env`` is optional). Returns the variables that were applied.
    """
    env_path = Path(path) if path else PROJECT_ROOT / ".env"
    applied: dict[str, str] = {}
    if not env_path.is_file():
        return applied
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = value
            applied[key] = value
    return applied


# --------------------------------------------------------------------------- #
# configuration
# --------------------------------------------------------------------------- #
def _read_config(path: str | os.PathLike) -> configparser.ConfigParser:
    """Read an INI file; ValueError when it is missing, unparsable or has no sections."""
    if path is None or not str(path).strip():
        raise ValueError("No config file path given")
    config_path = resolve_path(path)
    if not config_path.is_file():
        raise ValueError(f"Config file not found: {config_path}")
    parser = configparser.ConfigParser(inline_comment_prefixes=(";", "#"), interpolation=None)
    try:
        parser.read(config_path, encoding="utf-8")
    except configparser.Error as exc:
        raise ValueError(f"Config file {config_path} is not valid: {exc}") from exc
    if not parser.sections():
        raise ValueError(f"Config file is empty: {config_path}")
    return parser


def resolve_mode(mode: str | None = None) -> str:
    """Pick the connection mode: explicit argument > env ``PIPELINE_MODE`` > ``local``."""
    value = (mode or os.environ.get("PIPELINE_MODE") or DEFAULT_MODE).strip().lower()
    if value not in MODES:
        raise ValueError(f"Unknown mode {value!r}: expected one of {', '.join(MODES)}")
    return value


def _yes_no(value: str, key: str) -> str:
    normalised = (value or "yes").strip().lower()
    if normalised in _YES:
        return "yes"
    if normalised in _NO:
        return "no"
    raise ValueError(f"{key} must be yes or no, got {value!r}")


def parse_db_config(path: str = DEFAULT_CONFIG_PATH, mode: str | None = None) -> dict:
    """Parse the SQL Server connection settings for one mode.

    Reads section ``[local]`` or ``[docker]`` of the config file (mode from the argument,
    else env ``PIPELINE_MODE``, else ``local``), then applies the environment overrides of
    that mode (see ``ENV_OVERRIDES``). The password is taken only from the environment
    (``MSSQL_SA_PASSWORD`` for docker, ``LOCAL_MSSQL_PASSWORD`` for local); a password
    written in the file is ignored.

    Returns a dict with the keys ``server, port, database, auth, username, password,
    driver, trust_server_certificate, encrypt, login_timeout, mode``. ``port`` is a
    string (empty means "let the driver choose") and ``login_timeout`` an int.

    Raises:
        ValueError: missing or empty config file, missing or empty section, unknown mode
            or auth, invalid value, or missing required setting (``sql`` auth needs a
            username and a password).
    """
    resolved_mode = resolve_mode(mode)
    parser = _read_config(path)
    if not parser.has_section(resolved_mode):
        raise ValueError(f"Config file {path} has no [{resolved_mode}] section")
    section = {key: (value or "").strip() for key, value in parser.items(resolved_mode)}
    if not any(section.values()):
        raise ValueError(f"Config section [{resolved_mode}] in {path} is empty")

    cfg: dict[str, Any] = {key: section.get(key, "") for key in CONFIG_KEYS}
    cfg["password"] = ""  # passwords come from the environment only
    for env_name, key in ENV_OVERRIDES[resolved_mode].items():
        value = os.environ.get(env_name)
        if value is not None and value.strip():
            cfg[key] = value if key == "password" else value.strip()

    cfg["auth"] = (cfg["auth"] or "sql").lower()
    if cfg["auth"] not in AUTH_MODES:
        raise ValueError(f"auth must be one of {', '.join(AUTH_MODES)}, got {cfg['auth']!r}")
    if cfg["port"] and not str(cfg["port"]).isdigit():
        raise ValueError(f"port must be a number or empty, got {cfg['port']!r}")
    cfg["trust_server_certificate"] = _yes_no(cfg["trust_server_certificate"], "trust_server_certificate")
    cfg["encrypt"] = _yes_no(cfg["encrypt"], "encrypt")
    try:
        cfg["login_timeout"] = int(cfg["login_timeout"] or 30)
    except ValueError:
        raise ValueError(f"login_timeout must be an integer, got {cfg['login_timeout']!r}") from None
    if cfg["login_timeout"] < 0:
        raise ValueError("login_timeout must not be negative")

    required = ["server", "database", "driver"]
    if cfg["auth"] == "sql":
        required += ["username", "password"]
    missing = [key for key in required if not cfg[key]]
    if missing:
        hint = f" (set {PASSWORD_ENV[resolved_mode]})" if "password" in missing else ""
        raise ValueError(
            f"Missing required SQL Server settings for mode '{resolved_mode}': {', '.join(missing)}{hint}"
        )
    validate_identifier(cfg["database"], "database")
    cfg["mode"] = resolved_mode
    return cfg


def parse_pipeline_config(path: str = DEFAULT_CONFIG_PATH) -> dict:
    """Return ``{"source_file": str, "max_invalid_ratio": float}`` from section ``[pipeline]``.

    Missing keys (or a missing section) fall back to ``data/raw_data_source.xlsx`` and
    ``0.20``. A relative ``source_file`` is resolved against the repository root.

    Raises:
        ValueError: missing or empty config file, or ``max_invalid_ratio`` not in [0, 1].
    """
    parser = _read_config(path)
    section = parser["pipeline"] if parser.has_section("pipeline") else {}
    source = Path((section.get("source_file") or DEFAULT_SOURCE_FILE).strip()).expanduser()
    if not source.is_absolute():
        source = PROJECT_ROOT / source
    raw_ratio = (section.get("max_invalid_ratio") or str(DEFAULT_MAX_INVALID_RATIO)).strip()
    try:
        ratio = float(raw_ratio)
    except ValueError:
        raise ValueError(f"max_invalid_ratio must be a number, got {raw_ratio!r}") from None
    if not 0.0 <= ratio <= 1.0:
        raise ValueError(f"max_invalid_ratio must be between 0 and 1, got {ratio}")
    return {"source_file": str(source), "max_invalid_ratio": ratio}


def describe_target(cfg: Mapping[str, Any]) -> str:
    """Secret-free, one-line description of a connection config (for log messages)."""
    port = f",{cfg['port']}" if cfg.get("port") else ""
    return (f"mode={cfg.get('mode', '?')} server={cfg.get('server')}{port} "
            f"database={cfg.get('database')} auth={cfg.get('auth')}")


# --------------------------------------------------------------------------- #
# connections
# --------------------------------------------------------------------------- #
def _odbc_value(value: str) -> str:
    """Brace-quote a connection-string value when it contains characters ODBC treats specially."""
    if any(ch in value for ch in ";{}=") or value != value.strip():
        return "{" + value.replace("}", "}}") + "}"
    return value


def build_connection_string(cfg: Mapping[str, Any], database: str | None = None) -> str:
    """Build the ODBC connection string for ``cfg`` (optionally for another ``database``).

    Format: ``DRIVER={...};SERVER=host[,port];DATABASE=...;Encrypt=..;TrustServerCertificate=..;``
    followed by ``Trusted_Connection=yes`` (windows auth) or ``UID=..;PWD=..`` (sql auth).
    """
    port = str(cfg.get("port") or "").strip()
    server = f"{cfg['server']},{port}" if port else str(cfg["server"])
    parts = [
        f"DRIVER={{{cfg['driver']}}}",
        f"SERVER={server}",
        f"DATABASE={database or cfg['database']}",
        f"Encrypt={cfg.get('encrypt') or 'yes'}",
        f"TrustServerCertificate={cfg.get('trust_server_certificate') or 'yes'}",
    ]
    if cfg.get("auth") == "windows":
        parts.append("Trusted_Connection=yes")
    else:
        parts.append(f"UID={_odbc_value(str(cfg.get('username') or ''))}")
        parts.append(f"PWD={_odbc_value(str(cfg.get('password') or ''))}")
    return ";".join(parts) + ";"


def get_connection(cfg: dict, *, database: str | None = None, autocommit: bool = False) -> pyodbc.Connection:
    """Open a pyodbc connection described by ``cfg`` (as returned by :func:`parse_db_config`).

    Transactions are explicit (``autocommit=False``) unless asked otherwise: the caller
    commits or rolls back. ``database`` connects to another database on the same server
    (``ensure_database`` uses ``master``).

    Raises:
        ValueError: ``cfg`` is empty or lacks server/database/driver.
        pyodbc.Error: the driver could not connect (propagated unchanged).
    """
    if not cfg:
        raise ValueError("Connection config is empty")
    missing = [key for key in ("server", "database", "driver") if not cfg.get(key)]
    if missing:
        raise ValueError(f"Connection config is missing: {', '.join(missing)}")
    timeout = int(cfg.get("login_timeout") or 30)
    return pyodbc.connect(build_connection_string(cfg, database), autocommit=autocommit, timeout=timeout)


# --------------------------------------------------------------------------- #
# identifiers, uuids, dates
# --------------------------------------------------------------------------- #
def validate_identifier(value: Any, name: str = "identifier") -> str:
    """Allow-list a SQL identifier (database, schema, table name).

    T-SQL cannot bind identifiers as query parameters, so every name that is pasted into
    SQL text must match ``^[A-Za-z_][A-Za-z0-9_]*$``. This blocks SQL injection.

    Raises:
        ValueError: ``value`` is not a string or does not match the pattern.
    """
    if (not isinstance(value, str) or len(value) > _MAX_IDENTIFIER_LENGTH
            or re.fullmatch(IDENTIFIER_PATTERN, value) is None):
        raise ValueError(f"Invalid SQL identifier for {name}: {value!r}")
    return value


def generate_uuid() -> str:
    """Return a new random UUID4 as a string (used as the run's execution_id)."""
    return str(uuid.uuid4())


def parse_date(value: str) -> dt.date:
    """Parse a ``YYYY-MM-DD`` string strictly into a ``datetime.date``.

    ``date``/``datetime`` objects are accepted and returned as a ``date``.

    Raises:
        ValueError: ``value`` is None, blank, not zero-padded ``YYYY-MM-DD`` or not a real date.
    """
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    text = value.strip() if isinstance(value, str) else ""
    if not _DATE_RE.fullmatch(text):
        raise ValueError(f"Invalid date {value!r}: expected YYYY-MM-DD")
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        raise ValueError(f"Invalid date {value!r}: not a real calendar date") from None


# --------------------------------------------------------------------------- #
# SQL files and templating
# --------------------------------------------------------------------------- #
def read_sql_file(path: str) -> str:
    """Read a ``.sql`` file as UTF-8 (a BOM is dropped).

    Relative paths are tried from the working directory first, then from the repository root.

    Raises:
        ValueError: ``path`` is None or blank, or the file is empty.
        FileNotFoundError: the file does not exist.
    """
    if path is None or not str(path).strip():
        raise ValueError("No SQL file path given")
    sql_path = resolve_path(path)
    if not sql_path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")
    text = sql_path.read_text(encoding="utf-8-sig")
    if not text.strip():
        raise ValueError(f"SQL file is empty: {sql_path}")
    return text


def render_sql(template: str, **identifiers: str) -> str:
    """Substitute identifier placeholders in a SQL template.

    Typical placeholders: ``{database}``, ``{schema}``, ``{table}``, ``{staging_table}``,
    ``{history_table}``. Every value is checked with :func:`validate_identifier` before
    ``str.format_map`` is applied, so the template must contain no other braces.

    Raises:
        ValueError: empty template, an invalid identifier value, or a stray brace.
        KeyError: the template uses a placeholder that has no value.
    """
    if not isinstance(template, str) or not template.strip():
        raise ValueError("SQL template is empty")
    safe = {key: validate_identifier(value, key) for key, value in identifiers.items()}
    try:
        return template.format_map(safe)
    except KeyError as exc:
        raise KeyError(f"No value supplied for SQL placeholder {{{exc.args[0]}}}") from None
    except (IndexError, ValueError) as exc:
        raise ValueError(f"SQL template contains braces that are not placeholders: {exc}") from exc


def split_sql_batches(script: str) -> list[str]:
    """Split a sqlcmd-style script into batches on lines that contain only ``GO``."""
    return [batch.strip() for batch in _GO_LINE_RE.split(script) if batch.strip()]


def _database_is_ready(cursor: pyodbc.Cursor, database: str) -> bool:
    """True when ``database`` exists and already holds the last objects the DDL scripts create."""
    cursor.execute("SELECT DB_ID(?);", database)
    row = cursor.fetchone()
    if row is None or row[0] is None:
        return False
    cursor.execute("SELECT OBJECT_ID(?), OBJECT_ID(?);",
                   f"{database}.dbo.Fact_Error", f"{database}.audit.quarantine")
    row = cursor.fetchone()
    return row is not None and row[0] is not None and row[1] is not None


def ensure_database(cfg: dict, scripts_dir: str | os.PathLike | None = None) -> bool:
    """Create the configured database and all its objects if they do not exist yet (local mode).

    Connects to ``master`` with autocommit on. When the database or its tables are missing,
    the three scripts in ``infrastructure_initiation/`` are run in order, split on ``GO``
    lines, with the hard-coded ``ORDER_DDS`` replaced by ``cfg["database"]``. The scripts are
    idempotent. The first run also fills ``Dim_Date`` (about 3 million rows), which takes a
    while. In Docker mode the ``sqlserver-init`` container does this instead.

    Returns:
        True if the scripts were run, False if the database was already complete.

    Raises:
        ValueError: invalid database name.
        FileNotFoundError: a DDL script is missing.
        pyodbc.Error: connection or SQL failure.
    """
    database = validate_identifier(cfg.get("database") if cfg else None, "database")
    folder = Path(scripts_dir) if scripts_dir else INFRASTRUCTURE_DIR
    conn = get_connection(cfg, database="master", autocommit=True)
    try:
        cursor = conn.cursor()
        if _database_is_ready(cursor, database):
            return False
        for script_name in DDL_SCRIPTS:
            script = read_sql_file(str(folder / script_name))
            script = re.sub(rf"\b{DDL_TEMPLATE_DATABASE}\b", database, script)
            for batch in split_sql_batches(script):
                cursor.execute(batch)
                while cursor.nextset():  # drain every result set so errors in later statements surface
                    pass
        return True
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# Excel
# --------------------------------------------------------------------------- #
def _clean_cell(value: Any) -> Any:
    """NaN/NaT -> None, numpy scalars -> Python, strings stripped (blank -> None)."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if pd.api.types.is_scalar(value) and pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item") and type(value).__module__ == "numpy":
        value = value.item()
    if isinstance(value, str):
        # Excel stores carriage returns as the literal "_x000D_"
        value = value.replace("_x000D_", "").replace("\r", "").strip()
        return value or None
    return value


def _dates_if_midnight(values: list[Any]) -> list[Any]:
    """Turn a column's datetimes into dates when every one of them is at midnight (a date column)."""
    stamps = [v for v in values if isinstance(v, dt.datetime)]
    if not stamps or any(v.time() != dt.time(0) or v.tzinfo is not None for v in stamps):
        return values
    return [v.date() if isinstance(v, dt.datetime) else v for v in values]


def _clean_frame(frame: pd.DataFrame) -> pd.DataFrame:
    columns = [str(column).strip() for column in frame.columns]
    data: dict[str, list[Any]] = {}
    for column, original in zip(columns, frame.columns):
        values = _dates_if_midnight([_clean_cell(v) for v in frame[original].tolist()])
        if column.startswith("Unnamed:") and all(v is None for v in values):
            continue  # stray empty column to the right of the data
        data[column] = values
    keep = [any(v is not None for v in row) for row in zip(*data.values())]
    data = {column: [v for v, kept in zip(values, keep) if kept] for column, values in data.items()}
    return pd.DataFrame(data, columns=list(data), dtype=object)


def read_excel_sheets(path: str) -> dict[str, pd.DataFrame]:
    """Read every sheet of an Excel workbook into cleaned DataFrames.

    Uses ``pd.read_excel(path, sheet_name=None, dtype=object)``, then for every cell:
    NaN/NaT become None, strings are stripped (blank strings become None, Excel's
    ``_x000D_`` artefacts are removed), and in date columns (every value at midnight)
    datetimes become ``datetime.date``. Fully blank rows are dropped. Columns keep
    ``object`` dtype, so values stay plain Python objects that pyodbc can bind.

    Returns:
        ``{sheet_name: DataFrame}`` for all sheets, in workbook order.

    Raises:
        ValueError: ``path`` is None or blank.
        FileNotFoundError: the workbook does not exist.
    """
    if path is None or not str(path).strip():
        raise ValueError("No workbook path given")
    workbook = resolve_path(path)
    if not workbook.is_file():
        raise FileNotFoundError(f"Source workbook not found: {path}")
    sheets = pd.read_excel(workbook, sheet_name=None, dtype=object, engine="openpyxl")
    return {str(name).strip(): _clean_frame(frame) for name, frame in sheets.items()}
