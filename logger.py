"""Structured logger for the ORDER_DDS pipeline.

Named ``logger.py`` (not ``logging.py``) so it never shadows Python's built-in ``logging`` module.

Every record carries the run's ``execution_id``: the id is kept in a ``ContextVar`` and a
``logging.Filter`` on the handlers copies it onto each record. Records go to
``logs/logs_dimensional_data_pipeline.txt`` (rotating, 5 MB x 5 files) and to the console.

Usage::

    from logger import get_logger, set_execution_id

    set_execution_id(flow.execution_id)
    log = get_logger("tasks")          # child of the pipeline logger, shares its handlers
    log.info("loaded %d rows", n)
"""
from __future__ import annotations

import logging
import sys
from contextvars import ContextVar
from logging.handlers import RotatingFileHandler
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
LOG_DIR = PROJECT_ROOT / "logs"
LOG_FILE = LOG_DIR / "logs_dimensional_data_pipeline.txt"
LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(execution_id)s | %(name)s | %(message)s"
BASE_LOGGER_NAME = "dimensional_data_pipeline"
MAX_BYTES = 5 * 1024 * 1024
BACKUP_COUNT = 5

_execution_id: ContextVar[str] = ContextVar("execution_id", default="-")


class ExecutionIdFilter(logging.Filter):
    """Copy the current execution_id onto every record that reaches a pipeline handler."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.execution_id = _execution_id.get()
        return True


def set_execution_id(execution_id: str) -> None:
    """Stamp all following log records with ``execution_id`` (``None`` or ``""`` resets it to ``-``)."""
    _execution_id.set(str(execution_id) if execution_id else "-")


def get_execution_id() -> str:
    """Return the execution_id currently attached to log records (``-`` when none is set)."""
    return _execution_id.get()


def _configure_base_logger() -> logging.Logger:
    """Attach the file and console handlers to the pipeline logger, exactly once."""
    base = logging.getLogger(BASE_LOGGER_NAME)
    if any(getattr(handler, "_pipeline_handler", False) for handler in base.handlers):
        return base

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(LOG_FORMAT)
    execution_filter = ExecutionIdFilter()
    file_handler = RotatingFileHandler(LOG_FILE, maxBytes=MAX_BYTES, backupCount=BACKUP_COUNT, encoding="utf-8")
    console_handler = logging.StreamHandler(sys.stdout)
    for handler in (file_handler, console_handler):
        handler.setFormatter(formatter)
        handler.addFilter(execution_filter)
        handler._pipeline_handler = True  # type: ignore[attr-defined]  # marker against duplicates
        base.addHandler(handler)

    if base.level == logging.NOTSET:
        base.setLevel(logging.INFO)
    base.propagate = False  # do not print every line a second time through the root logger
    return base


def get_logger(name: str = BASE_LOGGER_NAME) -> logging.Logger:
    """Return the pipeline logger (default) or a named child of it.

    Handlers live only on the ``dimensional_data_pipeline`` logger. Any other name becomes
    a child (``get_logger("tasks")`` -> ``dimensional_data_pipeline.tasks``), so every
    module writes to the same file and console. Calling this repeatedly never adds
    duplicate handlers.
    """
    _configure_base_logger()
    if not name or name == BASE_LOGGER_NAME or name.startswith(BASE_LOGGER_NAME + "."):
        return logging.getLogger(name or BASE_LOGGER_NAME)
    return logging.getLogger(f"{BASE_LOGGER_NAME}.{name}")


def set_log_level(level: int | str) -> None:
    """Set the level of the pipeline logger (and so of all its children), e.g. ``"DEBUG"``."""
    resolved = logging.getLevelName(level.upper()) if isinstance(level, str) else level
    if not isinstance(resolved, int):
        raise ValueError(f"Unknown log level: {level!r}")
    _configure_base_logger().setLevel(resolved)
