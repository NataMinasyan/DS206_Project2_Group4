"""Command-line entry point of the ORDER_DDS dimensional data pipeline.

    python main.py --start_date=1996-07-01 --end_date=1998-05-31                 # local SQL Server (default)
    python main.py --start_date=1996-07-01 --end_date=1998-05-31 --mode docker   # SQL Server container
    python main.py --start_date=... --end_date=... --config other.cfg --source data/other.xlsx --log-level DEBUG

Exit codes: 0 success, 1 pipeline failed, 2 bad arguments or configuration.
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from collections.abc import Sequence

import utils
from logger import LOG_FILE, get_logger, set_execution_id, set_log_level

EXIT_SUCCESS = 0
EXIT_PIPELINE_FAILED = 1
EXIT_BAD_INPUT = 2
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


def _date_argument(value: str) -> dt.date:
    """argparse type: strict YYYY-MM-DD (argparse turns the error into exit code 2)."""
    try:
        return utils.parse_date(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def build_parser() -> argparse.ArgumentParser:
    """Create the argument parser for ``main.py``."""
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="Load raw_data_source.xlsx into ORDER_DDS: staging -> validation -> dimensions -> facts.",
    )
    parser.add_argument("--start_date", required=True, type=_date_argument, metavar="YYYY-MM-DD",
                        help="first OrderDate (inclusive) loaded into Fact_Orders / Fact_Error")
    parser.add_argument("--end_date", required=True, type=_date_argument, metavar="YYYY-MM-DD",
                        help="last OrderDate (inclusive) loaded into Fact_Orders / Fact_Error")
    parser.add_argument("--mode", choices=utils.MODES, default=None,
                        help="local = your own SQL Server (database created if missing); docker = the SQL Server "
                             "container. Default: env PIPELINE_MODE, else local")
    parser.add_argument("--config", default=None, metavar="PATH",
                        help=f"connection config file (default: {utils.DEFAULT_CONFIG_PATH})")
    parser.add_argument("--source", default=None, metavar="PATH",
                        help="source workbook (default: source_file in the [pipeline] config section)")
    parser.add_argument("--log-level", dest="log_level", default="INFO", choices=LOG_LEVELS,
                        type=str.upper, help="logging level (default: INFO)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the pipeline from command-line arguments and return the process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)  # bad or missing arguments: argparse prints usage and exits with 2
    if args.start_date > args.end_date:
        parser.error(f"--start_date ({args.start_date}) must not be after --end_date ({args.end_date})")

    utils.load_env_file()  # optional .env (e.g. MSSQL_SA_PASSWORD for --mode docker from the host)
    set_log_level(args.log_level)
    log = get_logger("main")

    config_path = args.config or utils.DEFAULT_CONFIG_PATH
    try:
        mode = utils.resolve_mode(args.mode)
        db_cfg = utils.parse_db_config(config_path, mode)
        source = args.source or utils.parse_pipeline_config(config_path)["source_file"]
        if not utils.resolve_path(source).is_file():
            raise ValueError(f"Source workbook not found: {source}")
    except ValueError as exc:
        log.error("Configuration error: %s", exc)
        return EXIT_BAD_INPUT

    log.info("Target: %s | source: %s | log file: %s", utils.describe_target(db_cfg), source, LOG_FILE)

    if mode == "local":
        # A plain SQL Server installation has no init container: create the database and its objects if missing.
        try:
            log.info("Local mode: checking that database %s and its tables exist", db_cfg["database"])
            if utils.ensure_database(db_cfg):
                log.info("Database %s created from infrastructure_initiation/", db_cfg["database"])
        except Exception as exc:  # any failure here means the run cannot start
            log.error("Could not prepare local database %s: %s", db_cfg["database"], exc)
            return EXIT_PIPELINE_FAILED

    try:
        from pipeline_dimensional_data.flow import DimensionalDataFlow
    except ImportError as exc:
        log.error("Cannot import pipeline_dimensional_data.flow: %s", exc)
        return EXIT_PIPELINE_FAILED

    try:
        flow = DimensionalDataFlow(config_path=config_path, mode=mode, source_file=args.source)
    except (ValueError, FileNotFoundError) as exc:
        log.error("Configuration error: %s", exc)
        return EXIT_BAD_INPUT

    set_execution_id(flow.execution_id)
    log.info("Starting run for OrderDate %s .. %s", args.start_date, args.end_date)
    try:
        result = flow.exec(args.start_date, args.end_date)
    except Exception:  # report any crash as a failed run
        log.exception("Pipeline crashed")
        return EXIT_PIPELINE_FAILED

    if result and result.get("success"):
        log.info("Pipeline finished successfully")
        return EXIT_SUCCESS
    log.error("Pipeline failed: %s", (result or {}).get("error", "no details returned"))
    return EXIT_PIPELINE_FAILED


if __name__ == "__main__":
    sys.exit(main())
