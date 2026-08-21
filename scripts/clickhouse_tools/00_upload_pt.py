"""
Upload historical trades from *.csv.gz files into ClickHouse (`crypto_db.spot_trades`).

CSV rows: id, timestamp (ms UTC), price, volume, side[, extra columns ignored].
Filenames: {SYMBOL}-{YYYY-MM}.csv.gz or {SYMBOL}_{YYYY-MM-DD}.csv.gz.

Hot path: binary gzip + columnar INSERT.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from scripts.recovery_tools.project_snapshot import do_project_snapshot  # noqa: E402
from scripts.recovery_tools.run_context_logger import finish_run, start_run  # noqa: E402

do_project_snapshot()

from CH_ingest.config import (  # noqa: E402
    DEFAULT_CONFIG_NAME,
    UploaderConfig,
    default_clickhouse_client,
)
from CH_ingest.runner import run_upload  # noqa: E402
from quant_system import quant_env  # noqa: E402, F401 — load .env before defaults
from quant_system.time_formatting import parse_start_ms  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Load historical *.csv.gz trades into ClickHouse crypto_db.spot_trades.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        "folder",
        type=Path,
        nargs="?",
        default=None,
        help=(
            "Directory with SYMBOL-YYYY-MM.csv.gz (default: HISTORICAL_UPLOAD_DIR from .env, "
            "relative to QUANT_PROJECT_ROOT)."
        ),
    )
    p.add_argument(
        "--config-name",
        default=DEFAULT_CONFIG_NAME,
        help=("Upload manifest filename inside the data folder " "(env UPLOAD_CONFIG_NAME)."),
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="Insert every file; ignore prior manifest entries.",
    )
    p.add_argument(
        "--insert-batch-rows",
        "--batch-rows",
        "--batch-size",
        dest="insert_batch_rows",
        type=int,
        default=None,
        help=(
            "Rows per INSERT batch (overrides CLICKHOUSE_INSERT_BATCH_ROWS env). "
            f"Default: {quant_env.DEFAULT_INSERT_BATCH_ROWS:,}."
        ),
    )
    p.add_argument(
        "--start",
        type=str,
        default=None,
        help="Optional inclusive UTC lower bound (ISO-8601); skip CSV rows with earlier timestamps.",
    )
    p.add_argument(
        "--max-upload-rows",
        type=int,
        default=None,
        help=(
            "Optional global cap on inserted rows for this run. "
            "When set, stop after this many uploaded rows."
        ),
    )
    p.add_argument(
        "--symbols",
        nargs="+",
        default=None,
        metavar="SYMBOL",
        help=(
            "Only process *.csv.gz for these symbols. "
            "Omit the flag to process every file in the folder."
        ),
    )
    p.add_argument(
        "--replace-range",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "ALTER DELETE existing rows for symbol in the upload time range "
            "before insert. Requires ALTER DELETE grant on the destination table."
        ),
    )
    p.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Suppress per-file progress and skip messages (errors go to stderr).",
    )
    p.add_argument(
        "--verbose",
        action="store_true",
        help="Verbose per-file progress logs.",
    )
    return p.parse_args()


def build_uploader_config(args: argparse.Namespace) -> UploaderConfig:
    if args.insert_batch_rows is not None and args.insert_batch_rows < quant_env.INSERT_MIN_ROWS:
        raise SystemExit(
            f"--insert-batch-rows must be >= {quant_env.INSERT_MIN_ROWS} "
            "for stable ClickHouse inserts."
        )
    if args.max_upload_rows is not None and args.max_upload_rows < 0:
        raise SystemExit("--max-upload-rows must be >= 0.")

    folder = (
        args.folder.expanduser().resolve()
        if args.folder is not None
        else quant_env.historical_upload_dir()
    )
    if not folder.is_dir():
        raise SystemExit(f"Not a directory: {folder}")

    config_name = str(args.config_name)
    symbols: frozenset[str] | None = None
    if args.symbols:
        symbols = frozenset(s.strip() for s in args.symbols if s.strip())

    return UploaderConfig(
        folder=folder,
        config_name=config_name,
        config_path=folder / config_name,
        client=default_clickhouse_client(),
        force=bool(args.force),
        # TODO: make the upload destination table configurable.
        table="spot_trades",
        insert_batch_rows=quant_env.insert_batch_rows(args.insert_batch_rows),
        max_upload_rows=args.max_upload_rows,
        start_ms=parse_start_ms(args.start),
        symbols=symbols,
        replace_range=bool(args.replace_range),

        # Logging config
        quiet=bool(args.quiet),
        verbose=bool(args.verbose),
    )


def main() -> None:
    run_upload(build_uploader_config(parse_args()))


if __name__ == "__main__":
    uid = start_run("00_upload_pt.py", sys.argv[1:], stage="clickhouse-ingest-pt")
    try:
        main()
        finish_run(uid, state="success")
    except Exception as exc:  # noqa: BLE001
        finish_run(uid, state="error", extras={"error": str(exc)})
        raise
