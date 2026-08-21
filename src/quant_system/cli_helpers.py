import argparse

from quant_system import quant_env


def require_insert_batch_rows(row_override: int | None) -> None:
    if row_override is not None and row_override < quant_env.INSERT_MIN_ROWS:
        raise SystemExit(
            f"--insert-batch-rows must be >= {quant_env.INSERT_MIN_ROWS} "
            "for stable ClickHouse inserts."
        )

def add_connection_args(
    p: argparse.ArgumentParser,
    *,
    include_symbol: bool = True,
    include_replace_range: bool = False,
    include_insert_batch: bool = False,
    include_io_batch: bool = False,
    include_quiet: bool = True,
    start_flags: tuple[str, ...] = ("--start",),
    end_flags: tuple[str, ...] = ("--end",),
    start_help: str = "Inclusive UTC lower bound (ISO-8601).",
    end_help: str = "Exclusive UTC upper bound (ISO-8601).",
) -> None:
    if include_symbol:
        p.add_argument(
            "--symbol",
            default=quant_env.QUANT_SYMBOL,
            help="Instrument symbol (or set QUANT_SYMBOL in .env).",
        )
    for flag in start_flags:
        p.add_argument(
            flag,
            type=str,
            default=None,
            help=start_help,
        )
    for flag in end_flags:
        p.add_argument(
            flag,
            type=str,
            default=None,
            help=end_help,
        )
    if include_replace_range:
        p.add_argument(
            "--replace-range",
            action=argparse.BooleanOptionalAction,
            default=quant_env.STAGE01_REPLACE_RANGE,
            help=(
                "ALTER DELETE entities_kv for this symbol before insert; combine with "
                "time bounds to limit scope. Requires ALTER DELETE grant on entities_kv."
            ),
        )
    if include_insert_batch:
        p.add_argument(
            "--insert-batch-rows",
            "--batch-rows",
            dest="insert_batch_rows",
            type=int,
            default=None,
            help=(
                "Rows per INSERT batch (overrides CLICKHOUSE_INSERT_BATCH_ROWS). "
                f"Default: {quant_env.DEFAULT_INSERT_BATCH_ROWS:,}."
            ),
        )
    if include_io_batch:
        p.add_argument(
            "--batch-rows",
            dest="batch_rows",
            type=int,
            default=4_000_000,
            help="Maximum number of rows held before writing an output batch.",
        )
    if include_quiet:
        p.add_argument("--quiet", action="store_true", help="Minimal stdout.")
