from __future__ import annotations

import argparse
from typing import Any

from chunks_marker.config import MarkerConfig
from quant_system import quant_env
from storages.clickhouse.client import build_clickhouse_client
from storages.postgresql.client import build_postgresql_client


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=(
            "Build unified TVT chunk markup over [start-date, end-date] (inclusive) "
            "and persist chunk instances/process executions to PostgreSQL."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--symbol", required=True, help="Instrument symbol, e.g. BTCUSDT.")
    p.add_argument("--start-date", required=True, type=str, help="Inclusive ISO-8601 UTC start.")
    p.add_argument("--end-date", required=True, type=str, help="Inclusive ISO-8601 UTC end.")
    p.add_argument(
        "--tables-to-mark",
        type=str,
        default="spot_trades",
        help=(
            "Comma-separated source tables to evaluate and mark. "
            "For entities_kv only entity_type='feature' rows are used."
        ),
    )
    p.add_argument(
        "--submit-ranges",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Skip interactive accept prompt when True.",
    )
    p.add_argument(
        "--submit-without-features",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Allow and auto-submit chunking when valid feature definitions or rows "
            "are absent in preflight. Target rows can still be marked."
        ),
    )
    p.add_argument(
        "--n-chunks-united",
        type=int,
        default=1000,
        help="Number of global chunks inside [start-date, end-date].",
    )
    p.add_argument(
        "--debug",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Print detailed rows distribution per local chunk when enabled.",
    )
    p.add_argument(
        "--manual-mode",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Mark one continuous chunk over [--start-date, --end-date] and write to "
            "chunks_instances with chunk_type='manual' and chunk_subtype='train'."
        ),
    )
    p.add_argument(
        "--manual-chunk-description",
        type=str,
        default="",
        help="Description saved into chunks_instances in --manual-mode.",
    )
    p.add_argument(
        "--show-manuals-history",
        type=int,
        default=0,
        metavar="N",
        help="Show last N manual chunk records (created_at DESC) for symbol.",
    )
    return p.parse_args()


def build_marker_config(
    args: argparse.Namespace,
    *,
    client: Any | None = None,
) -> MarkerConfig:
    from quant_system.time_formatting import exchange_ts_for_ch, parse_cli_datetime, parse_csv_list

    start = parse_cli_datetime(args.start_date)
    end = parse_cli_datetime(args.end_date)
    if start is None or end is None:
        raise SystemExit("--start-date and --end-date are required ISO-8601 values.")
    start = exchange_ts_for_ch(start)
    end = exchange_ts_for_ch(end)
    if start > end:
        raise SystemExit("--start-date must be <= --end-date.")

    tables_to_mark = parse_csv_list(args.tables_to_mark)
    if not tables_to_mark:
        raise SystemExit("At least one table is required in --tables-to-mark.")

    return MarkerConfig(
        client=client if client is not None else build_postgresql_client(),
        data_client=build_clickhouse_client(),
        database=quant_env.POSTGRES_SCHEMA,
        symbol=str(args.symbol),
        start=start,
        end=end,
        tables_to_mark=tuple(tables_to_mark),
        submit_ranges=bool(args.submit_ranges),
        submit_without_features=bool(args.submit_without_features),
        n_chunks_united=int(args.n_chunks_united),
        debug=bool(args.debug),
        manual_mode=bool(args.manual_mode),
        manual_chunk_description=str(args.manual_chunk_description),
        show_manuals_history=int(args.show_manuals_history),
    )
