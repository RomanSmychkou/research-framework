"""Measure ClickHouse read I/O for the data-transfer scope without Parquet."""

from __future__ import annotations

import argparse
import gc
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any

import psutil

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from active_declarations.shared.catalog import EXPRESSIONS_CATALOG
from domain import ComputeLayer, Role
from quant_system.cli_helpers import add_connection_args
from quant_system.unified_hasher import UnifiedHasher
from storages.clickhouse.client import build_clickhouse_client


def _as_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8").rstrip("\x00")
    return str(value)


def _as_utc(value: Any) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError(f"Expected datetime from ClickHouse, got {type(value)!r}")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _load_latest_session(
    client: Any,
    *,
    database: str,
    symbol: str,
) -> tuple[datetime, str]:
    sql = f"""
        SELECT created_at, result_hash
        FROM {database}.process_executions
        WHERE symbol = %(symbol)s
          AND process_type = 'chunk_marking'
        ORDER BY created_at DESC
        LIMIT 1
        """
    rows = client.execute(
        sql,
        {"symbol": symbol},
    )
    if not rows:
        raise SystemExit(f"No chunk_marking session found for symbol={symbol!r}.")
    return _as_utc(rows[0][0]), _as_text(rows[0][1])


def _load_chunks(
    client: Any,
    *,
    database: str,
    symbol: str,
    result_hash: str,
) -> list[dict[str, Any]]:
    sql = f"""
        SELECT chunk_hash, chunk_type, chunk_subtype, chunk_start, chunk_end
        FROM {database}.chunks_instances
        WHERE symbol = %(symbol)s
          AND result_hash = %(result_hash)s
        ORDER BY chunk_start, chunk_subtype, chunk_hash
        """
    rows = client.execute(
        sql,
        {"symbol": symbol, "result_hash": result_hash},
    )
    return [
        {
            "chunk_hash": _as_text(row[0]),
            "chunk_type": _as_text(row[1]),
            "chunk_subtype": _as_text(row[2]),
            "chunk_start": _as_utc(row[3]),
            "chunk_end": _as_utc(row[4]),
        }
        for row in rows
    ]


def _filled_expression_hashes() -> tuple[str, ...]:
    clickhouse_catalog = EXPRESSIONS_CATALOG[ComputeLayer.CLICKHOUSE]
    hashes = {
        UnifiedHasher.hash_filled_expression(entity)
        for role in (Role.FEATURE, Role.TARGET)
        for entity in clickhouse_catalog[role]
    }
    if not hashes:
        raise SystemExit("The active catalog contains no feature or target templates.")
    return tuple(sorted(hashes))


def _read_chunk(
    client: Any,
    *,
    database: str,
    symbol: str,
    entity_hashes: tuple[str, ...],
    chunk: dict[str, Any],
) -> tuple[list[tuple[Any, ...]], float, int, int]:
    process = psutil.Process()
    rss_before = process.memory_info().rss
    started = perf_counter()
    sql = f"""
        SELECT exchange_ts, filled_expression_hash, entity_value
        FROM {database}.entities_kv
        WHERE symbol = %(symbol)s
          AND filled_expression_hash IN %(filled_expression_hashes)s
          AND exchange_ts BETWEEN %(chunk_start)s AND %(chunk_end)s
        ORDER BY exchange_ts, filled_expression_hash
        """
    rows = client.execute(
        sql,
        {
            "symbol": symbol,
            "filled_expression_hashes": entity_hashes,
            "chunk_start": chunk["chunk_start"],
            "chunk_end": chunk["chunk_end"],
        },
    )
    elapsed = perf_counter() - started
    rss_after = process.memory_info().rss
    return rows, elapsed, rss_before, rss_after


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read data-transfer chunks into RAM and measure ClickHouse I/O.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    add_connection_args(
        parser,
        include_symbol=False,
        include_replace_range=False,
        include_insert_batch=False,
        include_io_batch=False,
        include_quiet=False,
        start_flags=(),
        end_flags=(),
    )
    parser.add_argument("--symbol", required=True, help="Instrument symbol to test.")
    parser.add_argument(
        "--chunk-hash",
        action="append",
        default=[],
        help="Test only this chunk hash; repeat for multiple chunks.",
    )
    parser.add_argument(
        "--max-chunks",
        type=int,
        default=None,
        help="Stop after this many chunks.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.max_chunks is not None and args.max_chunks <= 0:
        raise SystemExit("--max-chunks must be positive.")

    client = build_clickhouse_client(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        receive_timeout_sec=args.receive_timeout_sec,
    )
    symbol = str(args.symbol)
    database = str(args.database)
    latest_created_at, result_hash = _load_latest_session(
        client, database=database, symbol=symbol
    )
    chunks = _load_chunks(
        client, database=database, symbol=symbol, result_hash=result_hash
    )
    requested_hashes = set(args.chunk_hash)
    if requested_hashes:
        chunks = [chunk for chunk in chunks if chunk["chunk_hash"] in requested_hashes]
    if args.max_chunks is not None:
        chunks = chunks[: args.max_chunks]
    if not chunks:
        raise SystemExit("No chunks match the requested filters.")

    entity_hashes = _filled_expression_hashes()
    print(
        f"symbol={symbol} latest_created_at={latest_created_at.isoformat()} "
        f"result_hash={result_hash} chunks={len(chunks)} "
        f"entities={len(entity_hashes)}"
    )

    total_rows = 0
    total_seconds = 0.0
    for index, chunk in enumerate(chunks, start=1):
        rows, elapsed, rss_before, rss_after = _read_chunk(
            client,
            database=database,
            symbol=symbol,
            entity_hashes=entity_hashes,
            chunk=chunk,
        )
        total_rows += len(rows)
        total_seconds += elapsed
        rss_delta = (rss_after - rss_before) / (1024 * 1024)
        print(
            f"[{index}/{len(chunks)}] chunk={chunk['chunk_hash']} "
            f"type={chunk['chunk_type']}/{chunk['chunk_subtype']} "
            f"rows={len(rows):,} elapsed={elapsed:.3f}s "
            f"rss_delta={rss_delta:+.1f}MiB rss={rss_after / (1024 * 1024):.1f}MiB"
        )
        del rows
        gc.collect()

    print(
        f"completed rows={total_rows:,} select_time={total_seconds:.3f}s "
        f"rows_per_second={total_rows / total_seconds:,.0f}"
        if total_seconds
        else f"completed rows={total_rows:,} select_time=0s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
