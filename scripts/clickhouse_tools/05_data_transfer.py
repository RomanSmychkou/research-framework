"""Stream the latest untrimmed chunks from ClickHouse to one Parquet file each.

The selected chunk-marking session is identified by the newest
``process_executions.created_at`` row.  All ``chunks_instances`` rows belonging
to that session share its ``result_hash``.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

import clickhouse_connect
import pyarrow.parquet as pq
from tqdm.auto import tqdm

from active_declarations.shared.catalog import EXPRESSIONS_CATALOG
from domain import ComputeLayer, Role
from quant_system import quant_env
from quant_system.cli_helpers import add_connection_args
from quant_system.unified_hasher import UnifiedHasher
from storages.postgresql.client import build_postgresql_client

CHUNK_TYPE_CHOICES = ("train", "validation", "test")
EXPORT_SOURCE_CHOICES = ("entities", "ob", "pt")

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


def _latest_chunk_marking_result(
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
        raise SystemExit(
            f"No chunk_marking execution found for symbol={symbol!r} "
            f"in {database}.process_executions."
        )
    return _as_utc(rows[0][0]), _as_text(rows[0][1])


def _load_chunks(
    client: Any,
    *,
    database: str,
    symbol: str,
    result_hash: str,
) -> list[dict[str, Any]]:
    sql = f"""
        SELECT
            chunk_hash,
            chunk_type,
            chunk_subtype,
            chunk_start,
            chunk_end,
            created_at,
            result_hash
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
            "chunk_created_at": _as_utc(row[5]),
            "result_hash": _as_text(row[6]),
        }
        for row in rows
    ]


def _filter_chunks_by_types(
    chunks: list[dict[str, Any]],
    chunk_types: tuple[str, ...],
) -> list[dict[str, Any]]:
    allowed_types = set(chunk_types)
    return [chunk for chunk in chunks if chunk["chunk_subtype"] in allowed_types]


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


def _write_chunk(
    client: Any,
    *,
    database: str,
    symbol: str,
    entity_hashes: tuple[str, ...],
    chunk: dict[str, Any],
    output_path: Path,
    batch_rows: int,
) -> int:
    """Stream ClickHouse's native Parquet output directly to disk."""
    sql = f"""
    SELECT exchange_ts, filled_expression_hash, entity_value
    FROM {database}.entities_kv
    WHERE symbol = {{symbol:String}}
      AND filled_expression_hash IN {{filled_expression_hashes:Array(String)}}
      AND exchange_ts BETWEEN {{chunk_start:DateTime64(6, 'UTC')}}
                          AND {{chunk_end:DateTime64(6, 'UTC')}}
    ORDER BY exchange_ts, filled_expression_hash
    FORMAT Parquet
    """
    params = {
        "symbol": symbol,
        "filled_expression_hashes": list(entity_hashes),
        "chunk_start": chunk["chunk_start"],
        "chunk_end": chunk["chunk_end"],
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with client.raw_stream(
        sql,
        parameters=params,
        settings={"max_block_size": batch_rows},
    ) as stream, output_path.open("wb") as target:
        for block in stream:
            target.write(block)
    return pq.read_metadata(output_path).num_rows


def _write_raw_chunk(
    client: Any,
    *,
    database: str,
    source: str,
    symbol: str,
    ob_topics: tuple[int, ...],
    chunk: dict[str, Any],
    output_path: Path,
    batch_rows: int,
) -> int:
    """Export a neighboring raw ClickHouse table into the canonical chunk path."""
    table = {"ob": "spot_orderbook", "pt": "spot_trades"}[source]
    symbol_predicate = (
        "symbol = {symbol:String}"
        if source == "pt"
        else "topic IN {topics:Array(String)}"
    )
    sql = f"""
    SELECT *
    FROM {database}.{table}
    WHERE {symbol_predicate}
      AND exchange_ts BETWEEN {{chunk_start:DateTime64(6, 'UTC')}}
                          AND {{chunk_end:DateTime64(6, 'UTC')}}
    ORDER BY exchange_ts
    FORMAT Parquet
    """
    params: dict[str, Any] = {
        "symbol": symbol,
        "topics": [f"orderbook.{levels}.{symbol}" for levels in ob_topics],
        "chunk_start": chunk["chunk_start"],
        "chunk_end": chunk["chunk_end"],
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with client.raw_stream(
        sql,
        parameters=params,
        settings={"max_block_size": batch_rows},
    ) as stream, output_path.open("wb") as target:
        for block in stream:
            target.write(block)
    return pq.read_metadata(output_path).num_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export latest untrimmed ClickHouse chunks to Arrow/Parquet.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    add_connection_args(
        parser,
        include_symbol=False,
        include_replace_range=False,
        include_insert_batch=False,
        include_io_batch=True,
        include_quiet=False,
        start_flags=(),
        end_flags=(),
    )
    parser.add_argument("--symbol", required=True, help="Instrument symbol to export.")
    parser.add_argument(
        "--chunk-types",
        nargs="+",
        choices=CHUNK_TYPE_CHOICES,
        default=["train"],
        metavar="TYPE",
        help=(
            "Chunk subtypes to export without truncation "
            f"({', '.join(CHUNK_TYPE_CHOICES)}; combinations allowed)."
        ),
    )
    parser.add_argument(
        "--sources",
        nargs="+",
        choices=EXPORT_SOURCE_CHOICES,
        default=["entities"],
        help="Neighboring ClickHouse tables to export into canonical chunk files.",
    )
    parser.add_argument(
        "--ob-topics",
        nargs="+",
        type=int,
        default=[200],
        metavar="LEVELS",
        help="OB depth levels to export, e.g. 200 500.",
    )
    parser.add_argument(
        "--output-dir",
        default="data_storage/parquet_files",
        help="Directory for exported Parquet files.",
    )
    return parser.parse_args()


def main() -> int:
    started = perf_counter()
    args = parse_args()
    ob_topics = tuple(dict.fromkeys(int(value) for value in args.ob_topics))
    if any(value <= 0 for value in ob_topics):
        raise SystemExit("--ob-topics values must be positive integers.")
    if args.batch_rows <= 0:
        raise SystemExit("--batch-rows must be a positive integer.")

    clickhouse_http_options: dict[str, Any] = {
        "host": quant_env.CLICKHOUSE_HOST,
        "port": quant_env.CLICKHOUSE_HTTP_PORT,
        "username": quant_env.CLICKHOUSE_USER,
        "password": quant_env.CLICKHOUSE_PASSWORD,
        "database": quant_env.CLICKHOUSE_DATABASE,
    }
    if quant_env.RECEIVE_TIMEOUT_SEC is not None:
        clickhouse_http_options["send_receive_timeout"] = quant_env.RECEIVE_TIMEOUT_SEC
    clickhouse_client = clickhouse_connect.get_client(
        **clickhouse_http_options,
    )
    postgres_client = build_postgresql_client()
    clickhouse_database = quant_env.CLICKHOUSE_DATABASE
    postgres_database = quant_env.POSTGRES_SCHEMA
    symbol = str(args.symbol)
    _, result_hash = _latest_chunk_marking_result(
        postgres_client, database=postgres_database, symbol=symbol
    )
    chunks = _load_chunks(
        postgres_client,
        database=postgres_database,
        symbol=symbol,
        result_hash=result_hash,
    )
    chunk_types = tuple(dict.fromkeys(str(value) for value in args.chunk_types))
    chunks = _filter_chunks_by_types(chunks, chunk_types)
    if not chunks:
        raise SystemExit(
            f"No untrimmed chunks of types {list(chunk_types)} found for "
            f"symbol={symbol!r} and result_hash={result_hash}."
        )

    entity_hashes: tuple[str, ...] | None = None
    output_root = (
        Path(args.output_dir).resolve()
        / f"result_hash={result_hash}"
    )
    total_rows = 0
    with tqdm(
        total=len(chunks),
        unit="file",
        bar_format="[ {bar:30} ]   {postfix}",
        colour="#F4A7C1",
        dynamic_ncols=True,
    ) as progress:
        for chunk in chunks:
            path = (
                output_root
                / f"chunk_subtype={chunk['chunk_subtype']}"
                / f"chunk_hash={chunk['chunk_hash']}"
                / "entities.parquet"
            )
            rows = 0
            for source in args.sources:
                if source == "entities":
                    if entity_hashes is None:
                        entity_hashes = _filled_expression_hashes()
                    rows += _write_chunk(
                        clickhouse_client,
                        database=clickhouse_database,
                        symbol=symbol,
                        entity_hashes=entity_hashes,
                        chunk=chunk,
                        output_path=path.with_name("entities.parquet"),
                        batch_rows=args.batch_rows,
                    )
                else:
                    rows += _write_raw_chunk(
                        clickhouse_client,
                        database=clickhouse_database,
                        source=source,
                        symbol=symbol,
                        ob_topics=ob_topics,
                        chunk=chunk,
                        output_path=path.with_name(f"{source}.parquet"),
                        batch_rows=args.batch_rows,
                    )
            total_rows += rows
            elapsed = perf_counter() - started
            rows_per_second = total_rows / elapsed if elapsed > 0 else 0.0
            progress.set_postfix_str(
                f"speed {rows_per_second:>10,.0f} rows/s   elapsed {elapsed:>7,.1f}s"
            )
            progress.update()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
