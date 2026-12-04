"""PostgreSQL I/O for chunks_instances, trimmed_chunks, and process_* tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Protocol, Sequence

from domain import ChunkInstance, ProcessExecution
from quant_system.time_formatting import exchange_ts_for_ch, iso_utc
from storages.postgresql.expressions import source_filter_clause
from storages.postgresql.io import merge_query_params, postgres_insert_rows

_ROWS_IN_RANGES_BATCH_SIZE = 128


class _HasTimeRange(Protocol):
    start: datetime
    end: datetime


@dataclass(frozen=True)
class TrimmedChunkHorizon:
    original_chunk_hash: str
    trimmed_chunk_hash: str
    trimmed_start: datetime
    trimmed_end: datetime


def require_tables(
    client: object,
    database: str,
    tables: list[str],
    *,
    entities_kv_table: str = "entities_kv",
) -> None:
    required = list(dict.fromkeys(tables))
    for name in ("chunks_instances", "process_configs", "process_executions"):
        if name not in required:
            required.append(name)
    if any(table.strip() == entities_kv_table for table in tables):
        if "filled_expressions" not in required:
            required.append("filled_expressions")
    params: dict[str, Any] = {"schema_name": database}
    placeholders: list[str] = []
    for idx, table in enumerate(required):
        key = f"table_{idx}"
        params[key] = table
        placeholders.append(f"%({key})s")
    sql = f"""
SELECT table_name
FROM information_schema.tables
WHERE table_schema = %(schema_name)s
  AND table_name IN ({", ".join(placeholders)})
"""
    rows = client.execute(sql, params)
    present = {str(row[0]) for row in rows if row and row[0] is not None}
    missing = [table for table in required if table not in present]
    if not missing:
        return
    source_missing = [table for table in tables if table in missing]
    if source_missing:
        raise SystemExit(
            f"Missing source table(s) in schema {database}: {', '.join(source_missing)}. "
            "Pass existing --tables-to-mark list."
        )
    if "filled_expressions" in missing:
        raise SystemExit(
            f"Missing table {database}.filled_expressions. "
            "Required when --tables-to-mark includes entities_kv."
        )
    for name in ("chunks_instances", "process_configs", "process_executions"):
        if name in missing:
            raise SystemExit(
                f"Missing table {database}.{name}. "
                "Apply containers/postgresql_db/.../01-schema.sql."
            )


def rows_in_many_ranges(
    client: Any,
    database: str,
    table: str,
    symbol: str,
    chunks: Sequence[_HasTimeRange],
    *,
    batch_size: int = _ROWS_IN_RANGES_BATCH_SIZE,
    filled_expression_hashes: tuple[str, ...] | None = None,
    progress: Any | None = None,
) -> list[int]:
    if not chunks:
        return []
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    out: list[int] = []
    filter_clause, filter_params = source_filter_clause(
        database,
        table,
        filled_expression_hashes=filled_expression_hashes,
    )
    for offset in range(0, len(chunks), batch_size):
        batch = chunks[offset : offset + batch_size]
        batch_min_start = min(chunk.start for chunk in batch)
        batch_max_end = max(chunk.end for chunk in batch)
        selects: list[str] = []
        params: dict[str, Any] = merge_query_params(
            {
                "symbol": symbol,
                "scan_start": exchange_ts_for_ch(batch_min_start),
                "scan_end": exchange_ts_for_ch(batch_max_end),
            },
            filter_params,
        )
        for idx, chunk in enumerate(batch):
            start_key = f"start_{idx}"
            end_key = f"end_{idx}"
            selects.append(
                f"count(*) FILTER (WHERE exchange_ts >= %({start_key})s AND exchange_ts <= %({end_key})s) AS c_{idx}"
            )
            params[start_key] = exchange_ts_for_ch(chunk.start)
            params[end_key] = exchange_ts_for_ch(chunk.end)
        sql = f"""
SELECT
    {", ".join(selects)}
FROM {database}.{table}
WHERE symbol = %(symbol)s
  AND exchange_ts >= %(scan_start)s
  AND exchange_ts <= %(scan_end)s
{filter_clause}
"""
        row = client.execute(sql, params)
        if not row:
            out.extend(0 for _ in batch)
            if progress is not None:
                progress.update(len(batch))
            continue
        out.extend(int(value) for value in row[0])
        if progress is not None:
            progress.update(len(batch))
    return out


def show_manuals_history(
    client: Any,
    database: str,
    symbol: str,
    limit_n: int,
) -> None:
    sql = f"""
SELECT
    symbol,
    chunk_description,
    chunk_start,
    chunk_end,
    created_at,
    chunk_hash
FROM {database}.chunks_instances
WHERE symbol = %(symbol)s
  AND chunk_type = 'manual'
ORDER BY created_at DESC
LIMIT %(limit_n)s
"""
    rows = client.execute(sql, {"symbol": symbol, "limit_n": int(limit_n)})
    print(f"\nManual chunks history (symbol={symbol}, limit={limit_n}):")
    if not rows:
        print("- no manual chunks found")
        return
    for row in rows:
        row_symbol, description, start_dt, end_dt, created_at, chunk_hash_value = row
        print(
            f"- symbol={row_symbol} created_at={iso_utc(created_at)} "
            f"start={iso_utc(start_dt)} end={iso_utc(end_dt)} "
            f"desc={description!r} hash={chunk_hash_value}"
        )


def insert_manual_chunks(
    client: Any,
    database: str,
    symbol: str,
    tables_to_mark: list[str],
    description: str,
    chunk_start: datetime,
    chunk_end: datetime,
    created_at: datetime,
    git_hash: str,
    *,
    chunk_hash_fn: Callable[..., str],
) -> int:
    rows: list[tuple[Any, ...]] = []
    for table in tables_to_mark:
        full_description = f"{description} | source_table={table}".strip()
        chunk_hash_value = chunk_hash_fn(
            symbol=symbol,
            chunk_description=full_description,
            source_table=table,
            chunk_start=chunk_start,
            chunk_end=chunk_end,
        )
        rows.append(
            (
                symbol,
                exchange_ts_for_ch(created_at),
                full_description,
                "manual",
                "train",
                exchange_ts_for_ch(chunk_start),
                exchange_ts_for_ch(chunk_end),
                chunk_hash_value,
                "0" * 64,
                git_hash,
            )
        )
    insert_chunks_instances(client, database, rows)
    return len(rows)


def insert_chunks_instances(
    client: Any,
    database: str,
    rows: list[tuple[Any, ...]],
) -> None:
    postgres_insert_rows(
        client,
        database=database,
        table="chunks_instances",
        columns=(
            "symbol",
            "created_at",
            "chunk_description",
            "chunk_type",
            "chunk_subtype",
            "chunk_start",
            "chunk_end",
            "chunk_hash",
            "result_hash",
            "git_hash",
        ),
        rows=rows,
    )


def insert_process_config(
    client: Any,
    database: str,
    row: tuple[Any, ...],
) -> None:
    postgres_insert_rows(
        client,
        database=database,
        table="process_configs",
        columns=(
            "created_at",
            "process_type",
            "config_hash",
            "config_serialized",
            "git_hash",
        ),
        rows=[row],
        # config_hash is the primary key: re-running an identical config reuses it.
        on_conflict_do_nothing=True,
    )


def insert_process_execution(
    client: Any,
    database: str,
    row: tuple[Any, ...],
) -> None:
    postgres_insert_rows(
        client,
        database=database,
        table="process_executions",
        columns=(
            "created_at",
            "symbol",
            "process_type",
            "process_hash",
            "config_hash",
            "result_hash",
            "git_hash",
        ),
        rows=[row],
    )


def load_latest_chunk_marking_execution(
    client: Any,
    *,
    database: str,
    symbol: str,
) -> ProcessExecution:
    sql = f"""
SELECT
    created_at,
    symbol,
    process_type,
    process_hash,
    config_hash,
    result_hash,
    git_hash
FROM {database}.process_executions
WHERE symbol = %(symbol)s
  AND process_type = 'chunk_marking'
ORDER BY created_at DESC
LIMIT 1
"""
    rows = client.execute(sql, {"symbol": symbol})
    if not rows or not rows[0]:
        raise SystemExit(
            f"No process_executions row with process_type='chunk_marking' "
            f"for symbol={symbol!r} in {database}. Run 02_chunks_marker.py first."
        )
    row = rows[0]
    return ProcessExecution(
        created_at=exchange_ts_for_ch(row[0]),
        symbol=str(row[1]),
        process_type=str(row[2]),
        process_hash=str(row[3]),
        config_hash=str(row[4]),
        result_hash=str(row[5]),
        git_hash=str(row[6]),
    )


def load_chunks_for_execution(
    client: Any,
    *,
    database: str,
    execution: ProcessExecution,
) -> list[ChunkInstance]:
    sql = f"""
SELECT DISTINCT
    chunk_hash,
    chunk_type,
    chunk_subtype,
    chunk_start,
    chunk_end,
    chunk_description
FROM {database}.chunks_instances
WHERE symbol = %(symbol)s
  AND result_hash = %(result_hash)s
ORDER BY chunk_start, chunk_subtype, chunk_hash
"""
    rows = client.execute(sql, {"symbol": execution.symbol, "result_hash": execution.result_hash})
    if not rows:
        raise SystemExit(
            f"No chunks_instances rows for symbol={execution.symbol!r} "
            f"and result_hash={execution.result_hash} in {database}."
        )
    return [
        ChunkInstance(
            chunk_hash=str(row[0]),
            chunk_type=str(row[1]),
            chunk_subtype=str(row[2]),
            chunk_start=exchange_ts_for_ch(row[3]),
            chunk_end=exchange_ts_for_ch(row[4]),
            chunk_description=str(row[5]),
        )
        for row in rows
    ]


def insert_trimmed_chunks(
    client: Any,
    *,
    database: str,
    rows: list[tuple[Any, ...]],
) -> None:
    if not rows:
        return
    postgres_insert_rows(
        client,
        database=database,
        table="trimmed_chunks",
        columns=(
            "symbol",
            "created_at",
            "original_start",
            "original_end",
            "trimmed_start",
            "trimmed_end",
            "purge_seconds",
            "embargo_seconds",
            "buffer_gap_seconds",
            "entities_with_self_metrics",
            "entities_with_pair_metrics",
            "original_chunk_hash",
            "trimmed_chunk_hash",
            "git_hash",
        ),
        rows=rows,
    )


def insert_trimmed_chunk_log(
    client: Any,
    *,
    database: str,
    symbol: str,
    trimmed_chunk_payload: dict[str, Any],
    global_chunk_marking_type: str = "manual",
    local_chunk_type: str = "train",
    global_chunk_hash: str = "0" * 64,
    local_chunk_hash: str = "0" * 64,
    git_hash: str = "unknown",
) -> bool:
    del global_chunk_marking_type, local_chunk_type, global_chunk_hash, local_chunk_hash
    row = (
        symbol,
        exchange_ts_for_ch(datetime.utcnow()),
        datetime.fromisoformat(str(trimmed_chunk_payload["trimmed_start"])),
        datetime.fromisoformat(str(trimmed_chunk_payload["trimmed_end"])),
        datetime.fromisoformat(str(trimmed_chunk_payload["original_start"])),
        datetime.fromisoformat(str(trimmed_chunk_payload["original_end"])),
        int(trimmed_chunk_payload["purge_seconds"]),
        int(trimmed_chunk_payload["embargo_seconds"]),
        int(trimmed_chunk_payload["buffer_gap_seconds"]),
        git_hash,
    )
    postgres_insert_rows(
        client,
        database=database,
        table="trimmed_chunks",
        columns=(
            "symbol",
            "created_at",
            "trimmed_start",
            "trimmed_end",
            "original_start",
            "original_end",
            "purge_seconds",
            "embargo_seconds",
            "buffer_gap_seconds",
            "git_hash",
        ),
        rows=[row],
    )
    return True


def load_trimmed_chunks_for_symbol(
    client: Any,
    *,
    database: str,
    symbol: str,
) -> list[TrimmedChunkHorizon]:
    sql = f"""
SELECT DISTINCT
    original_chunk_hash,
    trimmed_chunk_hash,
    trimmed_start,
    trimmed_end
FROM {database}.trimmed_chunks
WHERE symbol = %(symbol)s
ORDER BY trimmed_start, original_chunk_hash, trimmed_chunk_hash
"""
    rows = client.execute(sql, {"symbol": symbol})
    return [
        TrimmedChunkHorizon(
            original_chunk_hash=str(row[0]),
            trimmed_chunk_hash=str(row[1]),
            trimmed_start=exchange_ts_for_ch(row[2]),
            trimmed_end=exchange_ts_for_ch(row[3]),
        )
        for row in rows
    ]


def select_trimmed_horizons_for_chunks(
    marked_chunks: list[ChunkInstance],
    trimmed_chunks: list[TrimmedChunkHorizon],
) -> list[TrimmedChunkHorizon]:
    allowed_hashes = {chunk.chunk_hash for chunk in marked_chunks}
    return [
        row for row in trimmed_chunks if row.original_chunk_hash in allowed_hashes
    ]
