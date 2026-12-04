"""Generic ClickHouse I/O: filters, counts, bounds, delete, insert, batching."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Callable, Iterator, Sequence

from clickhouse_driver import Client
from clickhouse_driver.errors import ServerException

from domain import RowCountTimeBatch
from quant_system import quant_env
from quant_system.time_formatting import (
    add_timedelta,
    dt_param,
    exchange_ts_for_ch,
    ms_to_ch_datetime,
)

INSERT_MIN_ROWS = 1_000
INSERT_MAX_RETRY_SPLITS = 8
_RETRIABLE_INSERT_CODES = frozenset({62, 159, 241, 252, 318})


def _source_rows_count_sql(database: str, table: str, start: Any, end: Any) -> str:
    sql = f"""
SELECT count()
FROM {database}.{table}
WHERE symbol = %(symbol)s
"""
    if start is not None:
        sql += "\n  AND exchange_ts >= %(start_ts)s"
    if end is not None:
        sql += "\n  AND exchange_ts < %(end_ts)s"
    return sql


def _table_exists(client: object, database: str, table: str) -> bool:
    sql = """
SELECT count()
FROM system.tables
WHERE database = %(database)s
  AND name = %(table)s
"""
    return int(client.execute(sql, {"database": database, "table": table})[0][0]) > 0


def symbol_time_where(
    symbol: str,
    start: datetime | None = None,
    end: datetime | None = None,
    *,
    ts_col: str = "exchange_ts",
    end_inclusive: bool = False,
) -> tuple[list[str], dict[str, Any]]:
    start = exchange_ts_for_ch(start)
    end = exchange_ts_for_ch(end)
    parts = ["symbol = %(symbol)s"]
    params: dict[str, Any] = {"symbol": symbol}
    if start is not None:
        parts.append(f"{ts_col} >= %(start)s")
        params["start"] = start
    if end is not None:
        op = "<=" if end_inclusive else "<"
        parts.append(f"{ts_col} {op} %(end)s")
        params["end"] = end
    return parts, params


def load_table_bounds(
    client: Client,
    database: str,
    table: str,
    symbol: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
    end_inclusive: bool = False,
) -> tuple[datetime | None, datetime | None]:
    where, params = symbol_time_where(
        symbol, start, end, ts_col=ts_col, end_inclusive=end_inclusive
    )
    sql = f"""
    SELECT minOrNull({ts_col}), maxOrNull({ts_col})
    FROM {database}.{table}
    WHERE {' AND '.join(where)}
    """
    row = client.execute(sql, params)
    if not row or row[0][0] is None:
        return None, None
    return exchange_ts_for_ch(row[0][0]), exchange_ts_for_ch(row[0][1])


def _subsecond_safe_params(params: dict[str, Any]) -> dict[str, Any]:
    """clickhouse-driver renders datetime params without fractional seconds.

    A truncated bound silently shrinks a DELETE range on DateTime64 columns, so
    datetimes are sent as explicit microsecond strings instead.
    """
    return {k: dt_param(v) if isinstance(v, datetime) else v for k, v in params.items()}


def delete_table_range(
    client: Client,
    database: str,
    table: str,
    symbol: str,
    start: datetime | None,
    end: datetime | None,
    *,
    end_inclusive: bool = False,
) -> None:
    where, params = symbol_time_where(symbol, start, end, end_inclusive=end_inclusive)
    sql = f"ALTER TABLE {database}.{table} DELETE WHERE {' AND '.join(where)}"
    try:
        # Wait for the mutation so re-inserted rows are never read alongside stale ones.
        client.execute(sql, _subsecond_safe_params(params), settings={"mutations_sync": 2})
    except ServerException as exc:
        if exc.code == 497:
            raise SystemExit(
                f"ClickHouse refused ALTER DELETE on {database}.{table} "
                "(need ALTER DELETE grant).\n"
                "Run as admin, e.g.:\n"
                f"  GRANT ALTER DELETE ON {database}.{table} TO <your_clickhouse_user>;\n"
                "Schema: containers/clickhouse_db/clickhouse/"
                "docker-entrypoint-initdb.d/01-schema.sql"
            ) from exc
        raise


def _delete_upload_range(
    client: Client,
    *,
    database: str,
    table: str,
    symbol: str,
    min_ms: int,
    max_ms: int,
) -> None:
    delete_table_range(
        client,
        database,
        table,
        symbol,
        ms_to_ch_datetime(min_ms),
        ms_to_ch_datetime(max_ms),
        end_inclusive=True,
    )


def count_rows(
    client: Client,
    database: str,
    table: str,
    symbol: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    end_inclusive: bool = False,
) -> int:
    where, params = symbol_time_where(symbol, start, end, end_inclusive=end_inclusive)
    sql = f"SELECT count() FROM {database}.{table} WHERE {' AND '.join(where)}"
    return int(client.execute(sql, params)[0][0])


def merge_query_params(*parts: dict[str, Any] | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for part in parts:
        if part:
            out.update(part)
    return out


def upload_csv_buffer_flush_rows(insert_chunk_rows: int) -> int:
    cap = quant_env.CLICKHOUSE_CSV_BUFFER_ROWS
    return max(INSERT_MIN_ROWS, min(cap, insert_chunk_rows))


def is_retriable_insert_error(exc: BaseException) -> bool:
    if not isinstance(exc, ServerException):
        return False
    code = getattr(exc, "code", None)
    if code in _RETRIABLE_INSERT_CODES:
        return True
    msg = str(exc).lower()
    needles = ("max query size", "too large", "memory limit", "timeout", "max insert block")
    return any(needle in msg for needle in needles)


def _insert_rows_with_retry(
    client: Client,
    sql: str,
    rows: list[tuple[Any, ...]],
    *,
    min_rows: int = INSERT_MIN_ROWS,
    depth: int = 0,
) -> None:
    if not rows:
        return
    try:
        client.execute(sql, rows)
    except ServerException as exc:
        if (
            depth >= INSERT_MAX_RETRY_SPLITS
            or len(rows) <= min_rows
            or not is_retriable_insert_error(exc)
        ):
            raise
        mid = max(min_rows, len(rows) // 2)
        if mid >= len(rows):
            raise
        _insert_rows_with_retry(client, sql, rows[:mid], min_rows=min_rows, depth=depth + 1)
        _insert_rows_with_retry(client, sql, rows[mid:], min_rows=min_rows, depth=depth + 1)


def _insert_columnar_with_retry(
    client: Client,
    sql: str,
    columns: Sequence[Sequence[Any]],
    *,
    min_rows: int = INSERT_MIN_ROWS,
    depth: int = 0,
) -> None:
    if not columns or not columns[0]:
        return
    n_rows = len(columns[0])
    try:
        client.execute(sql, columns, columnar=True)
    except ServerException as exc:
        if (
            depth >= INSERT_MAX_RETRY_SPLITS
            or n_rows <= min_rows
            or not is_retriable_insert_error(exc)
        ):
            raise
        mid = max(min_rows, n_rows // 2)
        if mid >= n_rows:
            raise
        _insert_columnar_with_retry(
            client,
            sql,
            [col[:mid] for col in columns],
            min_rows=min_rows,
            depth=depth + 1,
        )
        _insert_columnar_with_retry(
            client,
            sql,
            [col[mid:] for col in columns],
            min_rows=min_rows,
            depth=depth + 1,
        )


def clickhouse_insert_trades_columnar(
    client: Client,
    sql: str,
    columns: Sequence[Sequence[Any]],
    *,
    batch_rows: int,
    progress: Callable[[str], None] | None = None,
) -> None:
    if not columns or not columns[0]:
        return
    total = len(columns[0])
    chunk_rows = max(INSERT_MIN_ROWS, batch_rows)
    n_batches = (total + chunk_rows - 1) // chunk_rows
    done = 0
    for idx in range(n_batches):
        end = min(done + chunk_rows, total)
        chunk = [col[done:end] for col in columns]
        if progress is not None and n_batches > 1:
            progress(f"  INSERT batch {idx + 1}/{n_batches} (rows {done + 1}...{end} / {total})")
        _insert_columnar_with_retry(client, sql, chunk)
        done = end


def clickhouse_insert_rows(
    client: Client,
    sql: str,
    rows: list[tuple[Any, ...]],
    *,
    batch_rows: int | None = None,
    row_override: int | None = None,
    progress: Callable[[str], None] | None = None,
) -> None:
    if not rows:
        return
    chunk_rows = batch_rows if batch_rows is not None else quant_env.insert_batch_rows(row_override)
    total = len(rows)
    n_batches = (total + chunk_rows - 1) // chunk_rows
    done = 0
    for idx in range(n_batches):
        chunk = rows[done : done + chunk_rows]
        if progress is not None and n_batches > 1:
            end = done + len(chunk)
            progress(f"  INSERT batch {idx + 1}/{n_batches} (rows {done + 1}...{end} / {total})")
        _insert_rows_with_retry(client, sql, chunk)
        done += len(chunk)


def load_bounds_sql(
    client: Any,
    database: str,
    table: str,
    symbol: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
) -> tuple[datetime | None, datetime | None]:
    return load_table_bounds(
        client,
        database,
        table,
        symbol,
        start=start,
        end=end,
        ts_col=ts_col,
    )


def _row_batch_extra_where(extra_where: str | None) -> str:
    clause = (extra_where or "").strip()
    if not clause:
        return ""
    if not clause.upper().startswith("AND"):
        clause = f"AND {clause}"
    return f"\n      {clause}"


def _iter_row_count_time_batches(
    client: Any,
    *,
    database: str,
    table: str,
    symbol: str,
    max_rows_batch: int,
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
    extra_where: str | None = None,
    extra_params: dict[str, Any] | None = None,
) -> Iterator[RowCountTimeBatch]:
    if max_rows_batch <= 0:
        raise ValueError("max_rows_batch must be positive")

    start = exchange_ts_for_ch(start)
    end = exchange_ts_for_ch(end)
    extra_where_sql = _row_batch_extra_where(extra_where)
    bounds_sql = f"""
    SELECT min({ts_col}), max({ts_col})
    FROM {database}.{table}
    WHERE symbol = %(symbol)s{extra_where_sql}
    """
    bounds_params: dict[str, Any] = {"symbol": symbol}
    if extra_params:
        bounds_params.update(extra_params)
    if start is not None:
        bounds_sql += f"\n  AND {ts_col} >= %(start_ts)s"
        bounds_params["start_ts"] = dt_param(start)
    if end is not None:
        bounds_sql += f"\n  AND {ts_col} < %(end_ts)s"
        bounds_params["end_ts"] = dt_param(end)
    bounds_row = client.execute(bounds_sql, bounds_params)
    if not bounds_row or bounds_row[0][0] is None:
        return

    t_min = exchange_ts_for_ch(bounds_row[0][0])
    t_max = exchange_ts_for_ch(bounds_row[0][1])
    if t_min is None or t_max is None:
        return
    effective_start = max(t_min, start) if start is not None else t_min
    data_end_exclusive = add_timedelta(t_max, timedelta(seconds=1))
    effective_end = min(data_end_exclusive, end) if end is not None else data_end_exclusive
    if effective_start >= effective_end:
        return

    cur = effective_start
    idx = 0
    while cur < effective_end:
        batch_probe_sql = f"""
        WITH batch_rows AS (
            SELECT {ts_col}
            FROM {database}.{table}
            WHERE symbol = %(symbol)s
              AND {ts_col} >= %(start_ts)s
              AND {ts_col} < %(end_ts)s{extra_where_sql}
            ORDER BY {ts_col}
            LIMIT %(max_rows_batch)s
        )
        SELECT count(), max({ts_col})
        FROM batch_rows
        """
        probe_params: dict[str, Any] = {
            "symbol": symbol,
            "start_ts": dt_param(cur),
            "end_ts": dt_param(effective_end),
            "max_rows_batch": int(max_rows_batch),
        }
        if extra_params:
            probe_params.update(extra_params)
        probe_row = client.execute(batch_probe_sql, probe_params)
        if not probe_row or probe_row[0][0] is None:
            break
        row_count = int(probe_row[0][0] or 0)
        if row_count <= 0:
            break
        if row_count < max_rows_batch:
            yield RowCountTimeBatch(
                index=idx, start=cur, end=effective_end, row_count=row_count, is_last=False
            )
            break

        boundary_ts = exchange_ts_for_ch(probe_row[0][1])
        if boundary_ts is None:
            yield RowCountTimeBatch(
                index=idx, start=cur, end=effective_end, row_count=row_count, is_last=False
            )
            break

        next_sql = f"""
        SELECT min({ts_col})
        FROM {database}.{table}
        WHERE symbol = %(symbol)s
          AND {ts_col} > %(boundary_ts)s
          AND {ts_col} < %(upper_bound)s{extra_where_sql}
        """
        next_params: dict[str, Any] = {
            "symbol": symbol,
            "boundary_ts": dt_param(boundary_ts),
            "upper_bound": dt_param(effective_end),
        }
        if extra_params:
            next_params.update(extra_params)
        next_row = client.execute(next_sql, next_params)
        next_ts = exchange_ts_for_ch(next_row[0][0]) if next_row and next_row[0][0] is not None else None
        batch_end = next_ts if next_ts is not None else effective_end
        if batch_end <= cur:
            yield RowCountTimeBatch(
                index=idx, start=cur, end=effective_end, row_count=row_count, is_last=False
            )
            break

        yield RowCountTimeBatch(
            index=idx, start=cur, end=batch_end, row_count=row_count, is_last=False
        )
        idx += 1
        cur = batch_end


def plan_row_count_time_batches(
    client: Any,
    *,
    database: str,
    table: str,
    symbol: str,
    max_rows_batch: int,
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
    extra_where: str | None = None,
    extra_params: dict[str, Any] | None = None,
) -> list[RowCountTimeBatch]:
    if max_rows_batch <= 0:
        raise ValueError("max_rows_batch must be positive")
    out = list(
        _iter_row_count_time_batches(
            client,
            database=database,
            table=table,
            symbol=symbol,
            max_rows_batch=max_rows_batch,
            start=start,
            end=end,
            ts_col=ts_col,
            extra_where=extra_where,
            extra_params=extra_params,
        )
    )
    for idx, batch in enumerate(out):
        out[idx] = RowCountTimeBatch(
            index=idx,
            start=batch.start,
            end=batch.end,
            row_count=batch.row_count,
            is_last=idx == len(out) - 1,
        )
    return out


def iter_row_count_time_batches(
    client: Any,
    *,
    database: str,
    table: str,
    symbol: str,
    max_rows_batch: int,
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
    extra_where: str | None = None,
    extra_params: dict[str, Any] | None = None,
) -> Iterator[RowCountTimeBatch]:
    yield from _iter_row_count_time_batches(
        client,
        database=database,
        table=table,
        symbol=symbol,
        max_rows_batch=max_rows_batch,
        start=start,
        end=end,
        ts_col=ts_col,
        extra_where=extra_where,
        extra_params=extra_params,
    )


def run_row_count_time_batched(
    client: Any,
    *,
    database: str,
    table: str,
    symbol: str,
    max_rows_batch: int,
    handler: Callable[[RowCountTimeBatch], None],
    start: datetime | None = None,
    end: datetime | None = None,
    ts_col: str = "exchange_ts",
    extra_where: str | None = None,
    extra_params: dict[str, Any] | None = None,
    log: Callable[[str], None] | None = None,
) -> None:
    batches_iter = _iter_row_count_time_batches(
        client,
        database=database,
        table=table,
        symbol=symbol,
        max_rows_batch=max_rows_batch,
        start=start,
        end=end,
        ts_col=ts_col,
        extra_where=extra_where,
        extra_params=extra_params,
    )
    log_fn = log or (lambda _msg: None)
    prev: RowCountTimeBatch | None = None
    for raw_batch in batches_iter:
        if prev is not None:
            batch = RowCountTimeBatch(
                index=prev.index,
                start=prev.start,
                end=prev.end,
                row_count=prev.row_count,
                is_last=False,
            )
            log_fn(
                f"{batch.label} rows={batch.row_count} "
                f"emit=[{batch.start.isoformat()}, {batch.end.isoformat()})"
            )
            handler(batch)
        prev = raw_batch
    if prev is None:
        return
    last_batch = RowCountTimeBatch(
        index=prev.index,
        start=prev.start,
        end=prev.end,
        row_count=prev.row_count,
        is_last=True,
    )
    log_fn(
        f"{last_batch.label} rows={last_batch.row_count} "
        f"emit=[{last_batch.start.isoformat()}, {last_batch.end.isoformat()})"
    )
    handler(last_batch)


def feature_count_sql(database: str, start: Any, end: Any) -> str:
    sql = f"""
SELECT count()
FROM {database}.entities_kv
WHERE symbol = %(symbol)s
  AND filled_expression_hash = %(filled_expression_hash)s
"""
    if start is not None:
        sql += "\n  AND exchange_ts >= %(start)s"
    if end is not None:
        sql += "\n  AND exchange_ts < %(end)s"
    return sql


def delete_features_kv_range(
    client: Client,
    database: str,
    symbol: str,
    start: datetime | None,
    end: datetime | None,
    *,
    filled_expression_hashes: list[str] | tuple[str, ...] | None = None,
) -> None:
    where, params = symbol_time_where(symbol, start, end)
    if filled_expression_hashes:
        normalized_hashes = tuple(str(h) for h in filled_expression_hashes if str(h).strip())
        if not normalized_hashes:
            return
        where.append("filled_expression_hash IN %(filled_expression_hashes)s")
        params["filled_expression_hashes"] = normalized_hashes
    sql = f"ALTER TABLE {database}.entities_kv DELETE WHERE {' AND '.join(where)}"
    try:
        # Wait for the mutation so recomputed rows are never read alongside stale ones.
        client.execute(sql, _subsecond_safe_params(params), settings={"mutations_sync": 2})
    except ServerException as exc:
        if exc.code == 497:
            raise SystemExit(
                "ClickHouse refused ALTER DELETE on entities_kv (need ALTER DELETE grant).\n"
                "Run as admin, e.g.:\n"
                f"  GRANT ALTER DELETE ON {database}.entities_kv TO <your_clickhouse_user>;\n"
                "Schema: containers/clickhouse_db/clickhouse/"
                "docker-entrypoint-initdb.d/01-schema.sql"
            ) from exc
        raise


def build_feature_insert_sql(
    *,
    database: str,
    rendered_feature_sql: str,
) -> str:
    return f"""
INSERT INTO {database}.entities_kv (
    symbol,
    exchange_ts,
    filled_expression_hash,
    entity_value,
    git_hash
)
SELECT
    symbol,
    exchange_ts,
    %(filled_expression_hash)s AS filled_expression_hash,
    toFloat64(feature_value) AS entity_value,
    %(git_hash)s AS git_hash
FROM (
{rendered_feature_sql}
) AS feature_rows
WHERE isFinite(feature_value)
"""

