from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any, Callable

from clickhouse_driver import Client

from CH_ingest.config import INSERT_SQL, READ_PROGRESS_EVERY_ROWS
from CH_ingest.parse_utils import _parse_side, _parse_ts_ms
from CH_ingest.path_utils import _iter_data_lines, _scan_gz_timestamp_bounds
from quant_system.logging_utils import stage_log as _stage_log
from quant_system.time_formatting import iso_range_utc, ms_to_ch_datetime
from storages.clickhouse.io import (
    _delete_upload_range,
    clickhouse_insert_trades_columnar,
    upload_csv_buffer_flush_rows,
)

stage_log = partial(_stage_log, name="ch_ingest")


class TradeColumnBatch:
    """Column buffers for one flush (columnar INSERT)."""

    __slots__ = (
        "symbol",
        "_dt_cache",
        "exchange_ts",
        "price",
        "quantity",
        "side",
    )

    def __init__(
        self,
        symbol: str,
        *,
        dt_cache: dict[int, datetime] | None = None,
    ) -> None:
        self.symbol = symbol
        self._dt_cache = dt_cache if dt_cache is not None else {}
        self.exchange_ts: list[datetime] = []
        self.price: list[float] = []
        self.quantity: list[float] = []
        self.side: list[str] = []

    def _cached_ms_to_ch_datetime(self, ms: int) -> datetime:
        cached = self._dt_cache.get(ms)
        if cached is not None:
            return cached
        dt = ms_to_ch_datetime(ms)
        self._dt_cache[ms] = dt
        return dt

    def append_line(self, line: bytes, start_ms: int | None) -> int | None:
        """Append row; return ts_ms or None if skipped."""
        parts = line.split(b",")
        if len(parts) < 5:
            return None
        ts_ms = _parse_ts_ms(parts[1])
        if start_ms is not None and ts_ms < start_ms:
            return None
        ex_dt = self._cached_ms_to_ch_datetime(ts_ms)
        self.exchange_ts.append(ex_dt)
        self.price.append(float(parts[2]))
        self.quantity.append(float(parts[3]))
        self.side.append(_parse_side(parts[4].strip()))
        return ts_ms

    def __len__(self) -> int:
        return len(self.exchange_ts)

    def columns(self) -> list[list[Any]]:
        n = len(self.exchange_ts)
        sym = self.symbol
        return [
            self.exchange_ts,
            [sym] * n,
            self.price,
            self.quantity,
            self.side,
        ]


@dataclass(frozen=True)
class _PendingUpload:
    gz_path: Path
    symbol: str
    rel_name: str


@dataclass
class _UploadFileOutcome:
    rel_name: str
    row_count: int = 0
    min_ms: int | None = None
    max_ms: int | None = None
    elapsed_s: float = 0.0
    error: BaseException | None = None


def process_gz_file(
    client: Client,
    gz_path: Path,
    symbol: str,
    database: str,
    table: str,
    insert_batch_rows: int,
    start_ms: int | None = None,
    max_rows: int | None = None,
    *,
    on_progress: Callable[[str], None] | None = None,
    log_each_flush: bool = False,
    file_t0: float | None = None,
) -> tuple[int, int | None, int | None]:
    """Returns (row_count, min_ts_ms, max_ts_ms)."""
    min_ms: int | None = None
    max_ms: int | None = None
    total = 0
    flush_idx = 0
    insert_sql = INSERT_SQL.format(database=database, table=table)
    last_milestone = 0
    t0_file = file_t0 if file_t0 is not None else time.perf_counter()
    dt_cache: dict[int, datetime] = {}

    insert_chunk_rows = insert_batch_rows
    buffer_flush_at = upload_csv_buffer_flush_rows(insert_chunk_rows)

    batch = TradeColumnBatch(symbol, dt_cache=dt_cache)

    def _flush_batch() -> None:
        nonlocal batch, flush_idx
        if not batch:
            return
        flush_idx += 1
        if log_each_flush and on_progress is not None:
            on_progress(f"  → flush {flush_idx}: {len(batch):,} rows → CH")
        clickhouse_insert_trades_columnar(
            client,
            insert_sql,
            batch.columns(),
            batch_rows=insert_chunk_rows,
        )
        batch = TradeColumnBatch(symbol, dt_cache=dt_cache)

    for line in _iter_data_lines(gz_path):
        ts_ms = batch.append_line(line, start_ms)
        if ts_ms is None:
            continue
        if min_ms is None or ts_ms < min_ms:
            min_ms = ts_ms
        if max_ms is None or ts_ms > max_ms:
            max_ms = ts_ms
        total += 1
        if max_rows is not None and total >= max_rows:
            break
        if on_progress is not None and total - last_milestone >= READ_PROGRESS_EVERY_ROWS:
            elapsed = max(time.perf_counter() - t0_file, 1e-6)
            rate = total / elapsed
            on_progress(
                f"{gz_path.name}: {total:,} rows, {flush_idx} CH batches "
                f"({rate:,.0f} rows/s)"
            )
            last_milestone = total
        if len(batch) >= buffer_flush_at:
            _flush_batch()
    _flush_batch()

    return total, min_ms, max_ms


def _upload_one_file(
    client: Client,
    job: _PendingUpload,
    *,
    insert_batch_rows: int,
    start_ms: int | None,
    max_rows: int | None,
    session_t0: float,
    database: str,
    table: str,
    quiet: bool,
    verbose: bool,
    replace_range: bool,
) -> _UploadFileOutcome:
    """Upload a single gzip CSV using the provided ClickHouse client."""
    outcome = _UploadFileOutcome(rel_name=job.rel_name)
    file_t0 = time.perf_counter()
    try:
        if not quiet:
            stage_log(f"▸ {job.rel_name} ({job.symbol})", quiet=quiet, t0=session_t0)

        if replace_range:
            bounds_min_ms, bounds_max_ms = _scan_gz_timestamp_bounds(job.gz_path, start_ms)
            if bounds_min_ms is not None and bounds_max_ms is not None:
                _delete_upload_range(
                    client,
                    database=database,
                    table=table,
                    symbol=job.symbol,
                    min_ms=bounds_min_ms,
                    max_ms=bounds_max_ms,
                )
                if not quiet:
                    start_iso, end_iso = iso_range_utc(bounds_min_ms, bounds_max_ms)
                    stage_log(
                        f"  {job.rel_name}: deleted existing rows in "
                        f"[{start_iso}, {end_iso}] (--replace-range)",
                        quiet=quiet,
                        t0=session_t0,
                    )

        def _on_progress(msg: str) -> None:
            stage_log(f"{job.rel_name}: {msg}", quiet=quiet, t0=session_t0)

        n, min_ms, max_ms = process_gz_file(
            client,
            job.gz_path,
            job.symbol,
            database,
            table,
            insert_batch_rows,
            start_ms,
            max_rows=max_rows,
            on_progress=None if quiet else _on_progress,
            log_each_flush=verbose,
            file_t0=file_t0,
        )
        outcome.row_count = int(n)
        outcome.min_ms = min_ms
        outcome.max_ms = max_ms
        outcome.elapsed_s = time.perf_counter() - file_t0
        if n == 0 and not quiet:
            stage_log(f"  {job.rel_name}: skip manifest (0 rows)", quiet=quiet, t0=session_t0)
        elif not quiet:
            start_iso, end_iso = iso_range_utc(min_ms, max_ms)
            rate_f = n / outcome.elapsed_s if outcome.elapsed_s > 0 else 0.0
            stage_log(
                f"  ✓ {job.rel_name}: {n:,} rows in {outcome.elapsed_s:.1f}s "
                f"({rate_f:,.0f} rows/s) {start_iso} … {end_iso}",
                quiet=quiet,
                t0=session_t0,
            )
    except BaseException as exc:
        outcome.error = exc
    return outcome
