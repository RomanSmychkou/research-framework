"""Upload historical spot order-book JSONL ZIP files into ClickHouse.

Hot path: ZIP → ``orjson`` → columnar Arrow → ``insert_arrow``.
For nested ``Array(Tuple(Float64, Float64))``, Arrow over HTTP outperforms
``clickhouse_driver`` Native encoding of Python nested lists.

Concurrency:
  - many files → process pool over files
  - one large file + workers>1 → decompress once, process newline-aligned
    byte ranges in parallel
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import date
from pathlib import Path
from typing import Any
from zipfile import ZipFile

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

import clickhouse_connect  # noqa: E402  # pyright: ignore[reportMissingImports]
import orjson  # noqa: E402  # pyright: ignore[reportMissingImports]
import pyarrow as pa  # noqa: E402
from tqdm import tqdm  # noqa: E402

from CH_ingest.parse_utils import (  # noqa: E402
    RAW_ORDERBOOK_DIR,
    get_orderbook_filenames,
    parse_orderbook_filename,
)
from quant_system import quant_env  # noqa: E402
from quant_system.time_formatting import as_utc_date  # noqa: E402

_SYMBOL_RE = re.compile(r"^[A-Z0-9]+$")
_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_INSERT_MIN_ROWS = 1_000
_DEFAULT_BATCH_ROWS = 40_000

_LEVELS_TYPE = pa.list_(
    pa.struct(
        [
            pa.field("price", pa.float64()),
            pa.field("volume", pa.float64()),
        ]
    )
)


def _validate_table_name(table: str) -> str:
    if not _TABLE_NAME_RE.fullmatch(table):
        raise ValueError(f"Invalid ClickHouse table name: {table!r}")
    return table


def _make_client() -> Any:
    timeout = quant_env.RECEIVE_TIMEOUT_SEC or 3_600
    return clickhouse_connect.get_client(
        host=quant_env.CLICKHOUSE_HOST,
        port=quant_env.CLICKHOUSE_HTTP_PORT,
        username=quant_env.CLICKHOUSE_USER,
        password=quant_env.CLICKHOUSE_PASSWORD,
        database=quant_env.CLICKHOUSE_DATABASE,
        send_receive_timeout=timeout,
    )


def _levels(raw: object, name: str) -> list[tuple[float, float]]:
    if not isinstance(raw, list):
        raise ValueError(f"Order-book field {name!r} must be a list")
    return [(float(level[0]), float(level[1])) for level in raw]


class OrderBookBatch:
    __slots__ = (
        "topic",
        "update_type",
        "exchange_ts",
        "update_id",
        "sequence_number",
        "asks",
        "bids",
    )

    def __init__(self) -> None:
        self.topic: list[str] = []
        self.update_type: list[str] = []
        self.exchange_ts: list[int] = []
        self.update_id: list[int] = []
        self.sequence_number: list[int] = []
        self.asks: list[list[tuple[float, float]]] = []
        self.bids: list[list[tuple[float, float]]] = []

    def append(self, record: dict[str, Any]) -> None:
        data = record.get("data")
        if not isinstance(data, dict):
            raise ValueError("Order-book record has no valid data object")
        ts_ms = record.get("ts")
        if isinstance(ts_ms, bool) or not isinstance(ts_ms, int):
            raise ValueError(f"Order-book record has invalid ts: {ts_ms!r}")
        record_type = record.get("type")
        if record_type not in ("snapshot", "delta"):
            raise ValueError(f"Unknown order-book record type: {record_type!r}")

        self.topic.append(str(record.get("topic", "")))
        self.update_type.append(record_type)
        self.exchange_ts.append(ts_ms)
        self.update_id.append(int(data["u"]))
        self.sequence_number.append(int(data["seq"]))
        self.asks.append(_levels(data.get("a"), "a"))
        self.bids.append(_levels(data.get("b"), "b"))

    def to_arrow(self) -> pa.Table:
        return pa.table(
            {
                "topic": pa.array(self.topic, type=pa.string()),
                "update_type": pa.array(self.update_type, type=pa.string()),
                "exchange_ts": pa.array(self.exchange_ts, type=pa.timestamp("ms")),
                "update_id": pa.array(self.update_id, type=pa.int64()),
                "sequence_number": pa.array(self.sequence_number, type=pa.int64()),
                "asks": pa.array(self.asks, type=_LEVELS_TYPE),
                "bids": pa.array(self.bids, type=_LEVELS_TYPE),
            }
        )

    def clear(self) -> None:
        self.topic.clear()
        self.update_type.clear()
        self.exchange_ts.clear()
        self.update_id.clear()
        self.sequence_number.clear()
        self.asks.clear()
        self.bids.clear()

    def __len__(self) -> int:
        return len(self.topic)


def _open_zip_member(path: Path):
    archive = ZipFile(path)
    members = [m for m in archive.infolist() if not m.is_dir()]
    if len(members) != 1:
        archive.close()
        raise ValueError(
            f"Expected exactly one file in {path.name!r}, found {len(members)}"
        )
    return archive, archive.open(members[0], mode="r")


def _iter_zip_jsonl_records(path: Path) -> Any:
    archive, stream = _open_zip_member(path)
    try:
        for line in stream:
            if not line or line.isspace():
                continue
            record = orjson.loads(line)
            if not isinstance(record, dict):
                raise ValueError("Expected each JSONL line to contain a JSON object")
            yield record
    finally:
        stream.close()
        archive.close()


def _flush_batch(client: Any, table: str, batch: OrderBookBatch) -> None:
    if batch:
        client.insert_arrow(table, batch.to_arrow())
        batch.clear()


def _ingest_record_iter(
    records: Any,
    *,
    table: str,
    batch_rows: int,
) -> int:
    client = _make_client()
    batch = OrderBookBatch()
    total = 0
    try:
        for record in records:
            batch.append(record)
            total += 1
            if len(batch) >= batch_rows:
                _flush_batch(client, table, batch)
        _flush_batch(client, table, batch)
    finally:
        client.close()
    return total


def upload_file(
    path: Path,
    *,
    table: str = "spot_orderbook",
    batch_rows: int = _DEFAULT_BATCH_ROWS,
) -> int:
    """Parse one ZIP JSONL member and insert Arrow blocks into ClickHouse."""
    table = _validate_table_name(table)
    return _ingest_record_iter(
        _iter_zip_jsonl_records(path),
        table=table,
        batch_rows=batch_rows,
    )


def _newline_ranges(path: Path, n_chunks: int) -> list[tuple[int, int]]:
    """Split a JSONL file into roughly equal newline-aligned byte ranges."""
    size = path.stat().st_size
    if size <= 0:
        return []
    n_chunks = max(1, min(n_chunks, size))
    if n_chunks == 1:
        return [(0, size)]

    ranges: list[tuple[int, int]] = []
    with path.open("rb") as fh:
        start = 0
        for i in range(n_chunks):
            if i == n_chunks - 1:
                ranges.append((start, size))
                break
            ideal = (size * (i + 1)) // n_chunks
            fh.seek(ideal)
            fh.readline()  # advance to next full line boundary
            end = fh.tell()
            if end <= start:
                end = size
            ranges.append((start, end))
            start = end
            if start >= size:
                break
    return [(s, e) for s, e in ranges if e > s]


def _iter_jsonl_range(path: Path, start: int, end: int) -> Any:
    with path.open("rb") as fh:
        fh.seek(start)
        while fh.tell() < end:
            line = fh.readline()
            if not line:
                break
            if line.isspace():
                continue
            record = orjson.loads(line)
            if not isinstance(record, dict):
                raise ValueError("Expected each JSONL line to contain a JSON object")
            yield record


def _upload_byte_range(args: tuple[str, int, int, str, int]) -> int:
    path_str, start, end, table, batch_rows = args
    return _ingest_record_iter(
        _iter_jsonl_range(Path(path_str), start, end),
        table=table,
        batch_rows=batch_rows,
    )


def _extract_zip_member_to(path: Path, dest: Path) -> None:
    archive, stream = _open_zip_member(path)
    try:
        with dest.open("wb") as out:
            while True:
                chunk = stream.read(8 << 20)
                if not chunk:
                    break
                out.write(chunk)
    finally:
        stream.close()
        archive.close()


def upload_file_parallel(
    path: Path,
    *,
    table: str = "spot_orderbook",
    batch_rows: int = _DEFAULT_BATCH_ROWS,
    workers: int = 2,
) -> int:
    """Decompress one ZIP, then Native/Arrow-ingest newline ranges in parallel."""
    table = _validate_table_name(table)
    workers = max(1, workers)
    if workers == 1:
        return upload_file(path, table=table, batch_rows=batch_rows)

    with tempfile.TemporaryDirectory(prefix="ob_upload_") as tmp:
        jsonl_path = Path(tmp) / "orderbook.jsonl"
        _extract_zip_member_to(path, jsonl_path)
        ranges = _newline_ranges(jsonl_path, workers)
        if not ranges:
            return 0
        if len(ranges) == 1:
            return _upload_byte_range(
                (str(jsonl_path), ranges[0][0], ranges[0][1], table, batch_rows)
            )

        jobs = [
            (str(jsonl_path), start, end, table, batch_rows) for start, end in ranges
        ]
        total = 0
        with ProcessPoolExecutor(max_workers=len(jobs)) as pool:
            for count in pool.map(_upload_byte_range, jobs):
                total += count
        return total


_TS_FIELD_RE = re.compile(rb'"ts":(\d+)')


def scan_ts_bounds_ms(path: Path) -> tuple[int, int] | None:
    """Min/max top-level ``ts`` (ms) in one order-book ZIP, without full JSON parsing.

    Day files can spill past midnight, so the actual bounds, not the calendar day,
    define the rows a re-upload replaces.
    """
    lo: int | None = None
    hi: int | None = None
    archive, stream = _open_zip_member(path)
    try:
        for line in stream:
            matched = _TS_FIELD_RE.search(line)
            if matched is None:
                continue
            ts = int(matched.group(1))
            lo = ts if lo is None or ts < lo else lo
            hi = ts if hi is None or ts > hi else hi
    finally:
        stream.close()
        archive.close()
    if lo is None or hi is None:
        return None
    return lo, hi


def build_replace_range_sql(table: str, symbol: str, ranges: list[tuple[int, int]]) -> str:
    """One ALTER DELETE for a symbol's order-book rows in inclusive ms ranges.

    A single mutation rewrites each affected part once; one mutation per file
    would rewrite the whole monthly partition once per file.

    Order-book rows carry the symbol only inside ``topic`` (e.g. ``orderbook.200.BTCUSDT``).
    Values are validated and inlined: mutations store their command text, so the
    statement must not depend on per-request query parameters.
    """
    table = _validate_table_name(table)
    symbol = symbol.upper()
    if not _SYMBOL_RE.fullmatch(symbol):
        raise ValueError(f"Invalid symbol: {symbol!r}")
    if not ranges or any(int(lo) > int(hi) for lo, hi in ranges):
        raise ValueError("ranges must be non-empty with min_ms <= max_ms")
    conditions = " OR ".join(
        f"(exchange_ts >= fromUnixTimestamp64Milli(toInt64({int(lo)}), 'UTC') "
        f"AND exchange_ts <= fromUnixTimestamp64Milli(toInt64({int(hi)}), 'UTC'))"
        for lo, hi in ranges
    )
    return f"ALTER TABLE {table} DELETE WHERE endsWith(topic, '.{symbol}') AND ({conditions})"


def delete_existing_ranges(
    client: Any,
    table: str,
    files: list[tuple[str, Path]],
    scan: Any = scan_ts_bounds_ms,
) -> None:
    """Drop rows a re-upload would duplicate: one mutation per symbol, awaited."""
    ranges: dict[str, list[tuple[int, int]]] = {}
    for symbol, path in files:
        bounds = scan(path)
        if bounds is not None:
            ranges.setdefault(symbol, []).append(bounds)
    for symbol, symbol_ranges in ranges.items():
        client.command(
            build_replace_range_sql(table, symbol, symbol_ranges),
            settings={"mutations_sync": 2},
        )


def _upload_one(args: tuple[str, str, str, int]) -> tuple[str, int]:
    name, path_str, table, batch_rows = args
    return name, upload_file(Path(path_str), table=table, batch_rows=batch_rows)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Upload spot order-book ZIP history into ClickHouse "
            "(orjson + Arrow columnar insert)."
        )
    )
    parser.add_argument(
        "folder", type=Path, nargs="?", default=RAW_ORDERBOOK_DIR
    )
    parser.add_argument("--max-files", type=int, default=None)
    parser.add_argument(
        "--start",
        type=str,
        default=None,
        help=(
            "Inclusive UTC lower bound (ISO-8601). Skip order-book files whose "
            "filename calendar day is earlier than this bound."
        ),
    )
    parser.add_argument(
        "--end",
        type=str,
        default=None,
        help=(
            "Exclusive UTC upper bound (ISO-8601). Skip order-book files whose "
            "filename calendar day is on or after this bound."
        ),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=max(1, min(4, os.cpu_count() or 1)),
        help=(
            "Parallelism: across files when many are selected; within a single "
            "file (byte-range chunks) when only one file is selected."
        ),
    )
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=_DEFAULT_BATCH_ROWS,
        help=f"Rows per Arrow INSERT batch (default: {_DEFAULT_BATCH_ROWS:,}).",
    )
    parser.add_argument(
        "--table",
        type=str,
        default="spot_orderbook",
        help="Destination table (default: spot_orderbook).",
    )
    parser.add_argument("--symbols", nargs="+", default=None)
    parser.add_argument(
        "--replace-range",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "ALTER DELETE existing rows in each selected file's time range before insert, "
            "so re-uploading the same files does not duplicate rows."
        ),
    )
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    if args.batch_rows < _INSERT_MIN_ROWS:
        parser.error(f"--batch-rows must be >= {_INSERT_MIN_ROWS}")
    try:
        table = _validate_table_name(args.table)
    except ValueError as exc:
        parser.error(str(exc))

    folder = args.folder.expanduser().resolve()
    names = get_orderbook_filenames(folder)
    symbols = {s.upper() for s in args.symbols} if args.symbols else None
    start_day: date | None = None
    end_day: date | None = None
    if args.start:
        try:
            start_day = as_utc_date(args.start)
        except ValueError as exc:
            parser.error(f"invalid --start: {exc}")
    if args.end:
        try:
            end_day = as_utc_date(args.end)
        except ValueError as exc:
            parser.error(f"invalid --end: {exc}")
    if start_day is not None and end_day is not None and start_day >= end_day:
        parser.error("--start must be earlier than --end")
    selected: list[tuple[str, Path]] = []
    replace_files: list[tuple[str, Path]] = []
    for name in names:
        year, month, day, symbol, _ = parse_orderbook_filename(name)
        file_day = date(year, month, day)
        if symbols and symbol.upper() not in symbols:
            continue
        if start_day is not None and file_day < start_day:
            continue
        if end_day is not None and file_day >= end_day:
            continue
        if args.max_files is not None and len(selected) >= args.max_files:
            break
        selected.append((name, folder / name))
        replace_files.append((symbol.upper(), folder / name))
    if not selected:
        raise SystemExit(
            "No order-book files matched --symbols/--start/--end/--max-files "
            f"under {folder}."
        )

    if args.replace_range:
        client = _make_client()
        try:
            delete_existing_ranges(client, table, replace_files)
        finally:
            client.close()

    started = time.perf_counter()
    rows = 0

    # One large day file: parallelize inside the file. Many files: pool over files.
    if len(selected) == 1 and args.workers > 1:
        name, path = selected[0]
        with tqdm(total=1, unit="file", desc="Uploading order books") as bar:
            count = upload_file_parallel(
                path,
                table=table,
                batch_rows=args.batch_rows,
                workers=args.workers,
            )
            rows = count
            bar.update(1)
        print(f"{name}: {count:,} rows")
        workers_used = args.workers
    else:
        jobs = [(name, str(path), table, args.batch_rows) for name, path in selected]
        workers_used = min(args.workers, max(len(jobs), 1))
        if workers_used == 1:
            for job in tqdm(jobs, total=len(jobs), unit="file", desc="Uploading order books"):
                name, count = _upload_one(job)
                rows += count
                print(f"{name}: {count:,} rows")
        else:
            with ProcessPoolExecutor(max_workers=workers_used) as pool:
                futures = {pool.submit(_upload_one, job): job[0] for job in jobs}
                for fut in tqdm(
                    as_completed(futures),
                    total=len(futures),
                    unit="file",
                    desc="Uploading order books",
                ):
                    name, count = fut.result()
                    rows += count
                    print(f"{name}: {count:,} rows")

    elapsed = max(time.perf_counter() - started, 1e-9)
    print(
        f"Uploaded {rows:,} rows from {len(selected)} files "
        f"({rows / elapsed:,.0f} rows/s, workers={workers_used})"
    )


if __name__ == "__main__":
    main()
