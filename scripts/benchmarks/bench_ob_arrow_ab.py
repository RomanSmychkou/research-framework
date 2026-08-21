#!/usr/bin/env python3
"""A/B: order-book load into Polars via ClickHouse Arrow vs Parquet.

Paths
  A  ClickHouse SELECT → Arrow (query_arrow) → polars.from_arrow
  B  Parquet on disk → polars.read_parquet  (Arrow decode under the hood)

Path B materializes the same SELECT once (setup, reported separately), then
times only the Polars read — the research hot path after a local cache.

Usage (repo root):
  python scripts/bench_ob_arrow_ab.py
  python scripts/bench_ob_arrow_ab.py --limit 500000 --runs 3
  python scripts/bench_ob_arrow_ab.py --start 2025-08-27 --end 2025-08-28
"""

from __future__ import annotations

import argparse
import gc
import os
import re
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path  # noqa: E402

bootstrap_path.ensure_src_on_path(Path(__file__))

import clickhouse_connect  # noqa: E402
import polars as pl  # noqa: E402
import psutil  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from quant_system import quant_env  # noqa: E402

_DEFAULT_TABLE = "spot_orderbook"
_DEFAULT_LIMIT = 500_000
_DEFAULT_RUNS = 3
_DEFAULT_WARMUP = 1
_COLS = (
    "topic",
    "update_type",
    "exchange_ts",
    "update_id",
    "sequence_number",
    "asks",
    "bids",
)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class Sample:
    name: str
    seconds: float
    rows: int
    rss_delta_mb: float
    bytes_hint: int = 0

    @property
    def rows_per_s(self) -> float:
        return self.rows / max(self.seconds, 1e-12)

    @property
    def mb_per_s(self) -> float:
        if self.bytes_hint <= 0:
            return 0.0
        return (self.bytes_hint / (1024 * 1024)) / max(self.seconds, 1e-12)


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


def _build_sql(
    table: str,
    *,
    limit: int | None,
    start: str | None,
    end: str | None,
    topic: str | None,
) -> str:
    if not _IDENTIFIER_RE.fullmatch(table):
        raise ValueError(f"Invalid ClickHouse table identifier: {table!r}")
    where: list[str] = []
    if topic:
        where.append(f"topic = '{topic.replace(chr(39), chr(39)*2)}'")
    if start:
        where.append(f"exchange_ts >= toDateTime64('{start}', 6, 'UTC')")
    if end:
        where.append(f"exchange_ts < toDateTime64('{end}', 6, 'UTC')")
    where_sql = f" WHERE {' AND '.join(where)}" if where else ""
    limit_sql = f" LIMIT {int(limit)}" if limit is not None else ""
    cols = ", ".join(_COLS)
    # Stable order so A/B compare the same logical slice.
    return (
        f"SELECT {cols} FROM {table}{where_sql} "
        f"ORDER BY topic, exchange_ts{limit_sql}"
    )


def _rss_mb() -> float:
    return psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024)


def _touch_frame(df: pl.DataFrame) -> int:
    """Force nested materialization so lazy decode is not deferred past the timer."""
    n = df.height
    if n == 0:
        return 0
    # Materialize nested ask/bid lengths and scalar totals to exercise the
    # measured computation.
    _ = df.select(
        pl.col("asks").list.len().sum().alias("asks_levels"),
        pl.col("bids").list.len().sum().alias("bids_levels"),
        pl.col("update_id").sum().alias("uid_sum"),
    )
    return n


def _timed(fn: Callable[[], Any]) -> tuple[Any, float, float]:
    gc.collect()
    rss0 = _rss_mb()
    t0 = time.perf_counter()
    out = fn()
    elapsed = time.perf_counter() - t0
    rss1 = _rss_mb()
    return out, elapsed, max(0.0, rss1 - rss0)


def path_a_ch_arrow_polars(client: Any, sql: str) -> tuple[pl.DataFrame, Sample, Sample]:
    def fetch() -> pa.Table:
        return client.query_arrow(sql)

    arrow, t_fetch, rss_fetch = _timed(fetch)

    def to_pl() -> pl.DataFrame:
        df = pl.from_arrow(arrow)
        _touch_frame(df)
        return df

    df, t_conv, rss_conv = _timed(to_pl)
    nbytes = int(arrow.nbytes)
    fetch_s = Sample("A.fetch_arrow", t_fetch, df.height, rss_fetch, nbytes)
    conv_s = Sample("A.from_arrow+touch", t_conv, df.height, rss_conv, nbytes)
    return df, fetch_s, conv_s


def path_b_parquet_polars(path: Path) -> tuple[pl.DataFrame, Sample]:
    def load() -> pl.DataFrame:
        df = pl.read_parquet(path)
        _touch_frame(df)
        return df

    df, elapsed, rss = _timed(load)
    size = path.stat().st_size
    return df, Sample("B.read_parquet+touch", elapsed, df.height, rss, size)


def materialize_parquet(arrow: pa.Table, path: Path) -> Sample:
    def write() -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(arrow, path, compression="zstd")

    _, elapsed, rss = _timed(write)
    return Sample(
        "B.setup_write_parquet",
        elapsed,
        arrow.num_rows,
        rss,
        path.stat().st_size,
    )


def _agg(samples: list[Sample]) -> dict[str, float]:
    secs = [s.seconds for s in samples]
    return {
        "mean_s": statistics.fmean(secs),
        "median_s": statistics.median(secs),
        "min_s": min(secs),
        "max_s": max(secs),
        "stdev_s": statistics.stdev(secs) if len(secs) > 1 else 0.0,
        "mean_rows_s": statistics.fmean([s.rows_per_s for s in samples]),
        "mean_rss_mb": statistics.fmean([s.rss_delta_mb for s in samples]),
        "mean_mb_s": statistics.fmean([s.mb_per_s for s in samples]),
    }


def _fmt_s(sec: float) -> str:
    if sec >= 60:
        return f"{sec / 60:.3f} min ({sec:.3f} s)"
    return f"{sec:.4f} s"


def _print_block(title: str, samples: list[Sample]) -> None:
    a = _agg(samples)
    print(f"  {title}")
    print(
        f"    mean={_fmt_s(a['mean_s'])}  median={_fmt_s(a['median_s'])}  "
        f"min={_fmt_s(a['min_s'])}  max={_fmt_s(a['max_s'])}  "
        f"stdev={a['stdev_s']:.4f}s"
    )
    print(
        f"    throughput={a['mean_rows_s']:,.0f} rows/s  "
        f"~{a['mean_mb_s']:,.1f} MiB/s  "
                f"dRSS~{a['mean_rss_mb']:.1f} MiB"
    )


def main() -> int:
    p = argparse.ArgumentParser(
        description=(
            "A/B order-book Polars load: ClickHouse Arrow vs Parquet Arrow decode."
        )
    )
    p.add_argument("--table", default=_DEFAULT_TABLE)
    p.add_argument(
        "--limit",
        type=int,
        default=_DEFAULT_LIMIT,
        help=f"Row cap (default {_DEFAULT_LIMIT:,}). 0 = no LIMIT.",
    )
    p.add_argument("--start", default=None, help="UTC lower bound, e.g. 2025-08-27")
    p.add_argument("--end", default=None, help="UTC upper bound (exclusive)")
    p.add_argument("--topic", default=None, help="Filter topic, e.g. orderbook.200.BTCUSDT")
    p.add_argument("--runs", type=int, default=_DEFAULT_RUNS)
    p.add_argument("--warmup", type=int, default=_DEFAULT_WARMUP)
    p.add_argument(
        "--parquet",
        type=Path,
        default=None,
        help="Parquet cache path (default: temp file).",
    )
    p.add_argument(
        "--keep-parquet",
        action="store_true",
        help="Do not delete the materialized parquet after the run.",
    )
    args = p.parse_args()

    if args.runs < 1:
        raise SystemExit("--runs must be >= 1")
    if args.warmup < 0:
        raise SystemExit("--warmup must be >= 0")
    limit = None if args.limit == 0 else args.limit
    if limit is not None and limit < 1:
        raise SystemExit("--limit must be >= 1 (or 0 for no limit)")

    sql = _build_sql(
        args.table,
        limit=limit,
        start=args.start,
        end=args.end,
        topic=args.topic,
    )
    client = _make_client()
    tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    try:
        count_sql = f"SELECT count() FROM ({sql})"
        n_available = int(client.query(count_sql).result_rows[0][0])
        print("order-book A/B: CH Arrow->Polars vs Parquet->Polars")
        print(
            f"  host={quant_env.CLICKHOUSE_HOST}:{quant_env.CLICKHOUSE_HTTP_PORT}  "
            f"db={quant_env.CLICKHOUSE_DATABASE}  table={args.table}"
        )
        print(f"  rows_in_slice={n_available:,}  runs={args.runs}  warmup={args.warmup}")
        print(f"  sql={sql}")
        print()

        # One shared Arrow pull for parquet setup + schema sanity.
        arrow0 = client.query_arrow(sql)
        if arrow0.num_rows == 0:
            raise SystemExit("slice is empty; nothing to benchmark")

        if args.parquet is None:
            tmp_dir = tempfile.TemporaryDirectory(prefix="ob_ab_")
            parquet_path = Path(tmp_dir.name) / "spot_orderbook_slice.parquet"
        else:
            parquet_path = args.parquet.expanduser().resolve()

        setup = materialize_parquet(arrow0, parquet_path)
        print(
            f"  B setup: wrote {setup.rows:,} rows -> {parquet_path} "
            f"({setup.bytes_hint / (1024*1024):.2f} MiB) in {_fmt_s(setup.seconds)}"
        )
        print()

        # Warmup (untimed).
        for _ in range(args.warmup):
            path_a_ch_arrow_polars(client, sql)
            path_b_parquet_polars(parquet_path)

        a_fetch: list[Sample] = []
        a_conv: list[Sample] = []
        a_e2e: list[Sample] = []
        b_read: list[Sample] = []
        ref_rows: int | None = None

        for i in range(args.runs):
            df_a, s_fetch, s_conv = path_a_ch_arrow_polars(client, sql)
            e2e = Sample(
                "A.e2e",
                s_fetch.seconds + s_conv.seconds,
                df_a.height,
                s_fetch.rss_delta_mb + s_conv.rss_delta_mb,
                s_fetch.bytes_hint,
            )
            df_b, s_b = path_b_parquet_polars(parquet_path)
            if ref_rows is None:
                ref_rows = df_a.height
            if df_a.height != df_b.height:
                raise SystemExit(
                    f"row mismatch run={i}: A={df_a.height} B={df_b.height}"
                )
            a_fetch.append(s_fetch)
            a_conv.append(s_conv)
            a_e2e.append(e2e)
            b_read.append(s_b)
            del df_a, df_b
            gc.collect()

        assert ref_rows is not None
        _print_block("A  CH query_arrow", a_fetch)
        _print_block("A  polars.from_arrow + touch", a_conv)
        _print_block("A  end-to-end (fetch+convert)", a_e2e)
        print()
        _print_block("B  polars.read_parquet + touch", b_read)
        print()

        a_mean = _agg(a_e2e)["mean_s"]
        b_mean = _agg(b_read)["mean_s"]
        if b_mean > 0:
            speedup = a_mean / b_mean
            winner = "B (parquet cache)" if speedup > 1.05 else (
                "A (live CH Arrow)" if speedup < 0.95 else "tie"
            )
            print(
                f"  verdict: {winner}  "
                f"A/B ratio={speedup:.2f}x  "
                f"(A_e2e={_fmt_s(a_mean)}, B_read={_fmt_s(b_mean)})"
            )
            print(
                "  note: B excludes one-time parquet materialization "
                f"({_fmt_s(setup.seconds)}); include it only for cold single-shot loads."
            )
        return 0
    finally:
        client.close()
        if tmp_dir is not None and not args.keep_parquet:
            tmp_dir.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
