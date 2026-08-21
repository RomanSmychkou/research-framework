#!/usr/bin/env python3
"""
Measure local TCP round-trip via clickhouse_driver (send → receive, no result parsing).

Uses Connection.ping(): ClientPacketTypes.PING flush + ServerPacketTypes.PONG varint read.
That path does not parse DATA blocks / column values.

Reports mean RTT and mean * 3_600_000.

Usage (from repo root):
  python scripts/bench_clickhouse_tcp_rtt.py
  python scripts/bench_clickhouse_tcp_rtt.py --runs 5000
  python scripts/bench_clickhouse_tcp_rtt.py --host 127.0.0.1 --port 9000
"""

from __future__ import annotations

import argparse
import statistics
import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path  # noqa: E402

bootstrap_path.ensure_src_on_path(Path(__file__))

from clickhouse_driver import Client  # noqa: E402

from quant_system import quant_env  # noqa: E402

SCALE = 100*60*60
DEFAULT_RUNS = 1000
WARMUP = 50


def _ns() -> int:
    return time.perf_counter_ns()


def measure_ping_rtts_ns(client: Client, runs: int, *, warmup: int = WARMUP) -> list[int]:
    """Return per-ping RTT samples in nanoseconds (send PING → read PONG)."""
    conn = client.connection
    conn.force_connect()

    for _ in range(warmup):
        if not conn.ping():
            raise SystemExit("warmup ping failed; connection closed")

    samples: list[int] = []
    samples_append = samples.append
    ping = conn.ping
    for _ in range(runs):
        t0 = _ns()
        ok = ping()
        t1 = _ns()
        if not ok:
            raise SystemExit("ping failed mid-benchmark; connection closed")
        samples_append(t1 - t0)
    return samples


def _fmt_ns(ns: float) -> str:
    if ns >= 1_000_000:
        return f"{ns / 1_000_000:.6f} ms"
    if ns >= 1_000:
        return f"{ns / 1_000:.3f} us"
    return f"{ns:.1f} ns"


def _fmt_sec(sec: float) -> str:
    if sec >= 3600:
        return f"{sec / 3600:.6f} h ({sec:.3f} s)"
    if sec >= 60:
        return f"{sec / 60:.6f} min ({sec:.3f} s)"
    return f"{sec:.6f} s"


def main() -> int:
    p = argparse.ArgumentParser(
        description=(
            "Benchmark clickhouse_driver local TCP share (PING→PONG, no data parsing). "
            f"Extrapolate mean RTT x {SCALE:,}."
        )
    )
    p.add_argument(
        "--runs",
        type=int,
        default=DEFAULT_RUNS,
        help=f"number of timed pings (default: {DEFAULT_RUNS})",
    )
    p.add_argument("--warmup", type=int, default=WARMUP, help=f"untimed warmup pings (default: {WARMUP})")
    p.add_argument("--host", default=quant_env.CLICKHOUSE_HOST)
    p.add_argument("--port", type=int, default=quant_env.CLICKHOUSE_PORT)
    p.add_argument("--user", default=quant_env.CLICKHOUSE_USER)
    p.add_argument("--password", default=quant_env.CLICKHOUSE_PASSWORD)
    args = p.parse_args()

    if args.runs < 1:
        raise SystemExit("--runs must be >= 1")
    if args.warmup < 0:
        raise SystemExit("--warmup must be >= 0")

    client = Client(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
    )
    try:
        samples = measure_ping_rtts_ns(client, args.runs, warmup=args.warmup)
    finally:
        client.disconnect()

    mean_ns = statistics.fmean(samples)
    median_ns = statistics.median(samples)
    float(min(samples))
    float(max(samples))
    stdev_ns = statistics.stdev(samples) if len(samples) > 1 else 0.0
    sum(samples)
    projected_s = (mean_ns / 1e9) * SCALE

    print("clickhouse_driver TCP RTT (Connection.ping: PING flush -> PONG varint)")
    print(f"  host={args.host}:{args.port}  runs={args.runs}  warmup={args.warmup}")
    print(f"  timer=time.perf_counter_ns  scale={SCALE:,}")
    print()
    print(f"  mean     {_fmt_ns(mean_ns)}  ({mean_ns:.3f} ns)")
    print(f"  median   {_fmt_ns(median_ns)}  ({median_ns:.3f} ns)")
    print(f"  stdev    {_fmt_ns(stdev_ns)}  ({stdev_ns:.3f} ns)")
    print()
    print(f"  mean x {SCALE:,} = {_fmt_sec(projected_s)}")

    if projected_s > 10:
        print("  Warning: projected latency exceeds 10 seconds; inspect the environment.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
