"""Tests for ClickHouse ingest of gzip public-trade CSVs."""

from __future__ import annotations

import gzip
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

from CH_ingest.io_utils import TradeColumnBatch, process_gz_file
from CH_ingest.path_utils import _scan_gz_timestamp_bounds
from quant_system import quant_env
from quant_system.time_formatting import iso_range_utc
from tests.stage_import import load_stage

_cli = load_stage("clickhouse_ingest_pt", "scripts/clickhouse_tools/00_upload_pt.py")


def _row_from_csv_line(symbol: str, line: bytes, start_ms: int | None) -> tuple[Any, ...] | None:
    batch = TradeColumnBatch(symbol)
    ts_ms = batch.append_line(line, start_ms)
    if ts_ms is None:
        return None
    return (
        batch.exchange_ts[0],
        symbol,
        batch.price[0],
        batch.quantity[0],
        batch.side[0],
        ts_ms,
    )


class TestIsoRangeUtc(unittest.TestCase):
    def test_none_when_missing_bounds(self) -> None:
        self.assertEqual(iso_range_utc(None, None), (None, None))

    def test_formats_bounds(self) -> None:
        start, end = iso_range_utc(1_000, 2_000)
        self.assertTrue(start and start.endswith("Z"))
        self.assertTrue(end and end.endswith("Z"))


class TestRowFromCsvLine(unittest.TestCase):
    def test_parses_line(self) -> None:
        row = _row_from_csv_line("SYM", b"42,5000,1.5,2.0,sell,1", None)
        self.assertIsNotNone(row)
        assert row is not None
        *data, ts_ms = row
        self.assertEqual(ts_ms, 5000)
        self.assertEqual(data[1], "SYM")
        self.assertEqual(data[2], 1.5)
        self.assertEqual(data[4], "sell")

    def test_skips_before_start_ms(self) -> None:
        self.assertIsNone(_row_from_csv_line("SYM", b"1,999,1,1,buy", 1000))


class TestParseArgs(unittest.TestCase):
    def test_replace_range_defaults_to_false(self) -> None:
        with patch.object(sys, "argv", ["00_upload_pt.py"]):
            args = _cli.parse_args()
        self.assertFalse(args.replace_range)


class TestScanGzTimestampBounds(unittest.TestCase):
    def test_respects_start_ms_filter(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "SYM-2025-10.csv.gz"
            with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
                f.write("id,timestamp,price,volume,side\n")
                f.write("1,1000,1.0,1.0,buy\n")
                f.write("2,5000,1.0,1.0,sell\n")
            min_ms, max_ms = _scan_gz_timestamp_bounds(path, 3000)
            self.assertEqual(min_ms, 5000)
            self.assertEqual(max_ms, 5000)


class TestProcessGzTimestampRange(unittest.TestCase):
    def test_tracks_min_max_ms(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "SYM-2025-10.csv.gz"
            with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
                f.write("id,timestamp,price,volume,side\n")
                f.write("1,1000,1.0,1.0,buy\n")
                f.write("2,5000,1.0,1.0,sell\n")
                f.write("3,3000,1.0,1.0,buy\n")
            client = MagicMock()
            n, min_ms, max_ms = process_gz_file(
                client,
                path,
                "SYM",
                "db",
                "spot_trades",
                quant_env.insert_batch_rows(10_000),
                on_progress=None,
                log_each_flush=False,
            )
            self.assertEqual(n, 3)
            self.assertEqual(min_ms, 1000)
            self.assertEqual(max_ms, 5000)
            self.assertTrue(client.execute.called)


if __name__ == "__main__":
    unittest.main()
