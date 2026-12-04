from __future__ import annotations

import tempfile
import unittest
import zipfile
from pathlib import Path

from tests.stage_import import load_stage

_ob = load_stage("clickhouse_ingest_ob", "scripts/clickhouse_tools/00_upload_ob.py")


class _RecordingClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict | None]] = []

    def command(self, sql, parameters=None, settings=None):
        self.calls.append((sql, settings))


class TestOrderBookReplaceRange(unittest.TestCase):
    def test_sql_targets_one_symbol_and_inclusive_ms_ranges(self) -> None:
        sql = _ob.build_replace_range_sql("spot_orderbook", "btcusdt", [(1000, 2027), (5000, 6000)])

        self.assertEqual(
            sql,
            "ALTER TABLE spot_orderbook DELETE "
            "WHERE endsWith(topic, '.BTCUSDT') "
            "AND ((exchange_ts >= fromUnixTimestamp64Milli(toInt64(1000), 'UTC') "
            "AND exchange_ts <= fromUnixTimestamp64Milli(toInt64(2027), 'UTC')) OR "
            "(exchange_ts >= fromUnixTimestamp64Milli(toInt64(5000), 'UTC') "
            "AND exchange_ts <= fromUnixTimestamp64Milli(toInt64(6000), 'UTC')))",
        )

    def test_rejects_unsafe_table_symbol_or_range(self) -> None:
        with self.assertRaises(ValueError):
            _ob.build_replace_range_sql("spot_orderbook; DROP TABLE x", "BTCUSDT", [(1, 2)])
        with self.assertRaises(ValueError):
            _ob.build_replace_range_sql("spot_orderbook", "BTC' OR 1=1 --", [(1, 2)])
        with self.assertRaises(ValueError):
            _ob.build_replace_range_sql("spot_orderbook", "BTCUSDT", [(3, 2)])
        with self.assertRaises(ValueError):
            _ob.build_replace_range_sql("spot_orderbook", "BTCUSDT", [])

    def test_scan_uses_top_level_ts_including_spill_past_midnight(self) -> None:
        lines = [
            b'{"topic":"orderbook.200.BTCUSDT","ts":1755820800500,"type":"delta",'
            b'"data":{"u":2,"seq":2},"cts":1}',
            b'{"topic":"orderbook.200.BTCUSDT","ts":1755734400028,"type":"snapshot",'
            b'"data":{"u":1,"seq":1},"cts":9999999999999}',
            b"",
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2025-08-21_BTCUSDT_ob200.data.zip"
            with zipfile.ZipFile(path, "w") as zf:
                zf.writestr("2025-08-21_BTCUSDT_ob200.data", b"\n".join(lines))
            self.assertEqual(_ob.scan_ts_bounds_ms(path), (1755734400028, 1755820800500))

    def test_delete_existing_ranges_issues_one_awaited_mutation_per_symbol(self) -> None:
        client = _RecordingClient()
        bounds = {Path("a.zip"): (1, 2), Path("b.zip"): None, Path("c.zip"): (5, 9)}
        _ob.delete_existing_ranges(
            client,
            "spot_orderbook",
            [("BTCUSDT", Path("a.zip")), ("BTCUSDT", Path("b.zip")), ("BTCUSDT", Path("c.zip"))],
            scan=bounds.__getitem__,
        )

        self.assertEqual(len(client.calls), 1)
        self.assertIn("toInt64(2)", client.calls[0][0])
        self.assertIn("toInt64(9)", client.calls[0][0])
        for _, settings in client.calls:
            self.assertEqual(settings, {"mutations_sync": 2})


if __name__ == "__main__":
    unittest.main()
