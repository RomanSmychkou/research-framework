from __future__ import annotations

import unittest
from datetime import date

from tests.stage_import import load_stage

_ob = load_stage("clickhouse_ingest_ob", "scripts/clickhouse_tools/00_upload_ob.py")


class _RecordingClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict | None]] = []

    def command(self, sql, parameters=None, settings=None):
        self.calls.append((sql, settings))


class TestOrderBookReplaceRange(unittest.TestCase):
    def test_sql_targets_one_symbol_and_one_utc_day(self) -> None:
        sql = _ob.build_replace_day_sql("spot_orderbook", "btcusdt", date(2025, 8, 31))

        self.assertEqual(
            sql,
            "ALTER TABLE spot_orderbook DELETE "
            "WHERE endsWith(topic, '.BTCUSDT') "
            "AND exchange_ts >= toDateTime64('2025-08-31 00:00:00', 6, 'UTC') "
            "AND exchange_ts < toDateTime64('2025-09-01 00:00:00', 6, 'UTC')",
        )

    def test_rejects_unsafe_table_or_symbol(self) -> None:
        with self.assertRaises(ValueError):
            _ob.build_replace_day_sql("spot_orderbook; DROP TABLE x", "BTCUSDT", date(2025, 8, 21))
        with self.assertRaises(ValueError):
            _ob.build_replace_day_sql("spot_orderbook", "BTC' OR 1=1 --", date(2025, 8, 21))

    def test_delete_existing_days_waits_for_each_mutation(self) -> None:
        client = _RecordingClient()
        _ob.delete_existing_days(
            client,
            "spot_orderbook",
            {("BTCUSDT", date(2025, 8, 22)), ("BTCUSDT", date(2025, 8, 21))},
        )

        self.assertEqual(len(client.calls), 2)
        self.assertIn("2025-08-21 00:00:00", client.calls[0][0])
        self.assertIn("2025-08-22 00:00:00", client.calls[1][0])
        for _, settings in client.calls:
            self.assertEqual(settings, {"mutations_sync": 2})


if __name__ == "__main__":
    unittest.main()
