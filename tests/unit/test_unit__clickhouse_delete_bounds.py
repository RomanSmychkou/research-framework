from __future__ import annotations

import unittest
from datetime import datetime

from storages.clickhouse.io import delete_features_kv_range, delete_table_range


class _RecordingClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict, dict | None]] = []

    def execute(self, sql, params=None, settings=None):
        self.calls.append((sql, params, settings))


class TestDeleteBoundsKeepSubseconds(unittest.TestCase):
    """clickhouse-driver drops fractional seconds from datetime params."""

    def test_table_range_sends_microsecond_strings_and_waits(self) -> None:
        client = _RecordingClient()
        delete_table_range(
            client,
            "crypto_db",
            "spot_trades",
            "BTCUSDT",
            datetime(2025, 8, 21, 0, 0, 0, 527000),
            datetime(2025, 8, 21, 23, 59, 59, 950000),
            end_inclusive=True,
        )

        _, params, settings = client.calls[0]
        self.assertEqual(params["start"], "2025-08-21 00:00:00.527000")
        self.assertEqual(params["end"], "2025-08-21 23:59:59.950000")
        self.assertEqual(settings, {"mutations_sync": 2})

    def test_features_range_sends_microsecond_strings_and_waits(self) -> None:
        client = _RecordingClient()
        delete_features_kv_range(
            client,
            "crypto_db",
            "BTCUSDT",
            datetime(2025, 8, 21, 0, 0, 1, 250000),
            datetime(2025, 8, 22),
            filled_expression_hashes=["a" * 64],
        )

        _, params, settings = client.calls[0]
        self.assertEqual(params["start"], "2025-08-21 00:00:01.250000")
        self.assertEqual(params["filled_expression_hashes"], ("a" * 64,))
        self.assertEqual(settings, {"mutations_sync": 2})


if __name__ == "__main__":
    unittest.main()
