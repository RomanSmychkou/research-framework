"""Live ClickHouse window smoke: row counts and bounds for current tables."""

from __future__ import annotations

import unittest

from quant_system import quant_env
from storages.clickhouse.client import build_clickhouse_client
from storages.clickhouse.io import (
    _table_exists,
    count_rows,
    load_table_bounds,
)

_SMOKE_TABLES = ("spot_trades", "entities_kv")


class TestClickHouseWindowSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.client = build_clickhouse_client()
            cls.client.execute("SELECT 1")
        except Exception as exc:
            raise unittest.SkipTest(
                f"ClickHouse is unavailable for e2e tests: {exc}"
            ) from exc
        cls.database = quant_env.CLICKHOUSE_DATABASE
        cls.symbol = quant_env.QUANT_SYMBOL or "BTCUSDT"

    def test_window_tables_are_queryable(self) -> None:
        for table in _SMOKE_TABLES:
            if not _table_exists(self.client, self.database, table):
                raise unittest.SkipTest(
                    f"{self.database}.{table} is missing"
                )
            n_rows = count_rows(self.client, self.database, table, self.symbol)
            t_min, t_max = load_table_bounds(
                self.client, self.database, table, self.symbol
            )
            self.assertGreaterEqual(n_rows, 0)
            if n_rows == 0:
                self.assertIsNone(t_min)
                self.assertIsNone(t_max)
            else:
                self.assertIsNotNone(t_min)
                self.assertIsNotNone(t_max)


if __name__ == "__main__":
    unittest.main()
