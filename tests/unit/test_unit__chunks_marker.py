"""Unit tests for stage-05 chunk marker helpers."""

from __future__ import annotations

import unittest
from datetime import datetime

from storages.postgresql.chunks import require_tables
from tests.stage_import import load_stage

_cm = load_stage("chunks_marker_stage05", "02_chunks_marker.py")


class _FakeClient:
    def __init__(self, result: list[tuple[object, ...]]) -> None:
        self._result = result

    def execute(self, _sql: str, _params: dict[str, object], **_kwargs: object) -> list[tuple[object, ...]]:
        return self._result


class TestParseHelpers(unittest.TestCase):
    def test_parse_csv_list_trims_and_skips_empty(self) -> None:
        self.assertEqual(
            _cm._parse_csv_list(" spot_pt, , spot_trades ,,foo "), ["spot_pt", "spot_trades", "foo"]
        )

    def test_dist_stats_empty(self) -> None:
        self.assertEqual(
            _cm._dist_stats([]),
            {"min": 0.0, "max": 0.0, "mean": 0.0, "median": 0.0, "std": 0.0},
        )

    def test_dist_stats_populated(self) -> None:
        stats = _cm._dist_stats([1, 2, 3, 4])
        self.assertEqual(stats["min"], 1.0)
        self.assertEqual(stats["max"], 4.0)
        self.assertEqual(stats["mean"], 2.5)
        self.assertEqual(stats["median"], 2.5)
        self.assertAlmostEqual(stats["std"], 1.2909944487, places=6)


class TestSplitStrategies(unittest.TestCase):
    def test_split_main_chunks_non_overlap_with_one_second_shift(self) -> None:
        bounds = _cm.TimeRange(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 20),
        )
        chunks = _cm._split_main_chunks(bounds, 2)
        self.assertEqual(len(chunks), 2)
        self.assertEqual(chunks[0].start, datetime(2024, 1, 1, 0, 0, 0))
        self.assertEqual(chunks[0].end, datetime(2024, 1, 1, 0, 0, 9))
        self.assertEqual(chunks[1].start, datetime(2024, 1, 1, 0, 0, 10))
        self.assertEqual(chunks[1].end, datetime(2024, 1, 1, 0, 0, 20))

    def test_split_main_chunks_rejects_zero_chunks(self) -> None:
        bounds = _cm.TimeRange(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 5),
        )
        with self.assertRaises(SystemExit):
            _cm._split_main_chunks(bounds, 0)

    def test_split_main_chunks_equal_wall_clock_thirds(self) -> None:
        bounds = _cm.TimeRange(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 30),
        )
        chunks = _cm._split_main_chunks(bounds, 3)
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[0].start, datetime(2024, 1, 1, 0, 0, 0))
        self.assertEqual(chunks[0].end, datetime(2024, 1, 1, 0, 0, 9))
        self.assertEqual(chunks[1].start, datetime(2024, 1, 1, 0, 0, 10))
        self.assertEqual(chunks[1].end, datetime(2024, 1, 1, 0, 0, 19))
        self.assertEqual(chunks[2].start, datetime(2024, 1, 1, 0, 0, 20))
        self.assertEqual(chunks[2].end, datetime(2024, 1, 1, 0, 0, 30))

    def test_split_train_val_test_time_based_tvt(self) -> None:
        chunk = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 9),
        )
        local = _cm._split_train_val_test(chunk)
        self.assertEqual(local[0][0], "train")
        self.assertEqual(local[1][0], "validation")
        self.assertEqual(local[2][0], "test")
        self.assertEqual(local[0][1].start, datetime(2024, 1, 1, 0, 0, 0))
        self.assertEqual(local[0][1].end, datetime(2024, 1, 1, 0, 0, 2))
        self.assertEqual(local[1][1].start, datetime(2024, 1, 1, 0, 0, 3))
        self.assertEqual(local[1][1].end, datetime(2024, 1, 1, 0, 0, 5))
        self.assertEqual(local[2][1].start, datetime(2024, 1, 1, 0, 0, 6))
        self.assertEqual(local[2][1].end, datetime(2024, 1, 1, 0, 0, 9))

    def test_split_train_val_test_rejects_too_short_chunk(self) -> None:
        short = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 2),
        )
        with self.assertRaises(SystemExit):
            _cm._split_train_val_test(short)


class TestDbRelatedHelpers(unittest.TestCase):
    def test_main_chunks_from_internal_boundaries(self) -> None:
        bounds = _cm.TimeRange(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 40),
        )
        internal = [
            datetime(2024, 1, 1, 0, 0, 13),
            datetime(2024, 1, 1, 0, 0, 26),
        ]
        chunks = _cm._main_chunks_from_internal_boundaries(bounds, 3, internal)
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[0].start, datetime(2024, 1, 1, 0, 0, 0))
        self.assertEqual(chunks[2].end, datetime(2024, 1, 1, 0, 0, 40))

    def test_rows_in_many_ranges_scans_only_batch_time_bounds(self) -> None:
        chunk_a = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 1),
        )
        chunk_b = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 2),
            end=datetime(2024, 1, 1, 0, 0, 3),
        )
        captured: dict[str, object] = {}

        class _CapturingClient:
            def execute(self, sql: str, params: dict[str, object]) -> list[tuple[int, int]]:
                captured["sql"] = sql
                captured["params"] = params
                return [(7, 11)]

        _cm._rows_in_many_ranges(
            _CapturingClient(),
            "crypto_db",
            "spot_pt",
            "BTCUSDT",
            [chunk_a, chunk_b],
        )
        sql = str(captured["sql"])
        params = captured["params"]
        assert isinstance(params, dict)
        self.assertIn("scan_start", sql)
        self.assertIn("scan_end", sql)
        self.assertEqual(params["scan_start"], chunk_a.start)
        self.assertEqual(params["scan_end"], chunk_b.end)

    def test_require_tables_accepts_when_all_exist(self) -> None:
        class _SpotClient:
            def execute(self, _sql: str, _params: dict[str, object]) -> list[tuple[str]]:
                return [
                    ("spot_pt",),
                    ("spot_trades",),
                    ("chunks_instances",),
                    ("process_configs",),
                    ("process_executions",),
                ]

        class _EntitiesClient:
            def execute(self, _sql: str, _params: dict[str, object]) -> list[tuple[str]]:
                return [
                    ("entities_kv",),
                    ("filled_expressions",),
                    ("chunks_instances",),
                    ("process_configs",),
                    ("process_executions",),
                ]

        require_tables(
            client=_SpotClient(), database="crypto_db", tables=["spot_pt", "spot_trades"]
        )
        require_tables(
            client=_EntitiesClient(), database="crypto_db", tables=["entities_kv"]
        )

    def test_require_tables_raises_for_missing_filled_expressions_with_entities_kv(self) -> None:
        class _FakeClient:
            def execute(self, _sql: str, _params: dict[str, object]) -> list[tuple[str]]:
                return [
                    ("entities_kv",),
                    ("chunks_instances",),
                    ("process_configs",),
                    ("process_executions",),
                ]

        with self.assertRaises(SystemExit):
            require_tables(client=_FakeClient(), database="crypto_db", tables=["entities_kv"])

    def test_require_tables_raises_for_missing_sources(self) -> None:
        class _FakeClient:
            def execute(self, _sql: str, _params: dict[str, object]) -> list[tuple[str]]:
                return [
                    ("spot_pt",),
                    ("chunks_instances",),
                    ("process_configs",),
                    ("process_executions",),
                ]

        with self.assertRaises(SystemExit):
            require_tables(
                client=_FakeClient(), database="crypto_db", tables=["spot_pt", "spot_trades"]
            )

    def test_rows_in_many_ranges_returns_vector(self) -> None:
        chunk_a = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 0),
            end=datetime(2024, 1, 1, 0, 0, 1),
        )
        chunk_b = _cm.ChunkBoundary(
            start=datetime(2024, 1, 1, 0, 0, 2),
            end=datetime(2024, 1, 1, 0, 0, 3),
        )
        client = _FakeClient([(7, 11)])
        got = _cm._rows_in_many_ranges(
            client, "crypto_db", "spot_pt", "BTCUSDT", [chunk_a, chunk_b]
        )
        self.assertEqual(got, [7, 11])

    def test_rows_in_many_ranges_batches_large_inputs(self) -> None:
        chunks = [
            _cm.ChunkBoundary(
                start=datetime(2024, 1, 1, 0, 0, 0),
                end=datetime(2024, 1, 1, 0, 0, idx),
            )
            for idx in range(5)
        ]

        class _BatchClient:
            def __init__(self) -> None:
                self.calls = 0

            def execute(self, sql: str, params: dict[str, object]) -> list[tuple[int, ...]]:
                self.calls += 1
                width = sql.count(" AS c_")
                return [tuple(range(width))]

        client = _BatchClient()
        got = _cm._rows_in_many_ranges(
            client,
            "crypto_db",
            "spot_pt",
            "BTCUSDT",
            chunks,
            batch_size=2,
        )
        self.assertEqual(got, [0, 1, 0, 1, 0])
        self.assertEqual(client.calls, 3)


if __name__ == "__main__":
    unittest.main()
