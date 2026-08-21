"""Unit tests for chunks_truncating stage helpers."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone

from chunks_truncating.chunk_trim import bounds_intersect, expressions_intersect
from chunks_truncating.temporal_bounds import (
    build_feature_target_bounds_pairs,
    build_feature_target_templates_by_bounds,
    collect_unique_temporal_bounds,
    entity_temporal_bounds_key,
)
from domain import ProcessExecution, RelativeTemporalBounds, TemporalRange
from storages.postgresql.chunks import (
    load_chunks_for_execution,
    load_latest_chunk_marking_execution,
)


class TestLoadLatestChunkMarkingExecution(unittest.TestCase):
    def test_returns_latest_row(self) -> None:
        created_at = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

        class _FakeClient:
            def execute(self, sql: str, params: dict[str, str]) -> list[tuple[object, ...]]:
                self.sql = sql
                self.params = params
                return [
                    (
                        created_at,
                        "BTCUSDT",
                        "chunk_marking",
                        "p" * 64,
                        "c" * 64,
                        "r" * 64,
                        "g" * 40,
                    )
                ]

        client = _FakeClient()
        execution = load_latest_chunk_marking_execution(
            client,
            database="crypto_db",
            symbol="BTCUSDT",
        )
        self.assertEqual(execution.symbol, "BTCUSDT")
        self.assertEqual(execution.process_type, "chunk_marking")
        self.assertEqual(execution.result_hash, "r" * 64)
        self.assertIn("process_type = 'chunk_marking'", client.sql)
        self.assertEqual(client.params["symbol"], "BTCUSDT")

    def test_raises_when_missing(self) -> None:
        class _EmptyClient:
            def execute(self, _sql: str, _params: dict[str, str]) -> list[tuple[object, ...]]:
                return []

        with self.assertRaises(SystemExit):
            load_latest_chunk_marking_execution(
                _EmptyClient(),
                database="crypto_db",
                symbol="BTCUSDT",
            )


class TestLoadChunksForExecution(unittest.TestCase):
    def test_returns_chunks_by_result_hash(self) -> None:
        created_at = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        execution = ProcessExecution(
            created_at=created_at,
            symbol="BTCUSDT",
            process_type="chunk_marking",
            process_hash="p" * 64,
            config_hash="c" * 64,
            result_hash="r" * 64,
            git_hash="g" * 40,
        )

        class _FakeClient:
            def execute(self, sql: str, params: dict[str, str]) -> list[tuple[object, ...]]:
                self.sql = sql
                self.params = params
                return [
                    (
                        "h1" * 32,
                        "united",
                        "train",
                        created_at,
                        created_at,
                        "source_table=entities_kv",
                    )
                ]

        client = _FakeClient()
        chunks = load_chunks_for_execution(
            client,
            database="crypto_db",
            execution=execution,
        )
        self.assertEqual(len(chunks), 1)
        self.assertEqual(chunks[0].chunk_hash, "h1" * 32)
        self.assertEqual(chunks[0].chunk_subtype, "train")
        self.assertIn("result_hash = %(result_hash)s", client.sql)
        self.assertEqual(client.params["result_hash"], "r" * 64)


class TestTemporalBoundsPairs(unittest.TestCase):
    def test_builds_cartesian_product_of_unique_bounds(self) -> None:
        lookback_a = TemporalRange(start_ms=1, end_ms=300_000)
        lookback_b = TemporalRange(start_ms=1, end_ms=900_000)
        lookforward_a = TemporalRange(start_ms=0, end_ms=80_000)
        lookforward_b = TemporalRange(start_ms=0, end_ms=240_000)
        zero = TemporalRange(start_ms=0, end_ms=0)

        feature_bounds = {
            (lookback_a, zero),
            (lookback_b, zero),
        }
        target_bounds = {
            (zero, lookforward_a),
            (zero, lookforward_b),
        }

        pairs = build_feature_target_bounds_pairs(feature_bounds, target_bounds)

        self.assertEqual(len(pairs), 4)
        self.assertIn(((lookback_a, zero), (zero, lookforward_a)), pairs)
        self.assertIn(((lookback_b, zero), (zero, lookforward_b)), pairs)

    def test_collect_unique_temporal_bounds_deduplicates(self) -> None:
        lookback = TemporalRange(start_ms=1, end_ms=300_000)
        lookforward = TemporalRange(start_ms=0, end_ms=0)

        class _Entity:
            lagging_bounds = lookback
            leading_bounds = lookforward

        class _Materialized:
            def __init__(self, entity: _Entity) -> None:
                self.entity = entity

        materialized = [_Materialized(_Entity()), _Materialized(_Entity())]
        bounds = collect_unique_temporal_bounds(materialized)  # type: ignore[arg-type]

        self.assertEqual(bounds, {entity_temporal_bounds_key(materialized[0].entity)})  # type: ignore[arg-type]

    def test_groups_feature_target_templates_by_bounds(self) -> None:
        lookback_a = TemporalRange(start_ms=1, end_ms=300_000)
        lookback_b = TemporalRange(start_ms=1, end_ms=900_000)
        lookforward_a = TemporalRange(start_ms=0, end_ms=80_000)
        zero = TemporalRange(start_ms=0, end_ms=0)

        class _Feature:
            def __init__(self, lookback: TemporalRange) -> None:
                self.lagging_bounds = lookback
                self.leading_bounds = zero

        class _Target:
            def __init__(self, lookforward: TemporalRange) -> None:
                self.lagging_bounds = zero
                self.leading_bounds = lookforward

        class _Materialized:
            def __init__(self, entity: object) -> None:
                self.entity = entity

        features = [
            _Materialized(_Feature(lookback_a)),
            _Materialized(_Feature(lookback_b)),
        ]
        targets = [_Materialized(_Target(lookforward_a))]

        grouped = build_feature_target_templates_by_bounds(features, targets)  # type: ignore[arg-type]

        self.assertEqual(len(grouped), 2)
        self.assertEqual(len(grouped[(lookback_a, zero), (zero, lookforward_a)]), 1)
        self.assertEqual(len(grouped[(lookback_b, zero), (zero, lookforward_a)]), 1)


class TestChunkTrimHorizons(unittest.TestCase):
    def test_bounds_intersect_detects_overlap_and_ignores_adjacent(self) -> None:
        overlapping_a = TemporalRange(start_ms=1, end_ms=300_000)
        overlapping_b = TemporalRange(start_ms=100_000, end_ms=400_000)
        adjacent_a = TemporalRange(start_ms=1, end_ms=100)
        adjacent_b = TemporalRange(start_ms=100, end_ms=200)

        self.assertTrue(bounds_intersect(overlapping_a, overlapping_b))
        self.assertFalse(bounds_intersect(adjacent_a, adjacent_b))

    def test_expressions_intersect_on_same_side_windows(self) -> None:
        lookback = TemporalRange(start_ms=1, end_ms=300_000)
        lookforward = TemporalRange(start_ms=0, end_ms=80_000)
        zero = TemporalRange(start_ms=0, end_ms=0)

        class _Expr:
            def __init__(self, lagging: TemporalRange, leading: TemporalRange) -> None:
                self.temporal_bounds = RelativeTemporalBounds(
                    lagging_bounds=lagging,
                    leading_bounds=leading,
                )

        lagging_a = _Expr(lookback, zero)
        lagging_b = _Expr(TemporalRange(start_ms=100_000, end_ms=400_000), zero)
        leading_a = _Expr(zero, lookforward)
        empty = _Expr(zero, zero)

        self.assertTrue(expressions_intersect(lagging_a, lagging_b))  # type: ignore[arg-type]
        self.assertFalse(expressions_intersect(lagging_a, leading_a))  # type: ignore[arg-type]
        self.assertFalse(expressions_intersect(lagging_a, empty))  # type: ignore[arg-type]



if __name__ == "__main__":
    unittest.main()
