"""Unit tests for shared expression-computer trimmed-horizon merge."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from domain import ChunkInstance
from expression_computers.shared.horizons import merge_trimmed_horizons
from storages.postgresql.chunks import (
    TrimmedChunkHorizon,
    select_trimmed_horizons_for_chunks,
)


class TestMergeTrimmedHorizons(unittest.TestCase):
    def test_merges_overlapping_and_adjacent_inclusive_ends(self) -> None:
        t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
        t1 = datetime(2025, 1, 2, tzinfo=timezone.utc)
        t2 = datetime(2025, 1, 3, tzinfo=timezone.utc)
        t3 = datetime(2025, 1, 5, tzinfo=timezone.utc)
        t4 = datetime(2025, 1, 6, tzinfo=timezone.utc)

        windows = merge_trimmed_horizons(
            [
                (t0, t1),
                (t1, t2),  # touches previous inclusive end → merge
                (t3, t4),  # disjoint gap
            ]
        )
        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0].start, t0)
        self.assertEqual(windows[0].end, t2 + timedelta(microseconds=1))
        self.assertEqual(windows[1].start, t3)
        self.assertEqual(windows[1].end, t4 + timedelta(microseconds=1))

    def test_skips_empty_intervals(self) -> None:
        t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
        windows = merge_trimmed_horizons([(t0, t0)])
        self.assertEqual(windows, [])


class TestSelectTrimmedHorizonsForChunks(unittest.TestCase):
    def test_joins_by_original_chunk_hash(self) -> None:
        created = datetime(2025, 1, 1, tzinfo=timezone.utc)
        marked = [
            ChunkInstance(
                chunk_hash="a" * 64,
                chunk_type="united",
                chunk_subtype="train",
                chunk_start=created,
                chunk_end=created,
                chunk_description="x",
            )
        ]
        trimmed = [
            TrimmedChunkHorizon(
                original_chunk_hash="a" * 64,
                trimmed_chunk_hash="t1" * 32,
                trimmed_start=created,
                trimmed_end=created,
            ),
            TrimmedChunkHorizon(
                original_chunk_hash="b" * 64,
                trimmed_chunk_hash="t2" * 32,
                trimmed_start=created,
                trimmed_end=created,
            ),
        ]
        selected = select_trimmed_horizons_for_chunks(marked, trimmed)
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0].original_chunk_hash, "a" * 64)


if __name__ == "__main__":
    unittest.main()
