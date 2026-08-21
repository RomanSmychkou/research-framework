from __future__ import annotations

import unittest
from datetime import datetime, timedelta

from chunks_truncating.secure_horizons import apply_chunk_truncate


class TestApplyEmbargo(unittest.TestCase):
    def test_apply_embargo_adds_extra_one_second_gap(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            embargo=timedelta(seconds=5),
        )

        self.assertEqual(out.trimmed_start, datetime(2026, 1, 1, 0, 0, 6))
        self.assertEqual(out.trimmed_end, chunk_end)
        self.assertEqual(out.applied_truncate_type, ("embargo",))
        self.assertFalse(out.is_empty)

    def test_apply_embargo_clamps_to_chunk_end(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 0, 5)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            embargo=timedelta(seconds=10),
        )

        self.assertEqual(out.trimmed_start, chunk_end)
        self.assertTrue(out.is_empty)

    def test_custom_gap_is_applied_to_lookback_boundary(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            embargo=timedelta(seconds=5),
            extra_gap=timedelta(seconds=2),
        )

        self.assertEqual(out.trimmed_start, datetime(2026, 1, 1, 0, 0, 7))
        self.assertEqual(out.to_json()["buffer_gap_seconds"], 2)


class TestApplyPurge(unittest.TestCase):
    def test_apply_purge_adds_extra_one_second_gap(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            purge=timedelta(seconds=7),
        )

        self.assertEqual(out.trimmed_start, chunk_start)
        self.assertEqual(out.trimmed_end, datetime(2026, 1, 1, 0, 0, 52))
        self.assertEqual(out.applied_truncate_type, ("purge",))
        self.assertFalse(out.is_empty)

    def test_apply_purge_clamps_to_chunk_start(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 0, 5)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            purge=timedelta(seconds=10),
        )

        self.assertEqual(out.trimmed_end, chunk_start)
        self.assertTrue(out.is_empty)

    def test_trimmed_chunk_to_json(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)
        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            purge=timedelta(seconds=7),
        )

        payload = out.to_json()

        self.assertEqual(payload["trimmed_start"], "2026-01-01T00:00:00")
        self.assertEqual(payload["trimmed_end"], "2026-01-01T00:00:52")
        self.assertEqual(payload["original_start"], "2026-01-01T00:00:00")
        self.assertEqual(payload["original_end"], "2026-01-01T00:01:00")
        self.assertEqual(payload["purge_seconds"], 7)
        self.assertEqual(payload["embargo_seconds"], 0)
        self.assertEqual(payload["buffer_gap_seconds"], 1)
        self.assertEqual(payload["applied_truncate_type"], ("purge",))
        self.assertEqual(payload["is_empty"], False)

    def test_apply_rejects_reversed_window(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        with self.assertRaisesRegex(ValueError, "chunk_start must be <= chunk_end"):
            apply_chunk_truncate(chunk_end, chunk_start, purge=timedelta(seconds=7))

    def test_apply_rejects_negative_horizon(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        with self.assertRaisesRegex(ValueError, "purge must be non-negative"):
            apply_chunk_truncate(chunk_start, chunk_end, purge=timedelta(seconds=-1))


class TestApplyBothHorizons(unittest.TestCase):
    def test_apply_purge_and_embargo_together(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            purge=timedelta(seconds=7),
            embargo=timedelta(seconds=5),
        )

        self.assertEqual(out.trimmed_start, datetime(2026, 1, 1, 0, 0, 6))
        self.assertEqual(out.trimmed_end, datetime(2026, 1, 1, 0, 0, 52))
        self.assertEqual(out.applied_truncate_type, ("purge", "embargo"))
        self.assertFalse(out.is_empty)

        payload = out.to_json()
        self.assertEqual(payload["purge_seconds"], 7)
        self.assertEqual(payload["embargo_seconds"], 5)

    def test_apply_both_horizons_can_empty_window(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 0, 20)

        out = apply_chunk_truncate(
            chunk_start,
            chunk_end,
            purge=timedelta(seconds=10),
            embargo=timedelta(seconds=10),
        )

        self.assertTrue(out.is_empty)

    def test_apply_without_horizons_raises(self) -> None:
        chunk_start = datetime(2026, 1, 1, 0, 0, 0)
        chunk_end = datetime(2026, 1, 1, 0, 1, 0)

        with self.assertRaisesRegex(ValueError, "at least one of purge or embargo"):
            apply_chunk_truncate(
                chunk_start,
                chunk_end,
            )


if __name__ == "__main__":
    unittest.main()
