"""Purge/embargo trim of a marked chunk window."""

from __future__ import annotations

from datetime import datetime, timedelta

from domain import TrimmedChunk


def apply_chunk_truncate(
    chunk_start: datetime,
    chunk_end: datetime,
    purge: timedelta = timedelta(0),
    embargo: timedelta = timedelta(0),
    extra_gap: timedelta = timedelta(seconds=1),
) -> TrimmedChunk:
    """Embargo=lookback, purge=lookforward, extra_gap=buffer_gap."""

    if chunk_start > chunk_end:
        raise ValueError("chunk_start must be <= chunk_end.")
    if purge.total_seconds() < 0:
        raise ValueError("purge must be non-negative.")
    if embargo.total_seconds() < 0:
        raise ValueError("embargo must be non-negative.")
    if extra_gap.total_seconds() < 0:
        raise ValueError("extra_gap must be non-negative.")
    if purge.total_seconds() == 0 and embargo.total_seconds() == 0:
        raise ValueError("at least one of purge or embargo must be positive.")

    original_start = chunk_start
    original_end = chunk_end

    trimmed_start = chunk_start
    if embargo.total_seconds() > 0:
        trimmed_start = chunk_start + embargo + extra_gap
        if trimmed_start > chunk_end:
            trimmed_start = chunk_end

    trimmed_end = chunk_end
    if purge.total_seconds() > 0:
        trimmed_end = chunk_end - purge - extra_gap
        if trimmed_end < chunk_start:
            trimmed_end = chunk_start
    if trimmed_end < trimmed_start:
        trimmed_end = trimmed_start

    return TrimmedChunk(
        trimmed_start=trimmed_start,
        trimmed_end=trimmed_end,
        original_start=original_start,
        original_end=original_end,
        purge=purge,
        embargo=embargo,
        extra_gap=extra_gap,
    )
