from __future__ import annotations

from datetime import datetime, timedelta

from domain import TimeWindow
from quant_system.time_formatting import iso_utc

TimeRange = TimeWindow
ChunkBoundary = TimeWindow


def split_main_chunks(bounds: TimeWindow, n_chunks: int) -> list[TimeWindow]:
    if n_chunks < 1:
        raise SystemExit("--n-chunks-united must be >= 1.")
    if bounds.start >= bounds.end:
        raise SystemExit("Start and end bounds are equal; cannot split into chunks.")

    span_us = int((bounds.end - bounds.start).total_seconds() * 1_000_000)
    if span_us < n_chunks:
        raise SystemExit(
            f"Range is too small for {n_chunks} chunks: "
            f"{iso_utc(bounds.start)} .. {iso_utc(bounds.end)}."
        )
    internal_boundaries = [
        bounds.start + timedelta(microseconds=(span_us * idx) // n_chunks)
        for idx in range(1, n_chunks)
    ]
    return main_chunks_from_internal_boundaries(bounds, n_chunks, internal_boundaries)


def main_chunks_from_internal_boundaries(
    bounds: TimeWindow,
    n_chunks: int,
    internal_boundaries: list[datetime],
) -> list[TimeWindow]:
    boundaries: list[datetime] = [bounds.start, *internal_boundaries, bounds.end]
    chunks: list[TimeWindow] = []
    for idx in range(n_chunks):
        chunk_start = boundaries[idx]
        if idx < n_chunks - 1:
            next_start = boundaries[idx + 1]
            chunk_end = next_start - timedelta(seconds=1)
            if chunk_end < chunk_start:
                raise SystemExit(
                    "Chunk range collapsed due to 1-second anti-overlap shift. "
                    "Use smaller --n-chunks-united or wider date range."
                )
        else:
            chunk_end = bounds.end
        chunks.append(TimeWindow(start=chunk_start, end=chunk_end))
    return chunks


def split_train_val_test(chunk: TimeWindow) -> list[tuple[str, TimeWindow]]:
    total_us = int((chunk.end - chunk.start).total_seconds() * 1_000_000)
    if total_us < 3_000_000:
        raise SystemExit(
            "Each global chunk must be at least 3 seconds long to create "
            "non-overlapping train/validation/test ranges with 1-second shift."
        )

    b1 = chunk.start + timedelta(microseconds=(total_us * 1) // 3)
    b2 = chunk.start + timedelta(microseconds=(total_us * 2) // 3)
    train_end = b1 - timedelta(seconds=1)
    val_start = b1
    val_end = b2 - timedelta(seconds=1)
    test_start = b2
    if train_end < chunk.start or val_end < val_start or chunk.end < test_start:
        raise SystemExit("Failed to split local train/validation/test ranges.")

    return [
        ("train", TimeWindow(start=chunk.start, end=train_end)),
        ("validation", TimeWindow(start=val_start, end=val_end)),
        ("test", TimeWindow(start=test_start, end=chunk.end)),
    ]
