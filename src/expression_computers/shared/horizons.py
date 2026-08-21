"""Merge trimmed chunk horizons into a disjoint compute cover."""

from __future__ import annotations

from datetime import datetime, timedelta

from domain import TimeWindow

ComputeWindow = TimeWindow


def merge_trimmed_horizons(
    intervals: list[tuple[datetime, datetime]],
    *,
    inclusive_end: bool = True,
) -> list[TimeWindow]:
    """Union closed/half-open trimmed horizons into sorted disjoint windows.

    ``trimmed_chunks.trimmed_end`` is treated as inclusive by default (same as
    ``BETWEEN trimmed_start AND trimmed_end``). Converted to half-open
    ``[start, end)`` for ClickHouse emit filters used by compute.
    """
    prepared: list[tuple[datetime, datetime]] = []
    for start, end in intervals:
        if start is None or end is None:
            continue
        if start >= end:
            continue
        exclusive_end = end + timedelta(microseconds=1) if inclusive_end else end
        if start >= exclusive_end:
            continue
        prepared.append((start, exclusive_end))

    if not prepared:
        return []

    prepared.sort(key=lambda item: (item[0], item[1]))
    merged: list[list[datetime]] = [[prepared[0][0], prepared[0][1]]]
    for start, end in prepared[1:]:
        current = merged[-1]
        if start <= current[1]:
            if end > current[1]:
                current[1] = end
            continue
        merged.append([start, end])

    return [TimeWindow(start=start, end=end) for start, end in merged]


__all__ = [
    "ComputeWindow",
    "TimeWindow",
    "merge_trimmed_horizons",
]
