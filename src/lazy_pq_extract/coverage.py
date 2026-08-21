from __future__ import annotations

import re
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Iterable, Sequence

from domain import ChunkInstance, RequestedFile
from lazy_pq_extract.config import SourceInventory
from quant_system.time_formatting import (
    FilenameCoverage,
    RawSourceKind,
    available_dates_from_filenames,
    build_requested_dates,
    missing_dates,
    parse_filename_coverage,
    union_closed_interval_dates,
)

_OB_LEVELS_RE = re.compile(r"_ob(?P<levels>\d+)\.data\.zip$", re.IGNORECASE)


def requested_dates_from_chunks(
    chunks: Sequence[ChunkInstance],
    *,
    start: str | None,
    end: str | None,
) -> list[date]:
    requested = union_closed_interval_dates(
        (chunk.chunk_start, chunk.chunk_end) for chunk in chunks
    )
    if not requested:
        return []

    clip_start = start if start and str(start).strip() else None
    clip_end = end if end and str(end).strip() else None
    if clip_start is None and clip_end is None:
        return requested

    if clip_start is not None and clip_end is not None:
        window = set(build_requested_dates(clip_start, clip_end))
    elif clip_start is not None:
        window = set(
            build_requested_dates(clip_start, None, available=requested)
        )
    else:
        window = set(build_requested_dates(None, clip_end, available=requested))
    return sorted(d for d in requested if d in window)


def iter_raw_files(directory: Path, kind: RawSourceKind) -> list[Path]:
    if not directory.is_dir():
        raise FileNotFoundError(f"raw-history directory does not exist: {directory}")
    pattern = "*.data.zip" if kind == "ob" else "*.csv.gz"
    return sorted(p for p in directory.glob(pattern) if p.is_file())


def inventory_source(
    *,
    kind: RawSourceKind,
    directory: Path,
    symbol: str,
    requested: Sequence[date],
    ob_topics: Sequence[int] = (),
) -> SourceInventory:
    files = iter_raw_files(directory, kind)
    matching = [
        path
        for path in files
        if (cov := parse_filename_coverage(path)) is not None
        and cov.kind == kind
        and cov.symbol.upper() == symbol.upper()
        and (
            kind != "ob"
            or not ob_topics
            or (
                (match := _OB_LEVELS_RE.search(path.name)) is not None
                and int(match["levels"]) in set(ob_topics)
            )
        )
    ]
    available = available_dates_from_filenames(matching, symbol=symbol, kind=kind)
    missing = tuple(missing_dates(requested, available))
    return SourceInventory(
        kind=kind,
        directory=directory,
        files=tuple(matching),
        available=frozenset(available),
        missing=missing,
    )


def format_missing_preview(missing: Sequence[date], *, limit: int = 8) -> str:
    if not missing:
        return "(none)"
    head = ", ".join(d.isoformat() for d in missing[:limit])
    if len(missing) > limit:
        head += f" (+{len(missing) - limit} more)"
    return head


def assert_raw_coverage(inventories: Iterable[SourceInventory]) -> None:
    bad = [inv for inv in inventories if inv.missing]
    if not bad:
        return
    lines = [
        "Missing raw-history coverage for requested dates:",
        *(
            f"  {inv.kind}: {len(inv.missing)} day(s) absent under {inv.directory} "
            f"- {format_missing_preview(inv.missing)}"
            for inv in bad
        ),
    ]
    raise RuntimeError("\n".join(lines))


def contiguous_date_runs(days: Sequence[date]) -> list[tuple[date, date]]:
    """Half-open ``[start, end)`` runs over sorted unique calendar days."""
    if not days:
        return []
    ordered = sorted(set(days))
    runs: list[tuple[date, date]] = []
    run_start = ordered[0]
    prev = ordered[0]
    for d in ordered[1:]:
        if d != prev + timedelta(days=1):
            runs.append((run_start, prev + timedelta(days=1)))
            run_start = d
        prev = d
    runs.append((run_start, prev + timedelta(days=1)))
    return runs


def _utc_midnight(d: date) -> datetime:
    return datetime.combine(d, time.min)


def build_requested_files(
    *,
    files: Sequence[Path],
    requested: Sequence[date],
    symbol: str,
    kind: RawSourceKind,
) -> list[RequestedFile]:
    """Map requested calendar days onto raw files as ``RequestedFile`` objects.

    Rules:
    - Day file (date in name): whole file → ``need_slice=False``, starts/ends ``None``.
    - Month file (month in name, no day): whole calendar month of data.
      If every day in that month is requested → whole file (no slice).
      Otherwise → ``need_slice=True`` with half-open UTC ``[slice_start, slice_end)``
      per contiguous run of needed days.
    - Day files are preferred over month files when both cover the same day.
    """
    remaining = set(requested)
    if not remaining:
        return []

    day_files: list[tuple[Path, FilenameCoverage]] = []
    month_files: list[tuple[Path, FilenameCoverage]] = []
    for path in files:
        cov = parse_filename_coverage(path)
        if cov is None or cov.kind != kind:
            continue
        if cov.symbol.upper() != symbol.upper():
            continue
        if cov.granularity == "day":
            day_files.append((path, cov))
        else:
            month_files.append((path, cov))

    out: list[RequestedFile] = []

    for path, cov in day_files:
        hit = [d for d in cov.days() if d in remaining]
        if not hit:
            continue
        out.append(
            RequestedFile(
                path=path,
                need_slice=False,
                slice_start=None,
                slice_end=None,
            )
        )
        remaining.difference_update(hit)

    for path, cov in month_files:
        hit = sorted(d for d in cov.days() if d in remaining)
        if not hit:
            continue
        file_days = set(cov.days())
        hit_set = set(hit)
        if hit_set == file_days:
            out.append(
                RequestedFile(
                    path=path,
                    need_slice=False,
                    slice_start=None,
                    slice_end=None,
                )
            )
        else:
            for start_d, end_d in contiguous_date_runs(hit):
                out.append(
                    RequestedFile(
                        path=path,
                        need_slice=True,
                        slice_start=_utc_midnight(start_d),
                        slice_end=_utc_midnight(end_d),
                    )
                )
        remaining.difference_update(hit_set)

    if remaining:
        preview = format_missing_preview(sorted(remaining))
        raise RuntimeError(
            f"Unable to bind requested {kind} days to raw files: {preview}"
        )
    return out


def format_requested_file(rf: RequestedFile) -> str:
    if not rf.need_slice:
        return f"{rf.path.name} whole"
    assert rf.slice_start is not None and rf.slice_end is not None
    return (
        f"{rf.path.name} slice "
        f"[{rf.slice_start.isoformat()} .. {rf.slice_end.isoformat()})"
    )
