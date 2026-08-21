"""Shared formatting and CLI parsing helpers."""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator, Literal

MILLISECONDS_TO_SECONDS = 1.0 / 1000.0
_DURATION_RE = re.compile(r"^(\d+(?:\.\d+)?)([dhms])$", re.IGNORECASE)

# Raw-history stems (coverage from the name only — do not open the file):
#   spot_ob day:   2025-08-27_BTCUSDT_ob200.data.zip
#   spot_pt month: 2ZUSDC-2026-03.csv.gz          → whole calendar month
#   spot_pt day:   BTCUSDT_2025-08-29.csv.gz      → single day
_RAW_OB_DAY_RE = re.compile(
    r"^(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})_(?P<symbol>.+)_ob(?P<levels>\d+)\.data\.zip$",
    re.IGNORECASE,
)
_RAW_PT_MONTH_RE = re.compile(
    r"^(?P<symbol>.+)-(?P<y>\d{4})-(?P<m>\d{2})\.csv\.gz$",
    re.IGNORECASE,
)
_RAW_PT_DAY_RE = re.compile(
    r"^(?P<symbol>.+)_(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})\.csv\.gz$",
    re.IGNORECASE,
)

RawSourceKind = Literal["ob", "pt"]
RawGranularity = Literal["day", "month"]


@dataclass(frozen=True)
class FilenameCoverage:
    """Half-open calendar coverage inferred from a raw-history filename."""

    start: date
    end: date
    granularity: RawGranularity
    symbol: str
    kind: RawSourceKind

    def days(self) -> list[date]:
        return date_range(self.start, self.end)

def utc_naive(dt: datetime) -> datetime:
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt

def format_day_seconds(delta: timedelta) -> str:
    total_seconds_int = int(round(delta.total_seconds()))
    sign = "-" if total_seconds_int < 0 else ""
    abs_seconds = abs(total_seconds_int)
    days = abs_seconds // 86_400
    remainder = abs_seconds % 86_400
    hours = remainder // 3_600
    remainder %= 3_600
    minutes = remainder // 60
    seconds = remainder % 60
    return f"{sign}{days}d {hours:02d}:{minutes:02d}:{seconds:02d}"

def iso_utc(dt: datetime) -> str:
    return (
        utc_naive(dt)
        .replace(tzinfo=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )

def parse_duration(value: str | None) -> timedelta | None:
    """Parse duration like 7d, 12h, 30m, 90s. none/off/0/all -> None."""
    v = (value or "").strip().lower()
    if not v or v in ("none", "off", "0", "false", "all"):
        return None
    m = _DURATION_RE.match(v)
    if not m:
        raise ValueError(f"Invalid duration {value!r}: expected none or like 7d, 12h, 30m, 120s")
    num = float(m.group(1))
    if num <= 0:
        raise ValueError("duration must be positive")
    unit = m.group(2).lower()
    if unit == "d":
        return timedelta(days=num)
    if unit == "h":
        return timedelta(hours=num)
    if unit == "m":
        return timedelta(minutes=num)
    return timedelta(seconds=num)


def format_timedelta(td: timedelta) -> str:
    total_s = int(td.total_seconds())
    if total_s >= 86400 and total_s % 86400 == 0:
        return f"{total_s // 86400}d"
    if total_s >= 3600 and total_s % 3600 == 0:
        return f"{total_s // 3600}h"
    if total_s >= 60 and total_s % 60 == 0:
        return f"{total_s // 60}m"
    return f"{total_s}s"


def _as_utc_naive(dt: datetime) -> datetime:
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def ensure_aware_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def exchange_ts_for_ch(dt: datetime | None) -> datetime | None:
    """UTC naive ``exchange_ts`` for ClickHouse params and batching (no tz mix in min/max)."""
    if dt is None:
        return None
    return _as_utc_naive(ensure_aware_utc(dt))


def subtract_timedelta(dt: datetime, delta: timedelta) -> datetime:
    out = _as_utc_naive(dt) - delta
    return out.replace(tzinfo=timezone.utc) if dt.tzinfo else out


def add_timedelta(dt: datetime, delta: timedelta) -> datetime:
    out = _as_utc_naive(dt) + delta
    return out.replace(tzinfo=timezone.utc) if dt.tzinfo else out



def dt_param(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")

def parse_cli_datetime(s: str | None) -> datetime | None:
    """Parse ISO-8601 CLI bound; empty string → None."""
    if s is None:
        return None
    v = s.strip()
    if not v:
        return None
    if v.endswith("Z"):
        v = v[:-1] + "+00:00"
    return datetime.fromisoformat(v)


def parse_csv_list(raw: str) -> list[str]:
    return [part.strip() for part in raw.split(",") if part.strip()]


def ms_to_ch_datetime(ms: int) -> datetime:
    return datetime.fromtimestamp(ms * MILLISECONDS_TO_SECONDS, tz=timezone.utc).replace(tzinfo=None)


def iso_range_utc(min_ms: int | None, max_ms: int | None) -> tuple[str | None, str | None]:
    if min_ms is None or max_ms is None:
        return None, None
    start = datetime.fromtimestamp(min_ms * MILLISECONDS_TO_SECONDS, tz=timezone.utc)
    end = datetime.fromtimestamp(max_ms * MILLISECONDS_TO_SECONDS, tz=timezone.utc)
    return (
        start.isoformat().replace("+00:00", "Z"),
        end.isoformat().replace("+00:00", "Z"),
    )

def _parse_ts_ms(raw: bytes) -> int:
    try:
        return int(raw)
    except ValueError:
        return int(float(raw))

def parse_start_ms(s: str | None) -> int | None:
    """Inclusive lower bound on CSV trade timestamp (ms UTC)."""
    if s is None:
        return None
    v = s.strip()
    if not v:
        return None
    if v.endswith("Z"):
        v = v[:-1] + "+00:00"
    dt = datetime.fromisoformat(v)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp() * 1000)


# ---------------------------------------------------------------------------
# Calendar date ranges / raw-history filename coverage
# ---------------------------------------------------------------------------


def as_utc_date(value: str | date | datetime) -> date:
    """Coerce CLI / datetime bound to a UTC calendar date."""
    if isinstance(value, datetime):
        aware = ensure_aware_utc(value)
        assert aware is not None
        return aware.date()
    if isinstance(value, date):
        return value
    dt = parse_cli_datetime(value)
    if dt is None:
        raise ValueError(f"empty datetime bound: {value!r}")
    aware = ensure_aware_utc(dt)
    assert aware is not None
    return aware.date()


def dates_in_month(year: int, month: int) -> list[date]:
    """All calendar days in ``YYYY-MM`` (``calendar.monthrange`` handles leap Feb)."""
    if not 1 <= month <= 12:
        raise ValueError(f"month must be 1..12, got {month}")
    _, last_day = calendar.monthrange(year, month)
    return [date(year, month, day) for day in range(1, last_day + 1)]


def dates_in_year(year: int) -> list[date]:
    """Full year day list (leap-safe via ``date`` + ``timedelta``).

    Equivalent to walking ``calendar.Calendar.itermonthdates`` and keeping only
    days with ``d.year == year`` (without week-padding duplicates).
    """
    return date_range(date(year, 1, 1), date(year + 1, 1, 1))


def iter_dates(start: date, end: date) -> Iterator[date]:
    """Half-open calendar day iterator ``[start, end)`` (leap-safe ``timedelta``)."""
    if end < start:
        raise ValueError(f"end {end.isoformat()} is before start {start.isoformat()}")
    cur = start
    one = timedelta(days=1)
    while cur < end:
        yield cur
        cur += one


def date_range(start: date, end: date) -> list[date]:
    """Materialize half-open ``[start, end)`` day list."""
    return list(iter_dates(start, end))


def parse_filename_coverage(path: str | Path) -> FilenameCoverage | None:
    """Parse raw-history coverage from a filename (name only)."""
    name = Path(path).name

    m = _RAW_OB_DAY_RE.fullmatch(name)
    if m:
        d = date(int(m["y"]), int(m["m"]), int(m["d"]))
        return FilenameCoverage(
            start=d,
            end=d + timedelta(days=1),
            granularity="day",
            symbol=m["symbol"],
            kind="ob",
        )

    m = _RAW_PT_DAY_RE.fullmatch(name)
    if m:
        d = date(int(m["y"]), int(m["m"]), int(m["d"]))
        return FilenameCoverage(
            start=d,
            end=d + timedelta(days=1),
            granularity="day",
            symbol=m["symbol"],
            kind="pt",
        )

    m = _RAW_PT_MONTH_RE.fullmatch(name)
    if m:
        year, month = int(m["y"]), int(m["m"])
        start = date(year, month, 1)
        if month == 12:
            end = date(year + 1, 1, 1)
        else:
            end = date(year, month + 1, 1)
        return FilenameCoverage(
            start=start,
            end=end,
            granularity="month",
            symbol=m["symbol"],
            kind="pt",
        )

    return None


def dates_covered_by_filename(path: str | Path) -> list[date]:
    """Expand a raw-history filename into the calendar days it covers."""
    cov = parse_filename_coverage(path)
    if cov is None:
        raise ValueError(f"unrecognized raw-history filename: {Path(path).name!r}")
    return cov.days()


def available_dates_from_filenames(
    paths: Iterable[str | Path],
    *,
    symbol: str | None = None,
    kind: RawSourceKind | None = None,
) -> set[date]:
    """Union of calendar days covered by raw-history filenames (name only)."""
    want_symbol = symbol.upper() if symbol else None
    out: set[date] = set()
    for path in paths:
        cov = parse_filename_coverage(path)
        if cov is None:
            continue
        if want_symbol is not None and cov.symbol.upper() != want_symbol:
            continue
        if kind is not None and cov.kind != kind:
            continue
        out.update(iter_dates(cov.start, cov.end))
    return out


def missing_dates(
    requested: Iterable[date],
    available: Iterable[date],
) -> list[date]:
    """Sorted days present in ``requested`` but absent from ``available``."""
    have = available if isinstance(available, set) else set(available)
    return sorted(d for d in requested if d not in have)


def dates_spanned_by_closed_interval(
    start: str | date | datetime,
    end: str | date | datetime,
) -> list[date]:
    """Calendar days touched by an inclusive ``[start, end]`` datetime range.

    Matches ``chunks_instances.chunk_start`` / ``chunk_end`` semantics (end is
    inclusive, often ``next_start - 1s``).
    """
    start_d = as_utc_date(start)
    end_d = as_utc_date(end)
    if end_d < start_d:
        raise ValueError(
            f"interval end {end_d.isoformat()} is before start {start_d.isoformat()}"
        )
    return date_range(start_d, end_d + timedelta(days=1))


def union_closed_interval_dates(
    intervals: Iterable[tuple[str | date | datetime, str | date | datetime]],
) -> list[date]:
    """Sorted unique calendar days covered by any inclusive interval."""
    out: set[date] = set()
    for start, end in intervals:
        out.update(dates_spanned_by_closed_interval(start, end))
    return sorted(out)


def missing_calendar_dates(
    available: Iterable[date],
    start: date,
    end: date,
) -> list[date]:
    """Days in half-open ``[start, end)`` absent from ``available``."""
    return missing_dates(iter_dates(start, end), available)


def build_requested_dates(
    start: str | date | datetime | None,
    end: str | date | datetime | None,
    *,
    available: Iterable[date] | None = None,
) -> list[date]:
    """Build the requested calendar-day list from CLI ``--start`` / ``--end``.

    Semantics match ``cli_helpers``: ``start`` inclusive, ``end`` exclusive.

    * Both bounds set → full calendar list for ``[start, end)`` (leap-safe).
    * Only ``--start`` → ``[start, max(available)+1 day)``; require contiguous
      coverage in ``available`` (no gaps).
    * Only ``--end`` → ``[min(available), end)``; require contiguous coverage.
    * Neither bound → error (at least one of ``--start`` / ``--end`` is required).
    """
    start_d = as_utc_date(start) if start is not None and str(start).strip() != "" else None
    end_d = as_utc_date(end) if end is not None and str(end).strip() != "" else None

    if start_d is not None and end_d is not None:
        if start_d >= end_d:
            raise ValueError(
                f"--start ({start_d.isoformat()}) must be < --end "
                f"({end_d.isoformat()}; end is exclusive)"
            )
        return date_range(start_d, end_d)

    if available is None:
        raise ValueError(
            "available dates from filenames are required when only one of "
            "--start / --end is set"
        )
    have = available if isinstance(available, set) else set(available)
    if not have:
        raise ValueError("available dates are empty; cannot infer missing bound")

    if start_d is not None:
        end_d = max(have) + timedelta(days=1)
        if start_d >= end_d:
            raise ValueError(
                f"--start ({start_d.isoformat()}) is after last available date "
                f"({max(have).isoformat()})"
            )
    elif end_d is not None:
        start_d = min(have)
        if start_d >= end_d:
            raise ValueError(
                f"--end ({end_d.isoformat()}) is not after first available date "
                f"({start_d.isoformat()})"
            )
    else:
        raise ValueError("pass --start and/or --end")

    missing = missing_calendar_dates(have, start_d, end_d)
    if missing:
        preview = ", ".join(d.isoformat() for d in missing[:5])
        more = f" (+{len(missing) - 5} more)" if len(missing) > 5 else ""
        raise ValueError(
            f"gaps in available raw-history dates within "
            f"[{start_d.isoformat()}, {end_d.isoformat()}): {preview}{more}"
        )
    return date_range(start_d, end_d)
