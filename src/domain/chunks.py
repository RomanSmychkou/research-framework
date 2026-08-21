from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class TimeWindow:
    """Calendar/wall-clock interval with ``start`` and ``end``.

    Inclusivity is defined by the caller: chunk marker uses 1s-shifted
    closed ranges; expression-computer emit filters use half-open
    ``[start, end)``.
    """

    start: datetime
    end: datetime


@dataclass(frozen=True)
class RowCountTimeBatch:
    """Compute/insert slice: half-open ``[start, end)`` capped by source row count.

    Distinct from a pipeline chunk (``ChunkInstance`` / ``MarkedChunk``): this is
    an I/O unit so a ClickHouse query stays under ``max_rows_batch``.
    """

    index: int
    start: datetime
    end: datetime
    row_count: int
    is_last: bool

    @property
    def label(self) -> str:
        return f"row-batch {self.index + 1}"


@dataclass(frozen=True)
class ChunkInstance:
    chunk_hash: str
    chunk_type: str
    chunk_subtype: str
    chunk_start: datetime
    chunk_end: datetime
    chunk_description: str


@dataclass(frozen=True)
class MarkedChunk:
    """Pre-insert markup row from chunks_marker (not the persisted PG chunk)."""

    source_table: str
    chunk_start: datetime
    chunk_end: datetime
    chunk_type: str
    chunk_signature_hash: str


@dataclass(frozen=True)
class ProcessExecution:
    created_at: datetime
    symbol: str
    process_type: str
    process_hash: str
    config_hash: str
    result_hash: str
    git_hash: str


@dataclass(frozen=True)
class TrimmedChunk:
    """Chunk time window after applying purge/embargo trimming."""

    trimmed_start: datetime
    trimmed_end: datetime
    original_start: datetime
    original_end: datetime
    purge: timedelta
    embargo: timedelta
    extra_gap: timedelta

    @property
    def applied_truncate_type(self) -> tuple[str, ...]:
        """Return horizon types in the order used by the persisted audit row."""
        applied: list[str] = []
        if self.purge.total_seconds() > 0:
            applied.append("purge")
        if self.embargo.total_seconds() > 0:
            applied.append("embargo")
        return tuple(applied)

    @property
    def is_empty(self) -> bool:
        return self.trimmed_start >= self.trimmed_end

    def to_json(self) -> dict[str, object]:
        return {
            "trimmed_start": self.trimmed_start.isoformat(),
            "trimmed_end": self.trimmed_end.isoformat(),
            "original_start": self.original_start.isoformat(),
            "original_end": self.original_end.isoformat(),
            "purge_seconds": int(self.purge.total_seconds()),
            "embargo_seconds": int(self.embargo.total_seconds()),
            "buffer_gap_seconds": int(self.extra_gap.total_seconds()),
            "applied_truncate_type": self.applied_truncate_type,
            "is_empty": self.is_empty,
        }
