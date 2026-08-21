from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True)
class RequestedFile:
    """Raw source file plus optional datetime slice for extract."""

    path: Path
    need_slice: bool
    slice_start: datetime | None
    slice_end: datetime | None
    result_hash: str | None = None
    chunk_subtype: str | None = None
    chunk_hash: str | None = None

    def __post_init__(self) -> None:
        if not self.need_slice and (self.slice_start or self.slice_end):
            raise ValueError("slice_start and slice_end must be None if need_slice is False")
