from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from quant_system.time_formatting import RawSourceKind

DEFAULT_OB_DIR = "data_storage/raw_history/spot_ob"
DEFAULT_PT_DIR = "data_storage/raw_history/spot_pt"
SOURCE_CHOICES = ("ob", "pt", "both")
CHUNK_SUBTYPE_CHOICES = ("train", "validation", "test")
ALL_CHUNK_SUBTYPES = CHUNK_SUBTYPE_CHOICES


@dataclass(frozen=True)
class SourceInventory:
    kind: RawSourceKind
    directory: Path
    files: tuple[Path, ...]
    available: frozenset[date]
    missing: tuple[date, ...]


@dataclass(frozen=True)
class LatestChunksMarking:
    result_hash: str
    created_at: datetime


@dataclass
class LazyPqExtractConfig:
    symbol: str
    ob_topics: tuple[int, ...]
    kinds: tuple[RawSourceKind, ...]
    check_subtypes: tuple[str, ...]
    extract_subtypes: tuple[str, ...]
    ob_dir: Path
    pt_dir: Path
    start: str | None
    end: str | None
    workers: int | None
    force: bool
    skip_extract: bool
    quiet: bool
    pg_client: Any = field(compare=False, hash=False, repr=False)
    database: str
