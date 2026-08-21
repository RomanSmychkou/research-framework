from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ChunksTruncatingConfig:
    client: Any = field(compare=False, hash=False, repr=False)
    database: str
    symbol: str
    quiet: bool
    chunk_types: tuple[str, ...] = ("train",)
