from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class Variation:
    """One filled-template instance: suffix + context patch."""

    suffix: str
    patch: Mapping[str, Any]
    description: str | None = None
