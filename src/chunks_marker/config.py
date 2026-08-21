from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

ENTITIES_KV_TABLE = "entities_kv"  # TODO: move to environment configuration.
FEATURE_ENTITY_TYPE = "feature"  # TODO: move to environment configuration.


def feature_entity_filter_params() -> dict[str, str]:
    return {"feature_entity_type": FEATURE_ENTITY_TYPE}


@dataclass(frozen=True)
class MarkerConfig:
    client: Any = field(compare=False, hash=False, repr=False)
    data_client: Any = field(compare=False, hash=False, repr=False)
    database: str
    symbol: str
    start: datetime
    end: datetime
    tables_to_mark: tuple[str, ...]
    submit_ranges: bool
    n_chunks_united: int
    debug: bool
    manual_mode: bool
    manual_chunk_description: str
    show_manuals_history: int
    submit_without_features: bool = False
