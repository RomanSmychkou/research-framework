from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from clickhouse_driver import Client

from domain import FilledExpression, Materialized, Role
from storages.clickhouse.client import build_clickhouse_client

SOURCE_ROWS_WARN_RATIO = 0.95

COMPUTABLE_ROLES: tuple[Role, ...] = (
    Role.FEATURE,
    Role.TARGET,
)

CHUNK_TYPE_CHOICES = ("train", "validation", "test")


@dataclass(frozen=True)
class ComputeConfig:
    client: Client = field(compare=False, hash=False, repr=False)
    pg_client: Any = field(compare=False, hash=False, repr=False)
    pg_database: str
    symbol: str
    chunk_types: tuple[str, ...]
    kv_database: str
    max_rows_batch: int | None
    replace_range: bool
    quiet: bool
    run_git_hash: str
    selected_payloads: tuple[
        tuple[Role, tuple[Materialized[FilledExpression], ...]],
        ...,
    ] = field(compare=False, hash=False, repr=False)


def default_clickhouse_client() -> Client:
    return build_clickhouse_client()
