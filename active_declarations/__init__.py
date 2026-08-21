"""Compatibility exports for the active ClickHouse declarations."""

from active_declarations.clickhouse_layer import (
    EXPRESSIONS_CATALOG,
    FEATURE_DECLARATIONS,
    TARGET_DECLARATIONS,
    certified_expressions,
)
from domain import Role

__all__ = [
    "EXPRESSIONS_CATALOG",
    "FEATURE_DECLARATIONS",
    "TARGET_DECLARATIONS",
    "Role",
    "certified_expressions",
]
