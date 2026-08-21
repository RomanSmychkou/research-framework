"""Shared helpers for building active FilledExpression declarations."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from active_declarations.shared.variation import Variation
from domain import (
    FilledExpression,
    RelativeTemporalBounds,
    Role,
    TemporalRange,
    UnfilledExpression,
)

COMMON_SOURCE_KEYS = (
    "table_name",
    "where_clause",
    "price_column",
    "quantity_column",
    "side_column",
)

TEMPORAL_BOUNDS_KEYS = ("temporal_bounds",)
COMMON_REQUIRED_PARAM_PATHS: frozenset[tuple[str, ...]] = frozenset(
    (key,) for key in COMMON_SOURCE_KEYS
)
TEMPORAL_REQUIRED_PARAM_PATHS: frozenset[tuple[str, ...]] = frozenset(
    {
        ("temporal_bounds",),
        ("temporal_bounds", "lagging_bounds"),
        ("temporal_bounds", "lagging_bounds", "start_ms"),
        ("temporal_bounds", "lagging_bounds", "end_ms"),
        ("temporal_bounds", "leading_bounds"),
        ("temporal_bounds", "leading_bounds", "start_ms"),
        ("temporal_bounds", "leading_bounds", "end_ms"),
    }
)

SHARED_CONTEXT: dict[str, Any] = {
    "table_name": "crypto_db.spot_trades",
    "where_clause": "symbol = 'BTCUSDT'",
    "price_column": "price",
    "quantity_column": "quantity",
    "side_column": "side",
}

CAUSAL_DEFAULTS: dict[str, Any] = {
    "temporal_bounds": RelativeTemporalBounds(
        lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
        leading_bounds=TemporalRange(start_ms=0, end_ms=0),
    ),
    "parents": (),
    "role": Role.FEATURE,
}

TARGET_DEFAULTS: dict[str, Any] = {
    "temporal_bounds": RelativeTemporalBounds(
        lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
        leading_bounds=TemporalRange(start_ms=0, end_ms=80_000),
    ),
    "parents": (),
    "role": Role.TARGET,
}


def merge_context(*layers: Mapping[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for layer in layers:
        merged.update(layer)
    return merged


def fill_variations(
    unfilled_expression: UnfilledExpression,
    *,
    base: Mapping[str, Any],
    variations: Sequence[Variation],
    parents: Sequence[FilledExpression] = (),
) -> list[FilledExpression]:
    """Build filled expressions: one per variation, context = base + patch."""
    filled: list[FilledExpression] = []
    for variation in variations:
        context = merge_context(base, variation.patch)
        context["parents"] = tuple(parents)
        filled.append(
            FilledExpression(
                unfilled_expression=unfilled_expression,
                expression_context=context,
            )
        )
    return filled
