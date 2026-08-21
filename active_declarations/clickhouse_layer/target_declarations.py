"""Filled target declarations based on expression types."""

from __future__ import annotations

from active_declarations.shared.common import (
    SHARED_CONTEXT,
    TARGET_DEFAULTS,
    fill_variations,
    merge_context,
)
from active_declarations.shared.variation import Variation
from domain import (
    ComputeLayer,
    FilledExpression,
    RelativeTemporalBounds,
    SQLExpression,
    TemporalRange,
    UnfilledExpression,
    parse_formattable_str_context,
)

FORWARD_PRICE_DELTA_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        last_value(toFloat64(t.{price_column})) OVER w_fwd - toFloat64(t.{price_column})
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w_fwd AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.leading_bounds.start_ms} FOLLOWING
        AND {temporal_bounds.leading_bounds.end_ms} FOLLOWING
)
"""
)
FORWARD_PRICE_DELTA_TEMPLATE = UnfilledExpression(
    unfilled_function=FORWARD_PRICE_DELTA_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        FORWARD_PRICE_DELTA_SQL
    ),
)

FORWARD_PRICE_RETURN_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        (
            last_value(toFloat64(t.{price_column})) OVER w_fwd - toFloat64(t.{price_column})
        ) / toFloat64(t.{price_column})
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w_fwd AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.leading_bounds.start_ms} FOLLOWING
        AND {temporal_bounds.leading_bounds.end_ms} FOLLOWING
)
"""
)
FORWARD_PRICE_RETURN_TEMPLATE = UnfilledExpression(
    unfilled_function=FORWARD_PRICE_RETURN_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        FORWARD_PRICE_RETURN_SQL
    ),
)

FORWARD_LOG_RETURN_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        log(last_value(toFloat64(t.{price_column})) OVER w_fwd)
        - log(toFloat64(t.{price_column}))
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w_fwd AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.leading_bounds.start_ms} FOLLOWING
        AND {temporal_bounds.leading_bounds.end_ms} FOLLOWING
)
"""
)
FORWARD_LOG_RETURN_TEMPLATE = UnfilledExpression(
    unfilled_function=FORWARD_LOG_RETURN_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        FORWARD_LOG_RETURN_SQL
    ),
)

FORWARD_SELL_RISE_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        (
            maxIf(toFloat64(t.{price_column}), t.{side_column} = 'sell') OVER w_fwd
            - toFloat64(t.{price_column})
        ) / toFloat64(t.{price_column})
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w_fwd AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.leading_bounds.start_ms} FOLLOWING
        AND {temporal_bounds.leading_bounds.end_ms} FOLLOWING
)
"""
)
FORWARD_SELL_RISE_TEMPLATE = UnfilledExpression(
    unfilled_function=FORWARD_SELL_RISE_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        FORWARD_SELL_RISE_SQL
    ),
)

TARGET_FORWARD_PRICE_DELTA = fill_variations(
    FORWARD_PRICE_DELTA_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, TARGET_DEFAULTS),
    variations=(
        Variation(
            "80s",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=80_000),
                )
            },
        ),
        Variation(
            "4m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=240_000),
                )
            },
        ),
    ),
)

TARGET_FORWARD_PRICE_RETURN = fill_variations(
    FORWARD_PRICE_RETURN_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, TARGET_DEFAULTS),
    variations=(
        Variation(
            "2m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=120_000),
                )
            },
        ),
    ),
)

TARGET_FORWARD_LOG_RETURN = fill_variations(
    FORWARD_LOG_RETURN_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, TARGET_DEFAULTS),
    variations=(
        Variation(
            "2m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=120_000),
                )
            },
        ),
    ),
)

TARGET_FORWARD_SELL_RISE = fill_variations(
    FORWARD_SELL_RISE_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, TARGET_DEFAULTS),
    variations=(
        Variation(
            "4s",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=4_000),
                )
            },
        ),
        Variation(
            "10s",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=10_000),
                )
            },
        ),
    ),
)

TARGET_DECLARATIONS: tuple[FilledExpression, ...] = (
    # *TARGET_FORWARD_PRICE_DELTA,
    *TARGET_FORWARD_PRICE_RETURN,
    *TARGET_FORWARD_LOG_RETURN,
    # *TARGET_FORWARD_SELL_RISE,
)
