"""Filled feature declarations based on expression types."""

from __future__ import annotations

from active_declarations.shared.common import (
    CAUSAL_DEFAULTS,
    SHARED_CONTEXT,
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

from .target_declarations import TARGET_DECLARATIONS

FIRST_LAST_MOMENTUM_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        last_value(toFloat64(t.{price_column})) OVER w
        - first_value(toFloat64(t.{price_column})) OVER w
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.lagging_bounds.end_ms} PRECEDING
        AND {temporal_bounds.lagging_bounds.start_ms} PRECEDING
)
""",
)
FIRST_LAST_MOMENTUM_TEMPLATE = UnfilledExpression(
    unfilled_function=FIRST_LAST_MOMENTUM_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        FIRST_LAST_MOMENTUM_SQL
    ),
)

ROLLING_TRADE_COUNT_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        countIf(t.{side_column} = '{side_value}') OVER w
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.lagging_bounds.end_ms} PRECEDING
        AND {temporal_bounds.lagging_bounds.start_ms} PRECEDING
)
""",
)
ROLLING_TRADE_COUNT_TEMPLATE = UnfilledExpression(
    unfilled_function=ROLLING_TRADE_COUNT_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        ROLLING_TRADE_COUNT_SQL
    ),
)

SIGNED_VOLUME_BALANCE_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        (
            sumIf(toFloat64(t.{quantity_column}), t.{side_column} = 'buy') OVER w
            - sumIf(toFloat64(t.{quantity_column}), t.{side_column} = 'sell') OVER w
        )
        / nullIf(
            sumIf(toFloat64(t.{quantity_column}), t.{side_column} = 'buy') OVER w
            + sumIf(toFloat64(t.{quantity_column}), t.{side_column} = 'sell') OVER w,
            0
        )
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.lagging_bounds.end_ms} PRECEDING
        AND {temporal_bounds.lagging_bounds.start_ms} PRECEDING
)
""",
)
SIGNED_VOLUME_BALANCE_TEMPLATE = UnfilledExpression(
    unfilled_function=SIGNED_VOLUME_BALANCE_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        SIGNED_VOLUME_BALANCE_SQL
    ),
)

ROLLING_VWAP_DELTA_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        toFloat64(t.{price_column})
        - (
            sum(toFloat64(t.{price_column}) * toFloat64(t.{quantity_column})) OVER w
            / nullIf(sum(toFloat64(t.{quantity_column})) OVER w, 0)
        )
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.lagging_bounds.end_ms} PRECEDING
        AND {temporal_bounds.lagging_bounds.start_ms} PRECEDING
)
""",
)
ROLLING_VWAP_DELTA_TEMPLATE = UnfilledExpression(
    unfilled_function=ROLLING_VWAP_DELTA_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        ROLLING_VWAP_DELTA_SQL
    ),
)

PRICE_ZSCORE_SQL = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(
        (
            toFloat64(t.{price_column}) - avg(toFloat64(t.{price_column})) OVER w
        )
        / nullIf(stddevPop(toFloat64(t.{price_column})) OVER w, 0)
    ) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
WINDOW w AS (
    ORDER BY toUnixTimestamp64Milli(t.exchange_ts)
    RANGE BETWEEN {temporal_bounds.lagging_bounds.end_ms} PRECEDING
        AND {temporal_bounds.lagging_bounds.start_ms} PRECEDING
)
""",
)
PRICE_ZSCORE_TEMPLATE = UnfilledExpression(
    unfilled_function=PRICE_ZSCORE_SQL,
    compute_layer=ComputeLayer.CLICKHOUSE,
    required_params=parse_formattable_str_context(
        PRICE_ZSCORE_SQL
    ),
)

FEATURE_FIRST_LAST_MOMENTUM = fill_variations(
    FIRST_LAST_MOMENTUM_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        Variation(
            "5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
        Variation(
            "15m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=900_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
    ),
)

FEATURE_ROLLING_TRADE_COUNT = fill_variations(
    ROLLING_TRADE_COUNT_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        Variation(
            "buy_5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                ),
                "side_value": "buy",
            },
        ),
        Variation(
            "sell_5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                ),
                "side_value": "sell",
            },
        ),
    ),
)

FEATURE_SIGNED_VOLUME_BALANCE = fill_variations(
    SIGNED_VOLUME_BALANCE_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        Variation(
            "5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
        Variation(
            "10m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=600_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
    ),
)

FEATURE_ROLLING_VWAP_DELTA = fill_variations(
    ROLLING_VWAP_DELTA_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        Variation(
            "5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
        Variation(
            "15m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=900_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
    ),
)

FEATURE_PRICE_ZSCORE = fill_variations(
    PRICE_ZSCORE_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        Variation(
            "5m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=300_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
        Variation(
            "30m",
            {
                "temporal_bounds": RelativeTemporalBounds(
                    lagging_bounds=TemporalRange(start_ms=1, end_ms=1_800_000),
                    leading_bounds=TemporalRange(start_ms=0, end_ms=0),
                )
            },
        ),
    ),
)

FEATURE_DECLARATIONS: tuple[FilledExpression, ...] = [
    # *FEATURE_FIRST_LAST_MOMENTUM,
    # *FEATURE_ROLLING_TRADE_COUNT,
    # *FEATURE_SIGNED_VOLUME_BALANCE,
    # *FEATURE_ROLLING_VWAP_DELTA,
    # *FEATURE_PRICE_ZSCORE,
]
# TODO: replace this temporary smoke-test declaration assembly with the final
# active feature catalog.
for target in TARGET_DECLARATIONS:
    FEATURE_DECLARATIONS.append(target.reverse_temporal())
