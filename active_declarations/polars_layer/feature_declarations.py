"""Simple Polars feature declarations."""

from __future__ import annotations

import polars as pl

from active_declarations.shared.common import (
    CAUSAL_DEFAULTS,
    COMMON_REQUIRED_PARAM_PATHS,
    SHARED_CONTEXT,
    fill_variations,
    merge_context,
)
from active_declarations.shared.variation import Variation
from domain import (
    ComputeLayer,
    FilledExpression,
    RelativeTemporalBounds,
    TemporalRange,
    UnfilledExpression,
)


def _lookback_window(
    temporal_bounds: RelativeTemporalBounds,
) -> tuple[pl.Expr, str]:
    bounds = temporal_bounds.lagging_bounds
    window_ms = bounds.end_ms - bounds.start_ms
    if window_ms <= 0:
        raise ValueError("Causal Polars window must have end_ms greater than start_ms")
    # Shifting the time key makes the rolling interval exactly
    # (t - end_ms, t - start_ms); ``closed='none'`` excludes both boundaries.
    by = pl.col("exchange_ts") - pl.duration(milliseconds=bounds.start_ms)
    return by, f"{window_ms}ms"


def rolling_price_mean(
    *,
    price_column: str,
    temporal_bounds: RelativeTemporalBounds,
    **_: object,
) -> pl.Expr:
    """Mean price over the causal time window, excluding the current row."""
    by, window_size = _lookback_window(temporal_bounds)
    return (
        pl.col(price_column)
        .rolling_mean_by(
            by=by,
            window_size=window_size,
            closed="none",
        )
        .alias("feature_value")
    )


def rolling_trade_count(
    *,
    side_column: str,
    temporal_bounds: RelativeTemporalBounds,
    side_value: str,
    **_: object,
) -> pl.Expr:
    """Count trades of one side over the causal time window."""
    by, window_size = _lookback_window(temporal_bounds)
    return (
        pl.when(pl.col(side_column) == side_value)
        .then(1)
        .otherwise(0)
        .rolling_sum_by(
            by=by,
            window_size=window_size,
            closed="none",
        )
        .cast(pl.Float64)
        .alias("feature_value")
    )


ROLLING_PRICE_MEAN_TEMPLATE = UnfilledExpression(
    unfilled_function=rolling_price_mean,
    required_params=COMMON_REQUIRED_PARAM_PATHS | {("temporal_bounds",)},
    compute_layer=ComputeLayer.POLARS,
)

ROLLING_TRADE_COUNT_TEMPLATE = UnfilledExpression(
    unfilled_function=rolling_trade_count,
    required_params=COMMON_REQUIRED_PARAM_PATHS
    | {("temporal_bounds",), ("side_value",)},
    compute_layer=ComputeLayer.POLARS,
)


def _causal_variation(suffix: str, window_ms: int, **patch: object) -> Variation:
    return Variation(
        suffix,
        {
            "temporal_bounds": RelativeTemporalBounds(
                lagging_bounds=TemporalRange(start_ms=1, end_ms=window_ms),
                leading_bounds=TemporalRange(start_ms=0, end_ms=0),
            ),
            **patch,
        },
    )


FEATURE_ROLLING_PRICE_MEAN = fill_variations(
    ROLLING_PRICE_MEAN_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(_causal_variation("5m", 300_000), _causal_variation("15m", 900_000)),
)

FEATURE_ROLLING_TRADE_COUNT = fill_variations(
    ROLLING_TRADE_COUNT_TEMPLATE,
    base=merge_context(SHARED_CONTEXT, CAUSAL_DEFAULTS),
    variations=(
        _causal_variation("buy_5m", 300_000, side_value="buy"),
        _causal_variation("sell_5m", 300_000, side_value="sell"),
    ),
)

FEATURE_DECLARATIONS: tuple[FilledExpression, ...] = (
    *FEATURE_ROLLING_PRICE_MEAN,
    *FEATURE_ROLLING_TRADE_COUNT,
)
