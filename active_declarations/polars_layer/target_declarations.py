"""Simple Polars target declarations."""

from __future__ import annotations

import polars as pl

from active_declarations.shared.common import (
    COMMON_REQUIRED_PARAM_PATHS,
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
    TemporalRange,
    UnfilledExpression,
)


def forward_price_return(
    *,
    price_column: str,
    temporal_bounds: RelativeTemporalBounds,
    **_: object,
) -> pl.Expr:
    """Return the next observed price change, labelled within the horizon."""
    horizon_ms = temporal_bounds.leading_bounds.end_ms
    start_ms = temporal_bounds.leading_bounds.start_ms
    future_ts = pl.col("exchange_ts").shift(-1)
    current_ts = pl.col("exchange_ts")
    return (
        (pl.col(price_column).shift(-1) / pl.col(price_column) - 1.0)
        .filter(
            (future_ts > current_ts + pl.duration(milliseconds=start_ms))
            & (future_ts < current_ts + pl.duration(milliseconds=horizon_ms))
        )
        .alias("feature_value")
    )


FORWARD_PRICE_RETURN_TEMPLATE = UnfilledExpression(
    unfilled_function=forward_price_return,
    required_params=COMMON_REQUIRED_PARAM_PATHS
    | {("temporal_bounds",)},
    compute_layer=ComputeLayer.POLARS,
)

TARGET_FORWARD_PRICE_RETURN = fill_variations(
    FORWARD_PRICE_RETURN_TEMPLATE,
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

TARGET_DECLARATIONS: tuple[FilledExpression, ...] = (*TARGET_FORWARD_PRICE_RETURN,)
