from __future__ import annotations

from domain import FilledExpression, TemporalRange


def bounds_intersect(first_bounds: TemporalRange, second_bounds: TemporalRange) -> bool:
    """Return whether two lagging or two leading temporal ranges intersect."""
    # Adjacent ranges, such as (a, b) and (b, c), do not intersect.
    # TemporalRange.__post_init__ validates that each range has start <= end.

    return (
        first_bounds.start_ms < second_bounds.end_ms
        and second_bounds.start_ms < first_bounds.end_ms
    )


def expressions_intersect(first_expression: FilledExpression, second_expression: FilledExpression) -> bool:
    """Return whether the temporal ranges of two expressions intersect."""
    # Empty ranges are excluded by expression.temporal_classification.

    lagging_bounds_intersect = (
        not first_expression.temporal_bounds.lagging_bounds.is_empty()
        and not second_expression.temporal_bounds.lagging_bounds.is_empty()
        and bounds_intersect(
            first_expression.temporal_bounds.lagging_bounds,
            second_expression.temporal_bounds.lagging_bounds,
        )
    )
    leading_bounds_intersect = (
        not first_expression.temporal_bounds.leading_bounds.is_empty()
        and not second_expression.temporal_bounds.leading_bounds.is_empty()
        and bounds_intersect(
            first_expression.temporal_bounds.leading_bounds,
            second_expression.temporal_bounds.leading_bounds,
        )
    )

    return lagging_bounds_intersect or leading_bounds_intersect


def resolve_bounds_pair_horizons(
    bounds_pair: tuple[
        tuple[TemporalRange, TemporalRange],
        tuple[TemporalRange, TemporalRange],
    ],
) -> tuple[int, int]:
    feature_bounds, target_bounds = bounds_pair
    feature_lookback, feature_lookforward = feature_bounds
    target_lookback, target_lookforward = target_bounds
    max_lookback_ms = max(feature_lookback.end_ms, target_lookback.end_ms)
    max_lookforward_ms = max(feature_lookforward.end_ms, target_lookforward.end_ms)
    return max_lookback_ms, max_lookforward_ms
