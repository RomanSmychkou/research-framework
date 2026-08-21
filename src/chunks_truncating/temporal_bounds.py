from __future__ import annotations

from typing import Sequence

from domain import FilledExpression, Materialized, TemporalRange


def entity_temporal_bounds_key(
    entity: FilledExpression,
) -> tuple[TemporalRange, TemporalRange]:
    return (entity.lagging_bounds, entity.leading_bounds)


def collect_unique_temporal_bounds(
    certified_entities: Sequence[Materialized[FilledExpression]],
) -> set[tuple[TemporalRange, TemporalRange]]:
    return {
        entity_temporal_bounds_key(certified.entity)
        for certified in certified_entities
    }


def build_feature_target_bounds_pairs(
    feature_bounds: set[tuple[TemporalRange, TemporalRange]],
    target_bounds: set[tuple[TemporalRange, TemporalRange]],
) -> set[
    tuple[
        tuple[TemporalRange, TemporalRange],
        tuple[TemporalRange, TemporalRange],
    ]
]:
    return {
        (feature_key, target_key)
        for feature_key in feature_bounds
        for target_key in target_bounds
    }


def build_feature_target_templates_by_bounds(
    certified_features: Sequence[Materialized[FilledExpression]],
    certified_targets: Sequence[Materialized[FilledExpression]],
) -> dict[
    tuple[
        tuple[TemporalRange, TemporalRange],
        tuple[TemporalRange, TemporalRange],
    ],
    list[tuple[FilledExpression, FilledExpression]],
]:
    grouped: dict[
        tuple[
            tuple[TemporalRange, TemporalRange],
            tuple[TemporalRange, TemporalRange],
        ],
        list[tuple[FilledExpression, FilledExpression]],
    ] = {}
    for certified_feature in certified_features:
        feature = certified_feature.entity
        feature_bounds_key = entity_temporal_bounds_key(feature)
        for certified_target in certified_targets:
            target = certified_target.entity
            bounds_pair = (feature_bounds_key, entity_temporal_bounds_key(target))
            grouped.setdefault(bounds_pair, []).append((feature, target))  # type: ignore[arg-type]
    return grouped
