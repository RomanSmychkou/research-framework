"""Eager certified filled-expression imports for stage 07."""

from __future__ import annotations

from active_declarations import certified_expressions
from domain import ComputeLayer, FilledExpression, Materialized, Role

CERTIFIED_FEATURES: list[Materialized[FilledExpression]] = certified_expressions[
    ComputeLayer.CLICKHOUSE
][Role.FEATURE]
CERTIFIED_TARGETS: list[Materialized[FilledExpression]] = certified_expressions[
    ComputeLayer.CLICKHOUSE
][Role.TARGET]
# CERTIFIED_METRICS: list[Materialized[FilledExpression]] = certified_expressions[
#     ComputeLayer.CLICKHOUSE
# ][Role.METRIC]
