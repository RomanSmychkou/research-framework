"""Certify active feature + target declarations into typed buckets."""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from active_declarations.clickhouse_layer.feature_declarations import (  # noqa: E402
    FEATURE_DECLARATIONS as CH_FEATURE_DECLARATIONS,
)
from active_declarations.clickhouse_layer.target_declarations import (  # noqa: E402
    TARGET_DECLARATIONS as CH_TARGET_DECLARATIONS,
)
from active_declarations.polars_layer.feature_declarations import (  # noqa: E402
    FEATURE_DECLARATIONS as POLARS_FEATURE_DECLARATIONS,
)
from active_declarations.polars_layer.target_declarations import (  # noqa: E402
    TARGET_DECLARATIONS as POLARS_TARGET_DECLARATIONS,
)
from domain import ComputeLayer, FilledExpression, Materialized, Role  # noqa: E402
from src.expressions.certifier import FilledExpressionCertifier  # noqa: E402
from src.expressions.ledger import EntityLedger  # noqa: E402
from storages.postgresql.client import build_postgresql_client  # noqa: E402

EXPRESSIONS_CATALOG: dict[ComputeLayer, dict[Role, tuple[FilledExpression, ...]]] = {
    ComputeLayer.CLICKHOUSE: {
        Role.FEATURE: tuple(CH_FEATURE_DECLARATIONS),
        Role.TARGET: tuple(CH_TARGET_DECLARATIONS),
    },
    ComputeLayer.POLARS: {
        Role.FEATURE: tuple(POLARS_FEATURE_DECLARATIONS),
        Role.TARGET: tuple(POLARS_TARGET_DECLARATIONS),
    },
}

_pg_client = build_postgresql_client()
_ledger = EntityLedger(pg_client=_pg_client)


def _certify_layer(
    expressions_by_role: dict[Role, tuple[FilledExpression, ...]],
) -> dict[Role, list[Materialized[FilledExpression]]]:
    flat = [expression for expressions in expressions_by_role.values() for expression in expressions]
    certified = FilledExpressionCertifier(
        ledger=_ledger,
        expressions_catalog=flat,
    ).certified()
    return {
        role: [item for item in certified if item.entity.role == role]
        for role in expressions_by_role
    }


certified_expressions: dict[
    ComputeLayer, dict[Role, list[Materialized[FilledExpression]]]
] = {
    layer: _certify_layer(expressions_by_role)
    for layer, expressions_by_role in EXPRESSIONS_CATALOG.items()
}
