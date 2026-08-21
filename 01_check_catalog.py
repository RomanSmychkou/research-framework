"""Stage 01: certify active declarations and verify catalog registration.

Prints hashes separately per compute adapter; Polars also shows expr repr.
"""

from __future__ import annotations

from pathlib import Path

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from active_declarations.shared.catalog import (  # noqa: E402
    EXPRESSIONS_CATALOG,
    certified_expressions,
)
from domain import ComputeLayer, Role  # noqa: E402
from src.quant_system.unified_hasher import UnifiedHasher  # noqa: E402


def _print_adapter_expressions(layer: ComputeLayer) -> None:
    by_role = EXPRESSIONS_CATALOG[layer]
    total = sum(len(items) for items in by_role.values())
    print(f"\n  [{layer.value}] total={total}")
    for role in (Role.FEATURE, Role.TARGET):
        items = by_role[role]
        print(f"\n    {role.value}: {len(items)}")
        for entity in items:
            print(f"      - hash={UnifiedHasher.hash_filled_expression(entity)}")
            if layer is ComputeLayer.POLARS:
                print(f"        expr={entity.compile()!r}")


def main() -> None:
    features = certified_expressions[ComputeLayer.CLICKHOUSE][Role.FEATURE]
    targets = certified_expressions[ComputeLayer.CLICKHOUSE][Role.TARGET]
    catalog_features = EXPRESSIONS_CATALOG[ComputeLayer.CLICKHOUSE][Role.FEATURE]
    catalog_targets = EXPRESSIONS_CATALOG[ComputeLayer.CLICKHOUSE][Role.TARGET]
    if not features and not targets:
        raise SystemExit("certified_expressions is empty")
    if len(features) != len(catalog_features):
        raise SystemExit(
            "FEATURE certification count mismatch: "
            f"certified={len(features)} declarations={len(catalog_features)}"
        )
    if len(targets) != len(catalog_targets):
        raise SystemExit(
            "TARGET certification count mismatch: "
            f"certified={len(targets)} declarations={len(catalog_targets)}"
        )

    print("\nCertified successfully")
    print(
        f"  ClickHouse ledger: features={len(features)} targets={len(targets)}"
    )

    print("\nComposed expressions by adapter")
    for layer in EXPRESSIONS_CATALOG:
        _print_adapter_expressions(layer)

    print("\n")


if __name__ == "__main__":
    main()
