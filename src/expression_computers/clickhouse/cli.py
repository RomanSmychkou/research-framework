from __future__ import annotations

import argparse

from active_declarations import certified_expressions
from domain import ComputeLayer, FilledExpression, Materialized, Role
from expression_computers.clickhouse.config import (
    CHUNK_TYPE_CHOICES,
    COMPUTABLE_ROLES,
    ComputeConfig,
    default_clickhouse_client,
)
from expression_computers.shared.parse_utils import (
    require_certified_expressions,
)
from quant_system import quant_env
from quant_system.quant_env import current_git_hash
from storages.postgresql.client import build_postgresql_client


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Compute entities (features and/or targets) from certified "
            "active declarations on the union of trimmed chunk horizons, "
            "and write to entities_kv."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--symbol",
        default=quant_env.QUANT_SYMBOL,
        help="Instrument symbol (or set QUANT_SYMBOL in .env).",
    )
    parser.add_argument(
        "--chunk-types",
        nargs="+",
        choices=CHUNK_TYPE_CHOICES,
        default=["train"],
        metavar="TYPE",
        help=(
            "Chunk subtypes whose trimmed horizons form the compute cover "
            f"({', '.join(CHUNK_TYPE_CHOICES)}; combinations allowed)."
        ),
    )
    parser.add_argument(
        "--replace-range",
        action=argparse.BooleanOptionalAction,
        default=quant_env.STAGE01_REPLACE_RANGE,
        help=(
            "ALTER DELETE entities_kv for this symbol before insert; scoped to "
            "each merged trimmed window. Requires ALTER DELETE grant on entities_kv."
        ),
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Minimal stdout.",
    )
    parser.add_argument(
        "--max-rows-batch",
        type=int,
        default=10_000_000,
        help=(
            "Max source rows per compute batch. "
            "When set, splits each compute window into multiple time windows "
            "for INSERT SELECT."
        ),
    )
    return parser.parse_args()


def build_compute_config(args: argparse.Namespace) -> ComputeConfig:
    if args.max_rows_batch is not None and args.max_rows_batch <= 0:
        raise SystemExit("--max-rows-batch must be positive")

    chunk_types = tuple(dict.fromkeys(str(value) for value in args.chunk_types))
    if not chunk_types:
        raise SystemExit("--chunk-types must select at least one subtype")

    layer_catalog = certified_expressions[ComputeLayer.CLICKHOUSE]
    selected_roles = [
        role for role in COMPUTABLE_ROLES if layer_catalog.get(role)
    ]
    selected_payloads: list[
        tuple[Role, tuple[Materialized[FilledExpression], ...]]
    ] = []
    for role in selected_roles:
        expressions = require_certified_expressions(
            layer_catalog.get(role, []),
            allowed_roles=(role,),
        )
        if not expressions:
            raise SystemExit(
                f"No {role.value} expressions in certified_expressions"
            )
        selected_payloads.append((role, tuple(expressions)))

    return ComputeConfig(
        client=default_clickhouse_client(),
        pg_client=build_postgresql_client(),
        pg_database=quant_env.POSTGRES_SCHEMA,
        symbol=str(args.symbol or "BTCUSDT"),
        chunk_types=chunk_types,
        kv_database=quant_env.CLICKHOUSE_DATABASE,
        max_rows_batch=args.max_rows_batch,
        replace_range=bool(args.replace_range),
        quiet=bool(args.quiet),
        run_git_hash=current_git_hash(),
        selected_payloads=tuple(selected_payloads),
    )
