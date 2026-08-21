"""Catalog registration invariants for PostgreSQL EntityLedger.

Adapted from TestFeatureCatalogSyncTargets: catalog sync left ClickHouse
`entities_catalog` and now appends to PG `unfilled_expressions` /
`filled_expressions`. Placeholder schema defaults (zero hashes, empty
context, `unknown` git_hash) must not be persisted.
"""

from __future__ import annotations

import unittest
from unittest.mock import patch

from domain import (
    ComputeLayer,
    FilledExpression,
    RelativeTemporalBounds,
    Role,
    SQLExpression,
    TemporalRange,
    UnfilledExpression,
    parse_formattable_str_context,
)
from expressions.ledger import EntityLedger
from quant_system.quant_env import POSTGRES_SCHEMA
from quant_system.unified_hasher import UnifiedHasher

_ZERO_EXPR_HASH = "0" * 64
_ZERO_GIT_HASH = "0" * 40
_REAL_GIT_HASH = "a" * 40


def _target_expression() -> FilledExpression:
    sql = SQLExpression(
        """
SELECT
    t.exchange_ts AS exchange_ts,
    t.symbol AS symbol,
    toFloat64(t.{price_column}) AS feature_value
FROM {table_name} AS t
WHERE {where_clause}
"""
    )
    template = UnfilledExpression(
        unfilled_function=sql,
        compute_layer=ComputeLayer.CLICKHOUSE,
        required_params=parse_formattable_str_context(sql),
    )
    return FilledExpression(
        unfilled_expression=template,
        expression_context={
            "table_name": "crypto_db.spot_trades",
            "where_clause": "symbol = 'BTCUSDT'",
            "price_column": "price",
            "temporal_bounds": RelativeTemporalBounds(
                lagging_bounds=TemporalRange(start_ms=0, end_ms=0),
                leading_bounds=TemporalRange(start_ms=0, end_ms=80_000),
            ),
            "role": Role.TARGET,
        },
    )


class _FakePgClient:
    def __init__(
        self,
        *,
        existing_unfilled: list[dict[str, object]] | None = None,
        existing_filled: list[dict[str, object]] | None = None,
    ) -> None:
        self.unfilled_rows = list(existing_unfilled or [])
        self.filled_rows = list(existing_filled or [])
        self.last_insert_sql = ""

    def execute(self, sql: str, params=None):  # type: ignore[no-untyped-def]
        normalized = " ".join(sql.split())
        if f"FROM {POSTGRES_SCHEMA}.unfilled_expressions" in normalized and "count(*)" in normalized.lower():
            needle = str((params or {})["unfilled_expression_hash"])
            n = sum(
                1
                for row in self.unfilled_rows
                if str(row["unfilled_expression_hash"]) == needle
            )
            return [(n,)]
        if f"FROM {POSTGRES_SCHEMA}.filled_expressions" in normalized and "count(*)" in normalized.lower():
            needle = str((params or {})["filled_expression_hash"])
            n = sum(
                1
                for row in self.filled_rows
                if str(row["filled_expression_hash"]) == needle
            )
            return [(n,)]
        if normalized.startswith("INSERT INTO"):
            self.executemany(sql, [tuple(params)])
            return []
        raise AssertionError(f"Unexpected SQL in test fake client: {normalized}")

    def executemany(self, sql: str, rows: list[tuple[object, ...]]) -> None:
        normalized = " ".join(sql.split())
        self.last_insert_sql = normalized
        if f"INSERT INTO {POSTGRES_SCHEMA}.unfilled_expressions" in normalized:
            for row in rows:
                self.unfilled_rows.append(
                    {
                        "expression_function": row[0],
                        "required_context_keys": row[1],
                        "unfilled_expression_hash": row[2],
                        "git_hash": row[3],
                    }
                )
            return
        if f"INSERT INTO {POSTGRES_SCHEMA}.filled_expressions" in normalized:
            for row in rows:
                self.filled_rows.append(
                    {
                        "unfilled_expression_hash": row[0],
                        "parent_hashes": row[1],
                        "role": row[2],
                        "expression_context": row[3],
                        "filled_expression_hash": row[4],
                        "git_hash": row[5],
                    }
                )
            return
        raise AssertionError(f"Unexpected INSERT in test fake client: {normalized}")


class TestFeatureCatalogSyncTargets(unittest.TestCase):
    def test_sync_target_catalog_rows_do_not_use_schema_default_placeholders(self) -> None:
        target = _target_expression()
        client = _FakePgClient()
        with patch("expressions.ledger.current_git_hash", return_value=_REAL_GIT_HASH):
            EntityLedger(pg_client=client).register(target)

        self.assertEqual(len(client.unfilled_rows), 1)
        self.assertEqual(len(client.filled_rows), 1)
        unfilled = client.unfilled_rows[0]
        filled = client.filled_rows[0]
        expected_unfilled = UnifiedHasher.hash_unfilled_expression(target.unfilled_expression)
        expected_filled = UnifiedHasher.hash_filled_expression(target)

        self.assertEqual(filled["role"], Role.TARGET.value)
        self.assertEqual(str(unfilled["unfilled_expression_hash"]), expected_unfilled)
        self.assertEqual(str(filled["filled_expression_hash"]), expected_filled)
        self.assertNotEqual(str(unfilled["unfilled_expression_hash"]), _ZERO_EXPR_HASH)
        self.assertNotEqual(str(filled["filled_expression_hash"]), _ZERO_EXPR_HASH)
        self.assertNotEqual(str(unfilled["expression_function"]).strip(), "")
        self.assertNotEqual(str(filled["expression_context"]).strip(), "")
        self.assertNotEqual(str(filled["expression_context"]).strip(), "{}")
        self.assertEqual(str(unfilled["git_hash"]), _REAL_GIT_HASH)
        self.assertEqual(str(filled["git_hash"]), _REAL_GIT_HASH)
        self.assertNotEqual(str(filled["git_hash"]), "unknown")
        self.assertNotEqual(str(filled["git_hash"]), _ZERO_GIT_HASH)

    def test_sync_target_catalog_appends_new_version_when_placeholder_exists(self) -> None:
        target = _target_expression()
        placeholder_filled = {
            "unfilled_expression_hash": _ZERO_EXPR_HASH,
            "parent_hashes": [],
            "role": "target",
            "expression_context": "{}",
            "filled_expression_hash": _ZERO_EXPR_HASH,
            "git_hash": _ZERO_GIT_HASH,
        }
        client = _FakePgClient(existing_filled=[placeholder_filled])
        with patch("expressions.ledger.current_git_hash", return_value=_REAL_GIT_HASH):
            EntityLedger(pg_client=client).register(target)

        self.assertEqual(len(client.filled_rows), 2, "append-only should add a new row")
        inserted = client.filled_rows[-1]
        self.assertNotEqual(
            str(inserted["filled_expression_hash"]),
            str(placeholder_filled["filled_expression_hash"]),
            "must create new filled_expression_hash",
        )
        self.assertEqual(str(inserted["role"]), Role.TARGET.value)
        self.assertNotEqual(str(inserted["filled_expression_hash"]), _ZERO_EXPR_HASH)
        self.assertNotEqual(str(inserted["expression_context"]).strip(), "")
        self.assertNotEqual(str(inserted["expression_context"]).strip(), "{}")
        self.assertEqual(str(inserted["git_hash"]), _REAL_GIT_HASH)

    def test_sync_feature_catalog_materializes_git_hash(self) -> None:
        target = _target_expression()
        client = _FakePgClient()
        with patch("expressions.ledger.current_git_hash", return_value=_REAL_GIT_HASH):
            EntityLedger(pg_client=client).register(target)

        self.assertEqual(len(client.filled_rows), 1)
        self.assertIn("git_hash", client.last_insert_sql)
        self.assertEqual(str(client.unfilled_rows[0]["git_hash"]), _REAL_GIT_HASH)
        self.assertEqual(str(client.filled_rows[0]["git_hash"]), _REAL_GIT_HASH)

    def test_register_is_idempotent_for_the_same_hash(self) -> None:
        target = _target_expression()
        client = _FakePgClient()
        ledger = EntityLedger(pg_client=client)
        with patch("expressions.ledger.current_git_hash", return_value=_REAL_GIT_HASH):
            ledger.register(target)
            ledger.register(target)
        self.assertEqual(len(client.unfilled_rows), 1)
        self.assertEqual(len(client.filled_rows), 1)


if __name__ == "__main__":
    unittest.main()
