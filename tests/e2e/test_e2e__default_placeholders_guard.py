from __future__ import annotations

import re
import unittest

from storages.clickhouse.client import build_clickhouse_client

_DEFAULT_LITERAL_RE = re.compile(r"^-?\d+(?:\.\d+)?$")
_ZERO_HASH_RE = re.compile(r"^0{32,}$")


def _is_supported_placeholder_default(expr: str) -> bool:
    normalized = " ".join(expr.strip().split())
    lower = normalized.lower()
    if not normalized:
        return False
    # Runtime timestamps are expected defaults and are explicitly ignored.
    if "now()" in lower:
        return False
    if normalized.startswith("'") and normalized.endswith("'"):
        return True
    if lower in {"true", "false"}:
        return True
    return _DEFAULT_LITERAL_RE.fullmatch(normalized) is not None


def _unquote_sql_string_literal(expr: str) -> str | None:
    normalized = " ".join(expr.strip().split())
    if not (normalized.startswith("'") and normalized.endswith("'")):
        return None
    return normalized[1:-1]


def _is_guarded_placeholder_default(col_type: str, expr: str) -> bool:
    normalized = " ".join(expr.strip().split())
    lower = normalized.lower()
    if not normalized or "now()" in lower:
        return False
    literal_value = _unquote_sql_string_literal(normalized)
    if literal_value is None:
        return False
    if literal_value in {"", "{}", "unknown"}:
        return True
    if _ZERO_HASH_RE.fullmatch(literal_value):
        return True
    # Keep it adaptive for hash-like schema changes.
    if "fixedstring" in col_type.lower() and set(literal_value) == {"0"}:
        return True
    return False


def _load_tables(client: object, database: str) -> list[str]:
    rows = client.execute(
        """
SELECT name
FROM system.tables
WHERE database = %(database)s
ORDER BY name
""",
        {"database": database},
    )
    return [str(row[0]) for row in rows]


def _load_default_columns(
    client: object, database: str, table: str
) -> list[tuple[str, str, str]]:
    rows = client.execute(
        """
SELECT
    name,
    type,
    default_expression
FROM system.columns
WHERE database = %(database)s
  AND table = %(table)s
  AND upper(default_kind) = 'DEFAULT'
ORDER BY position
""",
        {"database": database, "table": table},
    )
    out: list[tuple[str, str, str]] = []
    for name, col_type, default_expression in rows:
        expr = " ".join(str(default_expression or "").split())
        if _is_supported_placeholder_default(expr):
            out.append((str(name), str(col_type), expr))
    return out


class TestDefaultPlaceholdersGuardE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.client = build_clickhouse_client()
            cls.client.execute("SELECT 1")
        except Exception as exc:
            raise unittest.SkipTest(f"ClickHouse is unavailable for e2e tests: {exc}") from exc
        cls.database = "crypto_db"

    def test_no_rows_are_fully_defaulted_by_placeholder_literals(self) -> None:
        violations: list[str] = []
        tables = _load_tables(self.client, self.database)
        for table in tables:
            default_columns = _load_default_columns(self.client, self.database, table)
            # Require >=2 literal-default columns to avoid noisy false positives.
            if len(default_columns) < 2:
                continue
            where_clause = " AND ".join(
                f"{col_name} = {default_expr}" for col_name, _col_type, default_expr in default_columns
            )
            probe_sql = f"""
SELECT 1
FROM {self.database}.{table}
WHERE {where_clause}
LIMIT 1
"""
            probe_rows = self.client.execute(probe_sql)
            if probe_rows:
                cols_preview = ", ".join(
                    f"{col}={expr}" for col, _t, expr in default_columns[:4]
                )
                if len(default_columns) > 4:
                    cols_preview += ", ..."
                violations.append(f"{table} ({cols_preview})")

        self.assertFalse(
            violations,
            "Detected rows where placeholder DEFAULT values leaked into real data: "
            + "; ".join(violations),
        )

    def test_no_placeholder_defaults_are_persisted_anywhere(self) -> None:
        # Schema-driven guard: adapts to DEFAULT changes and checks all tables.
        violations: list[str] = []
        tables = _load_tables(self.client, self.database)
        for table in tables:
            default_columns = _load_default_columns(self.client, self.database, table)
            for column_name, col_type, default_expr in default_columns:
                if not _is_guarded_placeholder_default(col_type, default_expr):
                    continue
                sql = f"""
SELECT count()
FROM {self.database}.{table}
WHERE {column_name} = {default_expr}
"""
                count = int(self.client.execute(sql)[0][0])
                if count > 0:
                    violations.append(
                        f"{table}.{column_name}={default_expr} rows={count}"
                    )

        self.assertFalse(
            violations,
            "Detected placeholder DEFAULT values persisted in data rows: "
            + "; ".join(violations),
        )


if __name__ == "__main__":
    unittest.main()
