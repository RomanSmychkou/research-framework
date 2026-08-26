from __future__ import annotations

import re
import unittest
from pathlib import Path

from storages.clickhouse.client import build_clickhouse_client  # noqa: E402
from storages.clickhouse.io import _table_exists  # noqa: E402

_SCHEMA_SQL_PATH = (
    Path(__file__).resolve().parents[2]
    / "containers"
    / "clickhouse_db"
    / "clickhouse"
    / "docker-entrypoint-initdb.d"
    / "01-schema.sql"
)


def _split_sql_statements(sql_text: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(current).strip())
            current = []
    if current:
        statements.append("\n".join(current).strip())
    return statements


def _extract_create_table_statements(sql_text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for stmt in _split_sql_statements(sql_text):
        m = re.search(
            r"^CREATE TABLE IF NOT EXISTS\s+([a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)\s*\(",
            stmt,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not m:
            continue
        full_name = m.group(1)
        table_name = full_name.split(".", 1)[1]
        out[table_name] = stmt
    return out


def _rewrite_create_statement(stmt: str, source_db: str, target_db: str, table_name: str) -> str:
    def _strip_one_codec(sql: str) -> str:
        marker = re.search(r"\bCODEC\s*\(", sql, flags=re.IGNORECASE)
        if marker is None:
            return sql
        start = marker.start()
        idx = marker.end() - 1
        depth = 0
        while idx < len(sql):
            ch = sql[idx]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return sql[:start] + sql[idx + 1 :]
            idx += 1
        return sql

    rewritten = re.sub(
        rf"\bCREATE TABLE IF NOT EXISTS\s+{re.escape(source_db)}\.{re.escape(table_name)}\b",
        f"CREATE TABLE IF NOT EXISTS {target_db}.{table_name}",
        stmt,
        flags=re.IGNORECASE,
    )
    while re.search(r"\bCODEC\s*\(", rewritten, flags=re.IGNORECASE):
        rewritten = _strip_one_codec(rewritten)
    # Keep parser tolerant across CH versions for harmless trailing commas.
    rewritten = re.sub(r",\s*\)\s*ENGINE", "\n) ENGINE", rewritten, flags=re.IGNORECASE | re.DOTALL)
    return rewritten


def _load_columns(client: object, database: str, table: str) -> list[tuple[object, ...]]:
    sql = """
SELECT
    name,
    type,
    default_kind,
    default_expression
FROM system.columns
WHERE database = %(database)s
  AND table = %(table)s
ORDER BY position
"""
    rows = list(client.execute(sql, {"database": database, "table": table}))
    return [
        (
            str(name),
            str(col_type),
            str(default_kind or "").upper(),
            " ".join(str(default_expression or "").split()),
        )
        for name, col_type, default_kind, default_expression in rows
    ]


class TestChunksMarkerSchemaParityE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.client = build_clickhouse_client()
            cls.client.execute("SELECT 1")
        except Exception as exc:
            raise unittest.SkipTest(f"ClickHouse is unavailable for e2e tests: {exc}") from exc
        if not _SCHEMA_SQL_PATH.is_file():
            raise unittest.SkipTest(f"schema SQL is missing: {_SCHEMA_SQL_PATH}")
        cls.schema_sql = _SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        cls.create_stmts = _extract_create_table_statements(cls.schema_sql)
        cls.source_db = "crypto_db"
        cls.test_db = "e2e_chunks_marker_schema_parity"

    def setUp(self) -> None:
        self.client.execute("CREATE DATABASE IF NOT EXISTS e2e_chunks_marker_schema_parity")

    def tearDown(self) -> None:
        self.client.execute("DROP DATABASE IF EXISTS e2e_chunks_marker_schema_parity SYNC")

    def _create_table_from_schema(self, table_name: str) -> None:
        stmt = self.create_stmts[table_name]
        create_sql = _rewrite_create_statement(
            stmt=stmt,
            source_db=self.source_db,
            target_db=self.test_db,
            table_name=table_name,
        )
        self.client.execute(create_sql)

    def test_main_e2e_uses_temp_table_with_schema_from_init_sql(self) -> None:
        raise unittest.SkipTest(
            "chunk markup is persisted in PostgreSQL; this test still assumes ClickHouse tables"
        )

    def test_schema_of_all_tables_matches_real_database(self) -> None:
        missing_tables = [
            table_name
            for table_name in sorted(self.create_stmts.keys())
            if not _table_exists(self.client, self.source_db, table_name)
        ]
        self.assertFalse(
            missing_tables,
            f"Missing real tables declared in 01-schema.sql: {', '.join(missing_tables)}",
        )

        mismatches: list[str] = []
        for table_name in sorted(self.create_stmts.keys()):
            self._create_table_from_schema(table_name)
            expected = _load_columns(self.client, self.test_db, table_name)
            actual = _load_columns(self.client, self.source_db, table_name)
            if expected != actual:
                mismatches.append(table_name)

        self.assertFalse(
            mismatches,
            "Schema mismatch between 01-schema.sql and existing ClickHouse tables: "
            + ", ".join(mismatches),
        )


if __name__ == "__main__":
    unittest.main()
