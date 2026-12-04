"""Live PostgreSQL checks for the experiment-metadata graph.

Chunk markup, configs and runs live in PostgreSQL; primary and foreign keys
must make it impossible to record a run without its configuration or a filled
expression without its template. Every write here is rolled back.
"""

from __future__ import annotations

import unittest

import psycopg
from psycopg import errors

from quant_system import quant_env
from storages.postgresql.client import build_postgresql_client
from storages.postgresql.io import postgres_insert_rows

_MISSING_HASH = "f" * 64
_GIT_HASH = "a" * 40


class TestPostgresMetadataIntegrityE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.client = build_postgresql_client()
        except psycopg.OperationalError as exc:
            raise unittest.SkipTest(f"PostgreSQL is unavailable for e2e tests: {exc}") from exc
        cls.conn = cls.client._conn
        cls.schema = quant_env.POSTGRES_SCHEMA

    @classmethod
    def tearDownClass(cls) -> None:
        cls.client.disconnect()

    def tearDown(self) -> None:
        self.conn.rollback()

    def _execute(self, sql: str, params: tuple = ()) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []

    def test_chunk_markup_tables_live_in_postgres(self) -> None:
        rows = self._execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
            (self.schema,),
        )
        tables = {name for (name,) in rows}
        for required in ("chunks_instances", "process_configs", "process_executions"):
            self.assertIn(required, tables)

    def test_run_without_persisted_config_is_rejected(self) -> None:
        with self.assertRaises(errors.ForeignKeyViolation):
            self._execute(
                f"INSERT INTO {self.schema}.process_executions "
                "(created_at, symbol, process_type, process_hash, config_hash, result_hash, git_hash) "
                "VALUES (now(), 'BTCUSDT', 'chunk_marking', %s, %s, %s, %s)",
                (_MISSING_HASH, _MISSING_HASH, _MISSING_HASH, _GIT_HASH),
            )

    def test_filled_expression_without_template_is_rejected(self) -> None:
        with self.assertRaises(errors.ForeignKeyViolation):
            self._execute(
                f"INSERT INTO {self.schema}.filled_expressions "
                "(unfilled_expression_hash, role, expression_context, filled_expression_hash) "
                "VALUES (%s, 'feature', '{}', %s)",
                (_MISSING_HASH, "e" * 64),
            )

    def test_identical_config_is_stored_once(self) -> None:
        row = ("2025-08-21T00:00:00Z", "chunk_marking", "d" * 64, "{}", _GIT_HASH)
        columns = ("created_at", "process_type", "config_hash", "config_serialized", "git_hash")
        cursor_client = _CursorClient(self.conn)
        for _ in range(2):
            postgres_insert_rows(
                cursor_client,
                database=self.schema,
                table="process_configs",
                columns=columns,
                rows=[row],
                on_conflict_do_nothing=True,
            )
        count = self._execute(
            f"SELECT count(*) FROM {self.schema}.process_configs WHERE config_hash = %s",
            ("d" * 64,),
        )[0][0]
        self.assertEqual(count, 1)


class _CursorClient:
    """Executes inside the test transaction without committing."""

    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn

    def executemany(self, sql: str, rows: list[tuple]) -> None:
        with self._conn.cursor() as cur:
            cur.executemany(sql, rows)


if __name__ == "__main__":
    unittest.main()
