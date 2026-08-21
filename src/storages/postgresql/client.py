"""PostgreSQL client factory."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence

import psycopg

from quant_system import quant_env


@dataclass
class PostgresClient:
    """Thin adapter with ClickHouse-like execute/disconnect methods."""

    _conn: psycopg.Connection

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | Sequence[Any] | None = None,
    ) -> list[tuple[Any, ...]]:
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            if cur.description is None:
                self._conn.commit()
                return []
            rows = cur.fetchall()
            self._conn.commit()
            return [tuple(row) for row in rows]

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> None:
        with self._conn.cursor() as cur:
            cur.executemany(sql, rows)
        self._conn.commit()

    def disconnect(self) -> None:
        self._conn.close()


def build_postgresql_client(
    *,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    database: str | None = None,
) -> PostgresClient:
    conn = psycopg.connect(
        host=host if host is not None else quant_env.POSTGRES_HOST,
        port=port if port is not None else quant_env.POSTGRES_PORT,
        user=user if user is not None else quant_env.POSTGRES_USER,
        password=password if password is not None else quant_env.POSTGRES_PASSWORD,
        dbname=database if database is not None else quant_env.POSTGRES_DB,
        autocommit=False,
    )
    return PostgresClient(conn)
