"""Generic PostgreSQL insert / param helpers."""

from __future__ import annotations

from typing import Any, Sequence


def merge_query_params(*parts: dict[str, Any] | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for part in parts:
        if part:
            out.update(part)
    return out


def postgres_insert_rows(
    client: Any,
    *,
    database: str,
    table: str,
    columns: Sequence[str],
    rows: list[tuple[Any, ...]],
    on_conflict_do_nothing: bool = False,
) -> None:
    if not rows:
        return
    placeholders = ", ".join(["%s"] * len(columns))
    sql = (
        f"INSERT INTO {database}.{table} ({', '.join(columns)}) "
        f"VALUES ({placeholders})"
    )
    if on_conflict_do_nothing:
        sql += " ON CONFLICT DO NOTHING"
    if hasattr(client, "executemany"):
        client.executemany(sql, rows)
        return
    for row in rows:
        client.execute(sql, row)
