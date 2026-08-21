"""PostgreSQL I/O for filled/unfilled expressions and entities_kv filters."""

from __future__ import annotations

import warnings
from datetime import datetime
from typing import Any

from quant_system.time_formatting import exchange_ts_for_ch, iso_utc
from storages.postgresql.io import merge_query_params

_DEFAULT_ENTITIES_KV = "entities_kv"
_DEFAULT_FEATURE_ROLE = "feature"


def load_feature_filled_expression_hashes(
    client: object,
    database: str,
    *,
    feature_role: str = _DEFAULT_FEATURE_ROLE,
) -> tuple[str, ...]:
    sql = f"""
SELECT filled_expression_hash
FROM {database}.filled_expressions
WHERE role = %(feature_role)s
"""
    try:
        rows = client.execute(sql, {"feature_role": feature_role})
    except Exception as exc:  # noqa: BLE001
        message = str(exc).lower()
        if "filled_expressions" not in message or not (
            "unknown table" in message
            or "undefined table" in message
            or "does not exist" in message
        ):
            raise
        return ()
    return tuple(str(row[0]) for row in rows if row and row[0] is not None)


def source_filter_clause(
    database: str,
    table: str,
    *,
    entities_kv_table: str = _DEFAULT_ENTITIES_KV,
    feature_role: str = _DEFAULT_FEATURE_ROLE,
    filled_expression_hashes: tuple[str, ...] | None = None,
) -> tuple[str, dict[str, Any]]:
    if table.strip() != entities_kv_table:
        return "", {}
    if filled_expression_hashes is not None:
        if not filled_expression_hashes:
            return "", {}
        return "AND filled_expression_hash IN %(filled_expression_hashes)s", {
            "filled_expression_hashes": list(filled_expression_hashes)
        }
    return (
        f"""
  AND filled_expression_hash IN (
      SELECT filled_expression_hash
      FROM {database}.filled_expressions
      WHERE role = %(feature_role)s
  )""",
        {"feature_role": feature_role},
    )


def preflight_feature_entities_kv(
    client: object,
    *,
    database: str,
    symbol: str,
    start: datetime,
    end: datetime,
    filled_expression_hashes: tuple[str, ...],
    entities_kv_table: str = _DEFAULT_ENTITIES_KV,
    feature_role: str = _DEFAULT_FEATURE_ROLE,
) -> bool:
    if not filled_expression_hashes:
        message = (
            f"No role='{feature_role}' rows in {database}.filled_expressions. "
            "Run entity registration before chunk marking."
        )
        warnings.warn(
            f"{message} Continuing with entities_kv rows so targets can be marked.",
            RuntimeWarning,
            stacklevel=2,
        )
        return False
    filter_clause, filter_params = source_filter_clause(
        database,
        entities_kv_table,
        entities_kv_table=entities_kv_table,
        feature_role=feature_role,
        filled_expression_hashes=filled_expression_hashes,
    )
    preflight_sql = f"""
SELECT
    (
        SELECT count(*)
        FROM (
            SELECT arrayJoin(%(filled_expression_hashes)s) AS filled_expression_hash
        )
    ) AS feature_defs,
    count(*) AS feature_rows
FROM {database}.{entities_kv_table}
WHERE symbol = %(symbol)s
  AND exchange_ts >= %(start)s
  AND exchange_ts <= %(end)s
{filter_clause}
"""
    feature_defs, feature_rows = client.execute(
        preflight_sql,
        merge_query_params(
            {
                "symbol": symbol,
                "start": exchange_ts_for_ch(start),
                "end": exchange_ts_for_ch(end),
                "filled_expression_hashes": list(filled_expression_hashes),
            },
            filter_params,
        ),
    )[0]
    del feature_defs
    if int(feature_rows) <= 0:
        message = (
            f"No entities_kv rows for symbol={symbol!r} and role='{feature_role}' "
            f"in [{iso_utc(start)}, {iso_utc(end)}]."
        )
        warnings.warn(
            f"{message} Continuing so targets can be marked.",
            RuntimeWarning,
            stacklevel=2,
        )
        return False
    return True
