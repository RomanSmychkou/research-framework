#!/usr/bin/env python3
"""
Temporary script: run feature–target correlation per trimmed chunk on live data.

Usage (from repo root):
  python scripts/tmp_corr_feature_target_chunks.py
  python scripts/tmp_corr_feature_target_chunks.py --symbol AIXBTUSDT
  python scripts/tmp_corr_feature_target_chunks.py \\
      --feature-hash abc... --target-hash def... --chunk-hash 123...

Auto-discovery (default):
  - feature / target filled_expression_hash from filled_expressions
    restricted to hashes present in entities_kv for --symbol
  - chunks from chunks_instances where result_hash equals the latest
    process_executions.result_hash (process_type='chunk_marking')
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path  # noqa: E402

bootstrap_path.ensure_src_on_path(Path(__file__))

from quant_system import quant_env  # noqa: E402
from quant_system.cli_helpers import add_connection_args  # noqa: E402
from storages.postgresql.chunks import (  # noqa: E402
    load_latest_chunk_marking_execution,
)
from storages.postgresql.client import build_postgresql_client  # noqa: E402

CORR_SQL = """
SELECT
    f.filled_expression_hash AS feature_hash,
    t.filled_expression_hash AS target_hash,
    c.chunk_hash,
    corr(f.entity_value, t.entity_value) AS metric_value
FROM {database}.entities_kv AS f
JOIN {database}.entities_kv AS t
    ON f.symbol = t.symbol
    AND f.exchange_ts = t.exchange_ts
JOIN {database}.trimmed_chunks AS l
    ON f.symbol = l.symbol
    AND f.exchange_ts BETWEEN l.trimmed_start AND l.trimmed_end
    AND t.exchange_ts BETWEEN l.trimmed_start AND l.trimmed_end
JOIN {database}.chunks_instances AS c
    ON l.chunk_hash = c.chunk_hash
WHERE f.symbol = %(symbol)s
  AND t.symbol = %(symbol)s
  AND l.symbol = %(symbol)s
  AND c.symbol = %(symbol)s
  AND f.filled_expression_hash = ANY(%(feature_hashes)s)
  AND t.filled_expression_hash = ANY(%(target_hashes)s)
  AND c.result_hash = %(result_hash)s
{extra_chunk_filter}
GROUP BY f.filled_expression_hash, t.filled_expression_hash, c.chunk_hash
ORDER BY feature_hash, target_hash, c.chunk_hash
"""


def _load_filled_expression_hashes_with_kv(
    client: object,
    *,
    database: str,
    symbol: str,
    entity_type: str,
) -> tuple[str, ...]:
    sql = f"""
SELECT DISTINCT eft.filled_expression_hash
FROM {database}.filled_expressions AS eft
INNER JOIN {database}.entities_kv AS kv
    ON kv.filled_expression_hash = eft.filled_expression_hash
WHERE eft.entity_type = %(entity_type)s
  AND kv.symbol = %(symbol)s
ORDER BY eft.filled_expression_hash
"""
    rows = client.execute(sql, {"entity_type": entity_type, "symbol": symbol})
    return tuple(str(row[0]) for row in rows if row and row[0] is not None)


def _require_non_empty(name: str, values: tuple[str, ...]) -> tuple[str, ...]:
    if not values:
        raise SystemExit(f"No {name} found for the given symbol / filters.")
    return values


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run feature–target corr() per trimmed chunk (temporary probe).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    add_connection_args(
        parser,
        include_symbol=True,
        include_replace_range=False,
        include_insert_batch=False,
        include_io_batch=False,
        include_quiet=False,
        start_flags=(),
        end_flags=(),
    )
    parser.add_argument(
        "--feature-hash",
        action="append",
        default=[],
        dest="feature_hashes",
        metavar="HEX",
        help="filled_expression_hash for a feature (repeatable; default: auto from DB)",
    )
    parser.add_argument(
        "--target-hash",
        action="append",
        default=[],
        dest="target_hashes",
        metavar="HEX",
        help="filled_expression_hash for a target (repeatable; default: auto from DB)",
    )
    parser.add_argument(
        "--result-hash",
        default=None,
        metavar="HEX",
        help="process_executions.result_hash (default: latest chunk_marking for symbol)",
    )
    parser.add_argument(
        "--chunk-hash",
        action="append",
        default=[],
        dest="chunk_hashes",
        metavar="HEX",
        help="optional extra filter on chunk_hash within that result (repeatable)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    client = build_postgresql_client()
    database = quant_env.POSTGRES_SCHEMA
    symbol = str(args.symbol)

    try:
        feature_hashes = tuple(args.feature_hashes)
        target_hashes = tuple(args.target_hashes)
        chunk_hashes = tuple(args.chunk_hashes)

        if args.result_hash:
            result_hash = str(args.result_hash)
        else:
            execution = load_latest_chunk_marking_execution(
                client,
                database=database,
                symbol=symbol,
            )
            result_hash = execution.result_hash

        if not feature_hashes:
            feature_hashes = _load_filled_expression_hashes_with_kv(
                client,
                database=database,
                symbol=symbol,
                entity_type="feature",
            )
        if not target_hashes:
            target_hashes = _load_filled_expression_hashes_with_kv(
                client,
                database=database,
                symbol=symbol,
                entity_type="target",
            )

        feature_hashes = _require_non_empty("feature hashes", feature_hashes)
        target_hashes = _require_non_empty("target hashes", target_hashes)

        chunk_count_sql = f"""
SELECT count()
FROM {database}.chunks_instances
WHERE symbol = %(symbol)s
  AND result_hash = %(result_hash)s
"""
        chunk_count = int(
            client.execute(
                chunk_count_sql,
                {"symbol": symbol, "result_hash": result_hash},
            )[0][0]
        )
        if chunk_count == 0:
            raise SystemExit(
                f"No chunks_instances rows for symbol={symbol!r} "
                f"and result_hash={result_hash} in {database}."
            )

        extra_chunk_filter = ""
        query_params: dict[str, object] = {
            "symbol": symbol,
            "feature_hashes": feature_hashes,
            "target_hashes": target_hashes,
            "result_hash": result_hash,
        }
        if chunk_hashes:
            extra_chunk_filter = "  AND c.chunk_hash = ANY(%(chunk_hashes)s)\n"
            query_params["chunk_hashes"] = list(chunk_hashes)

        print(
            f"symbol={symbol}  result_hash={result_hash}  "
            f"features={len(feature_hashes)}  "
            f"targets={len(target_hashes)}  "
            f"chunks={chunk_count}"
            f"{f' (filtered to {len(chunk_hashes)})' if chunk_hashes else ''}"
        )

        trimmed_log_count_sql = f"""
SELECT count()
FROM {database}.trimmed_chunks
WHERE symbol = %(symbol)s
"""
        trimmed_log_count = int(
            client.execute(
                trimmed_log_count_sql,
                {"symbol": symbol},
            )[0][0]
        )
        if trimmed_log_count == 0:
            print(
                "WARNING: trimmed_chunks is empty for this symbol; "
                "the query will return 0 rows until trim logs exist."
            )

        corr_sql = CORR_SQL.replace("{database}", database).replace(
            "{extra_chunk_filter}", extra_chunk_filter
        )
        rows = client.execute(
            corr_sql,
            query_params,
        )

        print(f"rows={len(rows)}")
        print("feature_hash\ttarget_hash\tchunk_hash\tmetric_value")
        for feature_hash, target_hash, chunk_hash, metric_value in rows:
            print(f"{feature_hash}\t{target_hash}\t{chunk_hash}\t{metric_value}")
    finally:
        try:
            client.disconnect()
        except Exception:
            pass

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
