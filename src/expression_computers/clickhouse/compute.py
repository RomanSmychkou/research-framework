from __future__ import annotations

import sys
import warnings
from datetime import datetime, timedelta
from typing import Any, Sequence

from tqdm.auto import tqdm

from domain import FilledExpression, Materialized, Role, RowCountTimeBatch
from expression_computers.clickhouse.config import SOURCE_ROWS_WARN_RATIO
from expression_computers.shared.parse_utils import require_certified_expressions
from expressions.sql_render import render_expression_sql
from quant_system.logging_utils import vprint
from quant_system.time_formatting import add_timedelta, dt_param, subtract_timedelta
from quant_system.unified_hasher import UnifiedHasher
from storages.clickhouse.io import (
    _source_rows_count_sql,
    build_feature_insert_sql,
    delete_features_kv_range,
    feature_count_sql,
    load_table_bounds,
    run_row_count_time_batched,
    symbol_time_where,
)


def _split_table_name(table_name: str) -> tuple[str, str]:
    parts = table_name.split(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(
            f"entity context table_name must be 'database.table', got {table_name!r}"
        )
    return parts[0], parts[1]


def _max_lookforward_ms(
    templates: Sequence[Materialized[FilledExpression]],
) -> int:
    return max(
        (int(getattr(item.entity, "summary_lookforward_ms", 0)) for item in templates),
        default=0,
    )


def resolve_emit_bounds(
    *,
    client: Any,
    source_database: str,
    source_table: str,
    symbol: str,
    start: datetime,
    end: datetime,
    templates: Sequence[Materialized[FilledExpression]],
    quiet: bool,
) -> tuple[datetime, datetime] | None:
    """
    Resolve inclusive-start / exclusive-end emit window.

    Forward-looking entities trim the emit end so every emitted row has a full
    lookforward horizon in source data. Causal entities keep [start, end).
    """
    lookforward_ms = _max_lookforward_ms(templates)
    if lookforward_ms <= 0:
        return start, end

    src_min, src_max = load_table_bounds(
        client,
        source_database,
        source_table,
        symbol,
        start=start,
        end=end,
    )
    if src_min is None or src_max is None:
        vprint("No source rows in requested bounds; skip this entity type.", quiet=quiet)
        return None

    emit_start = max(src_min, start)
    max_emit_ts = subtract_timedelta(src_max, timedelta(milliseconds=lookforward_ms))
    emit_end_from_data = add_timedelta(max_emit_ts, timedelta(milliseconds=1))
    emit_end = min(end, emit_end_from_data)
    if emit_start >= emit_end:
        vprint(
            "No rows to emit for this interval "
            f"(lookforward_ms={lookforward_ms}; not enough forward horizon).",
            quiet=quiet,
        )
        return None

    vprint(
        f"Forward-looking emit trim: lookforward_ms={lookforward_ms} "
        f"emit=[{emit_start.isoformat()}, {emit_end.isoformat()})",
        quiet=quiet,
    )
    return emit_start, emit_end


def compute_role(
    *,
    role: Role,
    templates: list[Materialized[FilledExpression]],
    client: Any,
    kv_database: str,
    symbol: str,
    start: datetime,
    end: datetime,
    max_rows_batch: int | None,
    replace_range: bool,
    run_git_hash: str,
    quiet: bool,
) -> None:
    source_database, source_table = _split_table_name(
        str(templates[0].entity.expression_context["table_name"])
    )
    emit_bounds = resolve_emit_bounds(
        client=client,
        source_database=source_database,
        source_table=source_table,
        symbol=symbol,
        start=start,
        end=end,
        templates=templates,
        quiet=quiet,
    )
    if emit_bounds is None:
        return
    emit_start, emit_end = emit_bounds

    filled_expression_hashes = {
        UnifiedHasher.hash_filled_expression(item.entity)
        for item in templates
    }
    role_label = role.value

    vprint(
        f"Start compute: role={role_label} symbol={symbol} "
        f"source={source_database}.{source_table} entities={len(templates)} "
        f"start={emit_start} end={emit_end} max_rows_batch={max_rows_batch}",
        quiet=quiet,
    )

    if replace_range:
        vprint(
            f"Deleting existing {role_label} rows in emit range (--replace-range)...",
            quiet=quiet,
        )
        delete_features_kv_range(
            client=client,
            database=kv_database,
            symbol=symbol,
            start=emit_start,
            end=emit_end,
                filled_expression_hashes=tuple(filled_expression_hashes),
        )
        vprint("Delete finished.", quiet=quiet)

    vprint("Counting source rows in emit range...", quiet=quiet)
    source_count_params: dict[str, Any] = {"symbol": symbol}
    source_count_params["start_ts"] = dt_param(emit_start)
    source_count_params["end_ts"] = dt_param(emit_end)
    total_source_rows = int(
        client.execute(
            _source_rows_count_sql(
                source_database, source_table, emit_start, emit_end
            ),
            source_count_params,
        )[0][0]
    )
    vprint(f"Total source rows: {total_source_rows:,}", quiet=quiet)
    if max_rows_batch is not None:
        vprint(
            f"Row-batched compute enabled: <= {max_rows_batch:,} "
            "source rows per batch.",
            quiet=quiet,
        )

    with tqdm(
        total=total_source_rows,
        desc=f"{role_label} insert",
        unit="rows",
        file=sys.stdout,
        ascii=True,
        colour="#F4A7C1",
        leave=True,
        mininterval=0.1,
        disable=quiet,
        dynamic_ncols=True,
    ) as pbar:
        processed_source_rows = 0

        def execute_batch(batch_start: Any, batch_end: Any) -> None:
            batch_where = (
                "symbol = %(batch_symbol)s "
                "AND exchange_ts >= %(batch_start)s "
                "AND exchange_ts < %(batch_end)s"
            )
            batch_expressions = require_certified_expressions(
                templates, allowed_roles=(role,)
            )
            for wrapped in batch_expressions:
                expression = wrapped.entity
                if expression.role != role:
                    raise TypeError(
                        f"non-{role_label} expression leaked into compute: "
                        f"({expression.role})"
                    )
                insert_sql = build_feature_insert_sql(
                    database=kv_database,
                    rendered_feature_sql=render_expression_sql(
                        expression,
                        where_clause=batch_where,
                    ),
                )
                query_params: dict[str, Any] = {
                    "batch_symbol": symbol,
                    "batch_start": dt_param(batch_start),
                    "batch_end": dt_param(batch_end),
                    "filled_expression_hash": UnifiedHasher.hash_filled_expression(
                        expression
                    ),
                    "git_hash": run_git_hash,
                }
                client.execute(insert_sql, query_params)

        def execute_row_batch(batch: RowCountTimeBatch) -> None:
            nonlocal processed_source_rows
            execute_batch(batch.start, batch.end)
            batch_rows = int(batch.row_count)
            processed_source_rows += batch_rows
            pbar.update(batch_rows)

        if max_rows_batch is None:
            execute_batch(emit_start, emit_end)
            if total_source_rows > 0:
                pbar.update(total_source_rows)
                processed_source_rows = total_source_rows
        else:
            if not quiet:
                print(
                    f"Compute {role_label} by row batches <= {max_rows_batch:,} rows "
                    f"from {source_database}.{source_table}",
                    flush=True,
                )
            run_row_count_time_batched(
                client,
                database=source_database,
                table=source_table,
                symbol=symbol,
                max_rows_batch=max_rows_batch,
                start=emit_start,
                end=emit_end,
                log=lambda msg: vprint(msg, quiet=quiet),
                handler=execute_row_batch,
            )
        if total_source_rows > 0:
            min_expected_rows = int(total_source_rows * SOURCE_ROWS_WARN_RATIO)
            if processed_source_rows < min_expected_rows:
                warnings.warn(
                    "Row-batched compute below threshold: "
                    f"role={role_label} "
                    f"processed={processed_source_rows} "
                    f"expected>={min_expected_rows} "
                    f"({SOURCE_ROWS_WARN_RATIO:.0%} of source_total={total_source_rows}). "
                    "Please rerun and inspect row-batch logs.",
                    stacklevel=1,
                )

    if quiet:
        return

    _, base_params = symbol_time_where(
        symbol, emit_start, emit_end, ts_col="exchange_ts"
    )
    print(f"Inserted/available rows per {role_label}:", flush=True)
    for filled_expression_hash in filled_expression_hashes:
        query_params = dict(base_params)
        query_params["filled_expression_hash"] = filled_expression_hash
        count_sql = feature_count_sql(kv_database, emit_start, emit_end)
        row_count = int(client.execute(count_sql, params=query_params)[0][0])
        print(f"  {filled_expression_hash}: {row_count}", flush=True)
