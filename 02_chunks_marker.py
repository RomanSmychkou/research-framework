"""Mark train/validation/test chunks and persist session boundaries to PostgreSQL."""

from __future__ import annotations

"""
Processing contract:
1. Build the requested time ranges from the selected trimmed chunks.
2. Resolve those ranges to calendar units covered by the available raw files.
3. Validate that every requested unit has complete raw-data coverage.
4. Fail before persistence when any required coverage is missing.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from tqdm.auto import tqdm  # noqa: E402

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from chunks_marker.cli import (
    build_marker_config,  # noqa: E402
    parse_args,  # noqa: E402
)
from chunks_marker.config import ENTITIES_KV_TABLE, FEATURE_ENTITY_TYPE, MarkerConfig  # noqa: E402
from chunks_marker.split_utils import (  # noqa: E402
    main_chunks_from_internal_boundaries,
    split_main_chunks,
    split_train_val_test,
)
from chunks_marker.stats_utils import dist_stats  # noqa: E402
from domain import MarkedChunk, TimeWindow  # noqa: E402
from quant_system import quant_env  # noqa: E402, F401 — load .env before defaults
from quant_system.time_formatting import (  # noqa: E402
    exchange_ts_for_ch,  # noqa: E402
    format_day_seconds,
    iso_utc,
    parse_csv_list,
)
from quant_system.unified_hasher import UnifiedHasher  # noqa: E402
from scripts.recovery_tools.run_context_logger import finish_run, start_run  # noqa: E402
from storages.postgresql.chunks import (  # noqa: E402
    insert_chunks_instances,
    insert_manual_chunks,
    insert_process_config,
    insert_process_execution,
    rows_in_many_ranges,
    show_manuals_history,
)
from storages.postgresql.expressions import (  # noqa: E402
    load_feature_filled_expression_hashes,
    preflight_feature_entities_kv,
)


def _tqdm_bar(total: int, *, desc: str, unit: str = "chunk", leave: bool = True) -> tqdm:
    """Nested progress bar for per-table row counting inside a table-level loop."""
    return tqdm(
        total=total,
        desc=desc,
        unit=unit,
        file=sys.stdout,
        ascii=True,
        leave=leave,
        mininterval=0.1,
        dynamic_ncols=True,
    )


def _confirm(
    submit_ranges: bool,
    *,
    submit_without_features: bool = False,
    missing_features: bool = False,
) -> None:
    """Ask the operator to approve the split before writing rows to PostgreSQL."""
    if submit_ranges or submit_without_features:
        print("submit-ranges=True -> confirmation skipped.")
        return
    prompt = (
        "No valid features found. Continue and mark targets anyway? [y/N]: "
        if missing_features
        else "Accept current split and insert rows? [y/N]: "
    )
    answer = input(prompt).strip().lower()
    if answer not in {"y", "yes"}:
        raise SystemExit("Cancelled by user.")


def main() -> None:
    config = build_marker_config(parse_args())
    try:
        _run_marker(config)
    finally:
        try:
            config.client.disconnect()
        except Exception:
            pass


def _run_marker(config: MarkerConfig) -> None:
    """Split a time window into train/validation/test chunks and persist them.

    Pipeline (read top to bottom):
      1. Preflight  — verify entities_kv coverage when marked
      2. Early exit — show manual-chunk history, or insert one manual chunk
      3. Split      — global chunks -> local train/val/test slices + signatures
      4. Count      — row counts per (source table x local slice) for QA
      5. Confirm    — operator approval (skipped with --submit-ranges)
      6. Persist    — write chunks_instances + process audit rows
    """
    pg_client = config.client
    pg_schema = config.database
    source_tables = list(config.tables_to_mark)
    time_window = TimeWindow(start=config.start, end=config.end)
    includes_entities_kv_table = any(
        table.strip() == ENTITIES_KV_TABLE for table in source_tables
    )

    # --- 1. Preflight: entities_kv has feature rows in the window ---
    filled_expression_hashes: tuple[str, ...] | None = None
    missing_features = False
    if includes_entities_kv_table:
        filled_expression_hashes = load_feature_filled_expression_hashes(
            pg_client, pg_schema
        )
        has_valid_features = preflight_feature_entities_kv(
            config.data_client,
            database=pg_schema,
            symbol=config.symbol,
            start=config.start,
            end=config.end,
            filled_expression_hashes=filled_expression_hashes,
        )
        if not has_valid_features:
            filled_expression_hashes = ()
            missing_features = True

    # --- 2. Early exit: inspect past manual chunks, or write a single manual chunk ---
    if config.show_manuals_history > 0:
        show_manuals_history(
            pg_client, pg_schema, config.symbol, config.show_manuals_history
        )
        if not config.manual_mode:
            return

    primary_source_table = source_tables[0]
    print(f"Anchor table for split: {primary_source_table}")
    if primary_source_table.strip() == ENTITIES_KV_TABLE:
        print(f"entities_kv scope: entity_type={FEATURE_ENTITY_TYPE!r} only")
    print(f"Split range: {iso_utc(time_window.start)} .. {iso_utc(time_window.end)}")
    print(
        "Split span: "
        f"{format_day_seconds(time_window.end - time_window.start)}; "
        f"chunk_step~={format_day_seconds((time_window.end - time_window.start) / config.n_chunks_united)}"
    )

    if config.manual_mode:
        print("\nWARNING: --manual-mode is enabled.")
        print(
            "Manual mode writes one continuous chunk per source_table into "
            "chunks_instances (chunk_type='manual', chunk_subtype='train') over "
            "[--start-date, --end-date], without global/local TVT split logic."
        )
        run_git_hash = quant_env.current_git_hash()
        run_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)
        inserted_row_count = insert_manual_chunks(
            client=pg_client,
            database=pg_schema,
            symbol=config.symbol,
            tables_to_mark=source_tables,
            description=config.manual_chunk_description,
            chunk_start=time_window.start,
            chunk_end=time_window.end,
            created_at=run_timestamp,
            git_hash=run_git_hash,
            chunk_hash_fn=lambda **kwargs: UnifiedHasher.hash_chunk(
                symbol=kwargs["symbol"],
                chunk_type="manual",
                chunk_subtype="train",
                chunk_start=kwargs["chunk_start"],
                chunk_end=kwargs["chunk_end"],
            ),
        )
        print(
            f"Inserted manual chunks: {inserted_row_count} rows -> "
            f"{pg_schema}.chunks_instances."
        )
        return

    # --- 3. Split: [start, end] -> N global chunks -> train/val/test per global chunk ---
    global_time_chunks = split_main_chunks(time_window, config.n_chunks_united)
    run_git_hash = quant_env.current_git_hash()
    run_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)

    # Each spec: (global_chunk_index, split_type, time_bounds, content_signature_hash)
    train_val_test_slice_specs: list[tuple[int, str, TimeWindow, str]] = []
    for global_chunk_index, global_chunk in enumerate(
        tqdm(
            global_time_chunks,
            desc="build TVT splits",
            unit="chunk",
            file=sys.stdout,
            ascii=True,
            colour="#F4A7C1",
            leave=True,
            mininterval=0.1,
            dynamic_ncols=True,
        )
    ):
        for split_type, local_time_bounds in split_train_val_test(global_chunk):
            slice_signature_hash = UnifiedHasher.hash_chunk(
                symbol=config.symbol,
                chunk_type="united",
                chunk_subtype=split_type,
                chunk_start=local_time_bounds.start,
                chunk_end=local_time_bounds.end,
            )
            train_val_test_slice_specs.append(
                (global_chunk_index, split_type, local_time_bounds, slice_signature_hash)
            )

    # --- 4. Count: how many source rows land in each (table, local slice) ---
    chunk_instances_to_insert: list[MarkedChunk] = []
    row_counts_by_table: dict[str, list[int]] = {table: [] for table in source_tables}
    debug_rows_by_table: dict[str, list[tuple[int, str, int, TimeWindow]]] = {
        table: [] for table in source_tables
    }

    local_time_bounds_only = [spec[2] for spec in train_val_test_slice_specs]
    for source_table in tqdm(
        source_tables,
        desc="count rows",
        unit="table",
        file=sys.stdout,
        ascii=True,
        colour="#F4A7C1",
        leave=True,
        mininterval=0.1,
        dynamic_ncols=True,
    ):
        with _tqdm_bar(len(local_time_bounds_only), desc=f"  {source_table}", leave=False) as count_pbar:
            row_counts_per_local_slice = rows_in_many_ranges(
                client=config.data_client,
                database=pg_schema,
                table=source_table,
                symbol=config.symbol,
                chunks=local_time_bounds_only,
                filled_expression_hashes=(
                    filled_expression_hashes if source_table.strip() == ENTITIES_KV_TABLE else None
                ),
                progress=count_pbar,
            )

        for slice_index, (
            global_chunk_index,
            split_type,
            local_time_bounds,
            slice_signature_hash,
        ) in enumerate(train_val_test_slice_specs):
            row_count = row_counts_per_local_slice[slice_index]
            chunk_instances_to_insert.append(
                MarkedChunk(
                    source_table=source_table,
                    chunk_start=local_time_bounds.start,
                    chunk_end=local_time_bounds.end,
                    chunk_type=split_type,
                    chunk_signature_hash=slice_signature_hash,
                )
            )
            row_counts_by_table[source_table].append(row_count)
            debug_rows_by_table[source_table].append(
                (global_chunk_index, split_type, row_count, local_time_bounds)
            )

    print("\nRows distribution by table (min/max/mean/median/std):")
    for source_table in source_tables:
        distribution = dist_stats(row_counts_by_table[source_table])
        print(
            f"- {source_table}: min={distribution['min']:.0f} max={distribution['max']:.0f} "
            f"mean={distribution['mean']:.2f} median={distribution['median']:.2f} "
            f"std={distribution['std']:.2f}"
        )
        if min(row_counts_by_table[source_table], default=0) == 0:
            print(f"  warning: {source_table} has empty local chunks in current split.")

    if config.debug:
        print("\nDetailed rows distribution by local chunks:")
        for source_table in source_tables:
            print(f"- {source_table}:")
            for global_chunk_index, split_type, row_count, local_time_bounds in debug_rows_by_table[
                source_table
            ]:
                print(
                    f"  chunk={global_chunk_index:03d} type={split_type:<10} rows={row_count:<8d} "
                    f"start={iso_utc(local_time_bounds.start)} end={iso_utc(local_time_bounds.end)}"
                )

    # --- 5. Confirm: operator must accept the split before any writes ---
    _confirm(
        config.submit_ranges,
        submit_without_features=config.submit_without_features,
        missing_features=missing_features,
    )

    # --- 6. Persist: chunk rows + one process_config + one process_execution audit row ---
    all_slice_hashes_digest = UnifiedHasher.hash_execution_result(
        tuple(item.chunk_signature_hash for item in chunk_instances_to_insert)
    )
    chunks_instances_insert_rows = [
        (
            config.symbol,
            exchange_ts_for_ch(run_timestamp),
            f"source_table={chunk_instance.source_table}",
            "united",
            chunk_instance.chunk_type,
            exchange_ts_for_ch(chunk_instance.chunk_start),
            exchange_ts_for_ch(chunk_instance.chunk_end),
            chunk_instance.chunk_signature_hash,
            all_slice_hashes_digest,
            run_git_hash,
        )
        for chunk_instance in chunk_instances_to_insert
    ]
    marker_run_settings = {
        "symbol": config.symbol,
        "start_date": iso_utc(config.start),
        "end_date": iso_utc(config.end),
        "tables_to_mark": source_tables,
        "anchor_table": primary_source_table,
        "n_chunks_united": config.n_chunks_united,
        "manual_mode": False,
    }
    marker_run_settings_json = json.dumps(
        marker_run_settings,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    )
    marker_run_settings_hash = UnifiedHasher.hash_process_config(
        "chunk_marking",
        marker_run_settings_json,
    )
    marker_run_process_hash = UnifiedHasher.hash_process_execution(
        "chunk_marking",
        marker_run_settings_hash,
        all_slice_hashes_digest,
    )
    process_config_insert_row = (
        exchange_ts_for_ch(run_timestamp),
        "chunk_marking",
        marker_run_settings_hash,
        marker_run_settings_json,
        run_git_hash,
    )
    process_execution_insert_row = (
        exchange_ts_for_ch(run_timestamp),
        config.symbol,
        "chunk_marking",
        marker_run_process_hash,
        marker_run_settings_hash,
        all_slice_hashes_digest,
        run_git_hash,
    )

    insert_chunks_instances(pg_client, pg_schema, chunks_instances_insert_rows)
    insert_process_config(pg_client, pg_schema, process_config_insert_row)
    insert_process_execution(pg_client, pg_schema, process_execution_insert_row)
    print(
        "Inserted chunk markup: "
        f"{len(chunks_instances_insert_rows)} rows -> chunks_instances, "
        "1 row -> process_configs, 1 row -> process_executions."
    )


# Backward-compatible re-exports for stage tests.

_parse_csv_list = parse_csv_list
_dist_stats = dist_stats
_split_main_chunks = split_main_chunks
_split_train_val_test = split_train_val_test
_main_chunks_from_internal_boundaries = main_chunks_from_internal_boundaries
_rows_in_many_ranges = rows_in_many_ranges
TimeRange = TimeWindow
ChunkBoundary = TimeWindow


if __name__ == "__main__":
    uid = start_run("05_chunks_marker.py", sys.argv[1:], stage="chunks_marker-chunks-marker")
    try:
        main()
        finish_run(uid, state="success")
    except Exception as exc:  # noqa: BLE001
        finish_run(uid, state="error", extras={"error": str(exc)})
        raise
