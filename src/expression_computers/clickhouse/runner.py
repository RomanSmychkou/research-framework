from __future__ import annotations

from expression_computers.clickhouse.compute import compute_role
from expression_computers.clickhouse.config import ComputeConfig
from expression_computers.shared.horizons import merge_trimmed_horizons
from quant_system.logging_utils import vprint
from storages.postgresql.chunks import (
    load_chunks_for_execution,
    load_latest_chunk_marking_execution,
    load_trimmed_chunks_for_symbol,
    select_trimmed_horizons_for_chunks,
)


def run_compute(config: ComputeConfig) -> None:
    try:
        _run_compute(config)
    finally:
        for client in (config.client, config.pg_client):
            try:
                client.disconnect()
            except Exception:
                pass


def _run_compute(config: ComputeConfig) -> None:
    vprint(
        "Compute entities: "
        f"roles={[role.value for role, _ in config.selected_payloads]} "
        f"symbol={config.symbol} kv={config.kv_database} "
        f"chunk_types={list(config.chunk_types)}",
        quiet=config.quiet,
    )

    chunk_marking_execution = load_latest_chunk_marking_execution(
        config.pg_client,
        database=config.pg_database,
        symbol=config.symbol,
    )
    vprint(
        "Latest chunk_marking execution: "
        f"result_hash={chunk_marking_execution.result_hash}",
        quiet=config.quiet,
    )

    marked_chunks = load_chunks_for_execution(
        config.pg_client,
        database=config.pg_database,
        execution=chunk_marking_execution,
    )
    allowed_chunk_types = set(config.chunk_types)
    marked_chunks = [
        chunk for chunk in marked_chunks if chunk.chunk_subtype in allowed_chunk_types
    ]
    if not marked_chunks:
        raise SystemExit(
            f"No chunks with chunk_subtype in {sorted(allowed_chunk_types)} "
            f"for symbol={config.symbol!r}, "
            f"result_hash={chunk_marking_execution.result_hash}."
        )
    vprint(
        f"Marked chunks selected: {len(marked_chunks)} "
        f"(result_hash={chunk_marking_execution.result_hash})",
        quiet=config.quiet,
    )

    all_trimmed = load_trimmed_chunks_for_symbol(
        config.pg_client,
        database=config.pg_database,
        symbol=config.symbol,
    )
    selected_trimmed = select_trimmed_horizons_for_chunks(marked_chunks, all_trimmed)
    if not selected_trimmed:
        raise SystemExit(
            f"No trimmed_chunks for selected chunk hashes "
            f"(symbol={config.symbol!r}, "
            f"result_hash={chunk_marking_execution.result_hash}, "
            f"chunk_types={sorted(allowed_chunk_types)}). "
            "Run 03_chunks_truncating.py first."
        )
    vprint(
        f"Trimmed chunks joined: {len(selected_trimmed)} "
        f"(from {len(all_trimmed)} symbol rows)",
        quiet=config.quiet,
    )

    compute_windows = merge_trimmed_horizons(
        [(row.trimmed_start, row.trimmed_end) for row in selected_trimmed]
    )
    if not compute_windows:
        raise SystemExit(
            "Trimmed horizons union is empty after merge "
            f"(symbol={config.symbol!r}, "
            f"result_hash={chunk_marking_execution.result_hash})."
        )
    vprint(
        f"Merged compute windows: {len(compute_windows)} "
        f"(from {len(selected_trimmed)} trimmed horizons)",
        quiet=config.quiet,
    )
    for index, window in enumerate(compute_windows):
        vprint(
            f"  window[{index}]: [{window.start.isoformat()}, {window.end.isoformat()})",
            quiet=config.quiet,
        )

    for window_index, window in enumerate(compute_windows):
        vprint(
            f"Compute on merged window {window_index + 1}/{len(compute_windows)}: "
            f"[{window.start.isoformat()}, {window.end.isoformat()})",
            quiet=config.quiet,
        )
        for role, templates in config.selected_payloads:
            compute_role(
                role=role,
                templates=list(templates),
                client=config.client,
                kv_database=config.kv_database,
                symbol=config.symbol,
                start=window.start,
                end=window.end,
                max_rows_batch=config.max_rows_batch,
                replace_range=config.replace_range,
                run_git_hash=config.run_git_hash,
                quiet=config.quiet,
            )
