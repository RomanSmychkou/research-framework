from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from chunks_truncating.chunk_trim import (
    expressions_intersect,
)
from chunks_truncating.config import ChunksTruncatingConfig
from chunks_truncating.declarations import (  #, CERTIFIED_METRICS
    CERTIFIED_FEATURES,
    CERTIFIED_TARGETS,
)
from chunks_truncating.secure_horizons import apply_chunk_truncate
from chunks_truncating.temporal_bounds import (
    collect_unique_temporal_bounds,
)
from domain import ChunkInstance, FilledExpression, TrimmedChunk
from quant_system import quant_env
from quant_system.logging_utils import vprint
from quant_system.time_formatting import exchange_ts_for_ch
from quant_system.unified_hasher import UnifiedHasher
from storages.postgresql.chunks import (
    insert_trimmed_chunks,
    load_chunks_for_execution,
    load_latest_chunk_marking_execution,
)


def build_trimmed_chunk_insert_row(
    *,
    symbol: str,
    created_at: datetime,
    git_hash: str,
    marked_chunk: ChunkInstance,
    trimmed_chunk: TrimmedChunk,
    entities_with_self_metrics: tuple[FilledExpression, ...] = (),
    entities_with_feature_target_metrics: tuple[
        tuple[FilledExpression, FilledExpression],
        ...,
    ] = (),
) -> tuple[Any, ...]:
    purge_seconds = int(trimmed_chunk.purge.total_seconds())
    embargo_seconds = int(trimmed_chunk.embargo.total_seconds())
    buffer_gap_seconds = int(trimmed_chunk.extra_gap.total_seconds())
    trimmed_chunk_hash = UnifiedHasher.hash_trimmed_chunk(
        symbol,
        trimmed_chunk.original_start,
        trimmed_chunk.original_end,
        trimmed_chunk.trimmed_start,
        trimmed_chunk.trimmed_end,
        purge_seconds,
        embargo_seconds,
        buffer_gap_seconds,
    )
    self_entity_hashes = [
        UnifiedHasher.hash_filled_expression(entity) for entity in entities_with_self_metrics
    ]
    feature_target_entity_hashes = [
        [
            UnifiedHasher.hash_filled_expression(feature),
            UnifiedHasher.hash_filled_expression(target),
        ]
        for feature, target in entities_with_feature_target_metrics
    ]
    return (
        symbol,
        exchange_ts_for_ch(created_at),
        exchange_ts_for_ch(trimmed_chunk.original_start),
        exchange_ts_for_ch(trimmed_chunk.original_end),
        exchange_ts_for_ch(trimmed_chunk.trimmed_start),
        exchange_ts_for_ch(trimmed_chunk.trimmed_end),
        purge_seconds,
        embargo_seconds,
        buffer_gap_seconds,
        self_entity_hashes,
        feature_target_entity_hashes,
        marked_chunk.chunk_hash,
        trimmed_chunk_hash,
        git_hash,
    )


def run_chunks_truncating(config: ChunksTruncatingConfig) -> None:
    try:
        _run_chunks_truncating(config)
    finally:
        try:
            config.client.disconnect()
        except Exception:
            pass


def _run_chunks_truncating(config: ChunksTruncatingConfig) -> None:
    """Stage 07: metrics on marked chunks.

    Sizes: F features, T targets, C chunks, Bf/Bt unique bounds, P = Bf×Bt bounds pairs.

    1. Load latest chunk_marking execution + its chunks          O(C)
    2. Unique temporal bounds from features / targets            O(F + T)
    3. bounds_pairs = feature_bounds × target_bounds             O(P)
    4. templates_by_bounds: bounds_pair → [(feature, target)]    O(F×T), Σ lists = F×T
    5. For each bounds_pair × chunk: trim (purge/embargo)        O(P×C) — stub

    """
    chunk_marking_execution = load_latest_chunk_marking_execution(
        config.client,
        database=config.database,
        symbol=config.symbol,
    )
    vprint(
        "Latest chunk_marking execution: "
        f"result_hash={chunk_marking_execution.result_hash}",
        quiet=config.quiet,
    )
    marked_chunks = load_chunks_for_execution(
        config.client,
        database=config.database,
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
        f"Marked chunks in execution: {len(marked_chunks)} "
        f"chunk_types={list(config.chunk_types)}",
        quiet=config.quiet,
    )
    vprint(
        "Certified entities: "
        f"features={len(CERTIFIED_FEATURES)} "
        f"targets={len(CERTIFIED_TARGETS)}",
        quiet=config.quiet,
    )

    feature_temporal_bounds = collect_unique_temporal_bounds(CERTIFIED_FEATURES)
    target_temporal_bounds = collect_unique_temporal_bounds(CERTIFIED_TARGETS)
    vprint(
        "Temporal bounds: "
        f"unique_features={len(feature_temporal_bounds)} "
        f"unique_targets={len(target_temporal_bounds)}",
        quiet=config.quiet,
    )

    # TODO: make these steps independently configurable and support cached
    # results in the database.
    session_created_at = exchange_ts_for_ch(datetime.now(timezone.utc).replace(tzinfo=None))
    git_hash = quant_env.current_git_hash()
    _run_self_metrics_per_chunk(
        config,
        marked_chunks,
        session_created_at=session_created_at,
        git_hash=git_hash,
    )
    _run_feature_target_metrics_per_chunk(
        config,
        marked_chunks,
        session_created_at=session_created_at,
        git_hash=git_hash,
    )


def _run_self_metrics_per_chunk(
    config: ChunksTruncatingConfig,
    marked_chunks: list[ChunkInstance],
    *,
    session_created_at: datetime,
    git_hash: str,
) -> list[TrimmedChunk]:
    """Compute and persist separate feature/target metrics per chunk."""

    # 1. Group expressions by their maximum lookback/lookforward horizons.
    bounds_to_templates: dict[
        tuple[int, int],
        list[FilledExpression],
    ] = {}
    for certified in (*CERTIFIED_FEATURES, *CERTIFIED_TARGETS):
        entity = certified.entity
        max_lookback_ms = entity.summary_lookback_ms
        max_lookforward_ms = entity.summary_lookforward_ms
        bounds_to_templates.setdefault(
            (max_lookback_ms, max_lookforward_ms),
            [],
        ).append(entity)  # type: ignore[arg-type]

    # 2. Truncate once per (chunk, max horizons).
    insert_rows: list[tuple[object, ...]] = []
    trimmed_chunks: list[TrimmedChunk] = []
    for marked_chunk in marked_chunks:
        for (max_lookback_ms, max_lookforward_ms), associated_templates in bounds_to_templates.items():
            if max_lookback_ms == 0 and max_lookforward_ms == 0:
                raise Warning(
                    "Self-metrics per chunk: max_lookback_ms and max_lookforward_ms are 0, "
                    "chunk was registred, but not truncated."
                )

            trimmed_chunk = apply_chunk_truncate(
                marked_chunk.chunk_start,
                marked_chunk.chunk_end,
                embargo=timedelta(milliseconds=max_lookback_ms),
                purge=timedelta(milliseconds=max_lookforward_ms),
            )
            trimmed_chunks.append(trimmed_chunk)
            insert_rows.append(
                build_trimmed_chunk_insert_row(
                    symbol=config.symbol,
                    created_at=session_created_at,
                    git_hash=git_hash,
                    marked_chunk=marked_chunk,
                    trimmed_chunk=trimmed_chunk,
                    entities_with_self_metrics=tuple(associated_templates),
                )
            )

    insert_trimmed_chunks(
        config.client,
        database=config.database,
        rows=insert_rows,
    )

    vprint(
        "Self-metrics trimmed chunks: "
        f"{len(trimmed_chunks)} "
        f"(C×B={len(marked_chunks)}×{len(bounds_to_templates)}), "
        f"inserted={len(insert_rows)}",
        quiet=config.quiet,
    )
    return trimmed_chunks


def _run_feature_target_metrics_per_chunk(
    config: ChunksTruncatingConfig,
    marked_chunks: list[ChunkInstance],
    *,
    session_created_at: datetime,
    git_hash: str,
) -> list[TrimmedChunk]:
    """Compute and persist feature-target pair metrics per chunk."""

    # 1. Group feature-target pairs by their maximum horizons.
    horizons_to_template_pairs: dict[
        tuple[int, int],
        list[tuple[FilledExpression, FilledExpression]],
    ] = {}
    for certified_feature in CERTIFIED_FEATURES:
        feature = certified_feature.entity
        feature_lookback_bounds = feature.temporal_bounds.lagging_bounds
        feature_lookforward_bounds = feature.temporal_bounds.leading_bounds

        for certified_target in CERTIFIED_TARGETS:
            target = certified_target.entity
            target_lookback_bounds = target.temporal_bounds.lagging_bounds
            target_lookforward_bounds = target.temporal_bounds.leading_bounds
            if expressions_intersect(feature, target):
                raise NotImplementedError(
                    "Feature and target temporal ranges intersect"
                )
            max_lookback_ms = max(
                feature_lookback_bounds.end_ms,
                target_lookback_bounds.end_ms,
            )
            max_lookforward_ms = max(
                feature_lookforward_bounds.end_ms,
                target_lookforward_bounds.end_ms,
            )
            horizons_to_template_pairs.setdefault(
                (max_lookback_ms, max_lookforward_ms),
                [],
            ).append((feature, target))  # type: ignore[arg-type]

    # 2. Truncate once per (chunk, max horizons).
    insert_rows: list[tuple[object, ...]] = []
    trimmed_chunks: list[TrimmedChunk] = []
    for marked_chunk in marked_chunks:
        for (max_lookback_ms, max_lookforward_ms), template_pairs in horizons_to_template_pairs.items():
            if max_lookback_ms == 0 and max_lookforward_ms == 0:
                raise Warning(
                    "Feature-target metrics per chunk: max_lookback_ms and max_lookforward_ms are 0, "
                    "chunk was registred, but not truncated."
                )
            trimmed_chunk = apply_chunk_truncate(
                marked_chunk.chunk_start,
                marked_chunk.chunk_end,
                embargo=timedelta(milliseconds=max_lookback_ms),
                purge=timedelta(milliseconds=max_lookforward_ms),
            )
            trimmed_chunks.append(trimmed_chunk)
            insert_rows.append(
                build_trimmed_chunk_insert_row(
                    symbol=config.symbol,
                    created_at=session_created_at,
                    git_hash=git_hash,
                    marked_chunk=marked_chunk,
                    trimmed_chunk=trimmed_chunk,
                    entities_with_feature_target_metrics=tuple(template_pairs),
                )
            )

    insert_trimmed_chunks(
        config.client,
        database=config.database,
        rows=insert_rows,
    )

    vprint(
        "Feature-target trimmed chunks: "
        f"{len(trimmed_chunks)} "
        f"(C×H={len(marked_chunks)}×{len(horizons_to_template_pairs)}), "
        f"inserted={len(insert_rows)}",
        quiet=config.quiet,
    )
    return trimmed_chunks




