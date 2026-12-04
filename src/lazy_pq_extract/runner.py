from __future__ import annotations

from dataclasses import replace
from typing import Any, Sequence

from domain import ChunkInstance, RequestedFile
from lazy_pq_extract.config import LatestChunksMarking, LazyPqExtractConfig
from lazy_pq_extract.coverage import (
    assert_raw_coverage,
    build_requested_files,
    format_missing_preview,
    format_requested_file,
    inventory_source,
    requested_dates_from_chunks,
)
from quant_system.time_formatting import RawSourceKind, exchange_ts_for_ch

try:
    import extract_ob as _extract_ob
except ImportError:  # pragma: no cover - optional until maturin develop
    _extract_ob = None

try:
    import extract_pt as _extract_pt
except ImportError:  # pragma: no cover - optional until maturin develop
    _extract_pt = None


def load_latest_chunks_result_hash(
    client: Any,
    *,
    database: str,
    symbol: str,
) -> LatestChunksMarking:
    """Latest ``result_hash`` in ``chunks_instances`` by ``created_at``."""
    sql = f"""
SELECT result_hash, created_at
FROM {database}.chunks_instances
WHERE symbol = %(symbol)s
ORDER BY created_at DESC
LIMIT 1
"""
    rows = client.execute(sql, {"symbol": symbol})
    if not rows or not rows[0]:
        raise SystemExit(
            f"No chunks_instances rows for symbol={symbol!r} in {database}. "
            "Run 02_chunks_marker.py first."
        )
    result_hash = str(rows[0][0])
    created_at = exchange_ts_for_ch(rows[0][1])
    assert created_at is not None
    return LatestChunksMarking(result_hash=result_hash, created_at=created_at)


def load_chunks_for_result_hash(
    client: Any,
    *,
    database: str,
    symbol: str,
    result_hash: str,
    subtypes: Sequence[str],
) -> list[ChunkInstance]:
    sql = f"""
SELECT DISTINCT
    chunk_hash,
    chunk_type,
    chunk_subtype,
    chunk_start,
    chunk_end,
    chunk_description
FROM {database}.chunks_instances
WHERE symbol = %(symbol)s
  AND result_hash = %(result_hash)s
ORDER BY chunk_start, chunk_subtype, chunk_hash
"""
    rows = client.execute(
        sql,
        {"symbol": symbol, "result_hash": result_hash},
    )
    if not rows:
        raise SystemExit(
            f"No chunks_instances for symbol={symbol!r}, "
            f"result_hash={result_hash} in {database}."
        )
    allowed = set(subtypes)
    chunks = [
        ChunkInstance(
            chunk_hash=str(row[0]),
            chunk_type=str(row[1]),
            chunk_subtype=str(row[2]),
            chunk_start=exchange_ts_for_ch(row[3]),
            chunk_end=exchange_ts_for_ch(row[4]),
            chunk_description=str(row[5]),
        )
        for row in rows
        if str(row[2]) in allowed
    ]
    if not chunks:
        raise SystemExit(
            f"No chunks_instances with subtypes={list(subtypes)} for "
            f"symbol={symbol!r}, result_hash={result_hash} in {database}."
        )
    return chunks


def require_extract_udfs(kinds: Sequence[RawSourceKind]) -> None:
    missing: list[str] = []
    if "ob" in kinds and _extract_ob is None:
        missing.append("extract_ob")
    if "pt" in kinds and _extract_pt is None:
        missing.append("extract_pt")
    if not missing:
        return
    raise SystemExit(
        "Native Rust UDF(s) not installed: "
        + ", ".join(missing)
        + ". Build with: "
        "cd rust/extractors/crates/<crate> && "
        "python -m maturin develop --release --features python"
    )


def run_rust_extract(
    *,
    kind: RawSourceKind,
    files: Sequence[RequestedFile],
    workers: int | None,
    force: bool,
    quiet: bool,
) -> dict[str, int]:
    if not files:
        return {"rows": 0, "files": 0, "workers_used": 0}
    kwargs: dict[str, Any] = {"force": force, "quiet": quiet}
    if workers is not None:
        kwargs["workers"] = workers
    if kind == "ob":
        assert _extract_ob is not None
        return dict(_extract_ob.extract(list(files), **kwargs))
    assert _extract_pt is not None
    return dict(_extract_pt.extract(list(files), **kwargs))


def run_lazy_pq_extract(config: LazyPqExtractConfig) -> int:
    source_dirs: dict[RawSourceKind, Any] = {"ob": config.ob_dir, "pt": config.pt_dir}
    try:
        marking = load_latest_chunks_result_hash(
            config.pg_client,
            database=config.database,
            symbol=config.symbol,
        )
        chunks = load_chunks_for_result_hash(
            config.pg_client,
            database=config.database,
            symbol=config.symbol,
            result_hash=marking.result_hash,
            subtypes=config.check_subtypes,
        )
    finally:
        config.pg_client.disconnect()

    requested = requested_dates_from_chunks(
        chunks,
        start=config.start,
        end=config.end,
    )
    if not requested:
        raise SystemExit(
            "requested date range is empty after chunk union"
            + (" and --start/--end clip" if config.start or config.end else "")
        )

    inventories = [
        inventory_source(
            kind=kind,
            directory=source_dirs[kind],
            symbol=config.symbol,
            requested=requested,
            ob_topics=config.ob_topics,
        )
        for kind in config.kinds
    ]

    if not config.quiet:
        print(
            f"symbol={config.symbol} result_hash={marking.result_hash} "
            f"created_at={marking.created_at.isoformat()} "
            f"check_subtypes={list(config.check_subtypes)} "
            f"extract_subtypes={list(config.extract_subtypes)} "
            f"ob_topics={list(config.ob_topics)} "
            f"chunks={len(chunks)} sources={','.join(config.kinds)} "
            f"requested_days={len(requested)} "
            f"[{requested[0].isoformat()} .. {requested[-1].isoformat()}]"
        )
        for inv in inventories:
            print(
                f"  {inv.kind}: files={len(inv.files)} "
                f"available_days={len(inv.available)} "
                f"missing={len(inv.missing)} dir={inv.directory}"
            )
            if inv.missing:
                print(f"    missing: {format_missing_preview(inv.missing)}")

    assert_raw_coverage(inventories)

    requested_by_kind: dict[RawSourceKind, list[RequestedFile]] = {}
    for inv in inventories:
        requested_by_kind[inv.kind] = build_requested_files(
            files=inv.files,
            requested=requested,
            symbol=config.symbol,
            kind=inv.kind,
        )

    if not config.quiet:
        print("raw coverage OK")
        total_rf = sum(len(v) for v in requested_by_kind.values())
        print(f"requested_files={total_rf}")
        for kind in config.kinds:
            for rf in requested_by_kind.get(kind, []):
                print(f"  [{kind}] {format_requested_file(rf)}")

    if config.skip_extract:
        if not config.quiet:
            print("skip-extract: not calling Rust UDFs")
        return 0

    require_extract_udfs(config.kinds)

    inventory_by_kind = {inv.kind: inv for inv in inventories}
    for chunk in chunks:
        chunk_days = requested_dates_from_chunks(
            [chunk], start=config.start, end=config.end
        )
        if not chunk_days:
            continue
        for kind in ("ob", "pt"):
            if kind not in config.kinds:
                continue
            inv = inventory_by_kind[kind]
            chunk_files = build_requested_files(
                files=inv.files,
                requested=chunk_days,
                symbol=config.symbol,
                kind=kind,
            )
            chunk_files = [
                replace(
                    rf,
                    result_hash=marking.result_hash,
                    chunk_subtype=chunk.chunk_subtype,
                    chunk_hash=chunk.chunk_hash,
                )
                for rf in chunk_files
            ]
            if not config.quiet:
                print(
                    f"extract_{kind}: chunk={chunk.chunk_hash} "
                    f"subtype={chunk.chunk_subtype} files={len(chunk_files)}"
                )
            stats = run_rust_extract(
                kind=kind,  # type: ignore[arg-type]
                files=chunk_files,
                workers=config.workers,
                force=config.force,
                quiet=bool(config.quiet),
            )
            if not config.quiet:
                print(
                    f"extract_{kind}: done rows={stats.get('rows', 0)} "
                    f"files={stats.get('files', 0)} "
                    f"workers_used={stats.get('workers_used', 0)}"
                )
    return 0
