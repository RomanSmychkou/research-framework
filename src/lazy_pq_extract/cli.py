from __future__ import annotations

import argparse
from typing import Sequence

from lazy_pq_extract.config import (
    ALL_CHUNK_SUBTYPES,
    CHUNK_SUBTYPE_CHOICES,
    DEFAULT_OB_DIR,
    DEFAULT_PT_DIR,
    SOURCE_CHOICES,
    LazyPqExtractConfig,
)
from quant_system import quant_env
from quant_system.cli_helpers import add_connection_args
from quant_system.time_formatting import RawSourceKind
from storages.postgresql.client import build_postgresql_client


def resolve_sources(raw: str) -> tuple[RawSourceKind, ...]:
    key = raw.strip().lower()
    if key == "both":
        return ("ob", "pt")
    if key in ("ob", "pt"):
        return (key,)  # type: ignore[return-value]
    raise SystemExit(f"--sources must be one of {SOURCE_CHOICES}, got {raw!r}")


def resolve_chunk_subtypes(raw: Sequence[str] | None) -> tuple[str, ...]:
    if not raw:
        return ALL_CHUNK_SUBTYPES
    out: list[str] = []
    for item in raw:
        key = str(item).strip().lower()
        if key == "all":
            return ALL_CHUNK_SUBTYPES
        if key not in CHUNK_SUBTYPE_CHOICES:
            raise SystemExit(
                f"chunk subtype must be one of {CHUNK_SUBTYPE_CHOICES + ('all',)}, "
                f"got {item!r}"
            )
        if key not in out:
            out.append(key)
    return tuple(out) if out else ALL_CHUNK_SUBTYPES


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Check raw order-book / public-trades files against chunk ranges "
            "from the latest chunks_instances result_hash."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    add_connection_args(
        parser,
        include_symbol=True,
        include_quiet=True,
        start_help=(
            "Optional inclusive UTC clip of chunk-union days (ISO-8601). "
            "Default: no clip."
        ),
        end_help=(
            "Optional exclusive UTC clip of chunk-union days (ISO-8601). "
            "Default: no clip."
        ),
    )
    parser.add_argument(
        "--sources",
        choices=SOURCE_CHOICES,
        default="both",
        help="Which raw feeds to require: orderbook (ob), public trades (pt), or both.",
    )
    parser.add_argument(
        "--check-chunks-subtype",
        nargs="+",
        choices=[*CHUNK_SUBTYPE_CHOICES, "all"],
        default=["all"],
        metavar="SUBTYPE",
        help=(
            "Chunk subtypes whose [chunk_start, chunk_end] ranges must be covered "
            f"by raw files ({', '.join(CHUNK_SUBTYPE_CHOICES)}, or all)."
        ),
    )
    parser.add_argument(
        "--extract-chunks-subtypes",
        "--exctract-chunks-subtypes",
        dest="extract_chunks_subtypes",
        nargs="+",
        choices=[*CHUNK_SUBTYPE_CHOICES, "all"],
        default=["all"],
        metavar="SUBTYPE",
        help=(
            "Chunk subtypes whose coverage drives which raw days to extract. "
            f"Choices: {', '.join(CHUNK_SUBTYPE_CHOICES)}, or all."
        ),
    )
    parser.add_argument(
        "--ob-dir",
        default=DEFAULT_OB_DIR,
        help="Directory with YYYY-MM-DD_SYMBOL_obN.data.zip files.",
    )
    parser.add_argument(
        "--ob-topics",
        nargs="+",
        type=int,
        default=[200],
        metavar="LEVELS",
        help=(
            "Order-book depth levels to include at the file level "
            "(for example: 200 500)."
        ),
    )
    parser.add_argument(
        "--pt-dir",
        default=None,
        help=(
            "Directory with SYMBOL-YYYY-MM.csv.gz / SYMBOL_YYYY-MM-DD.csv.gz. "
            f"Default: HISTORICAL_UPLOAD_DIR or {DEFAULT_PT_DIR}."
        ),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Rust UDF worker threads (default: extractor built-in default).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing hive parquet outputs for requested sources.",
    )
    parser.add_argument(
        "--skip-extract",
        action="store_true",
        help="Only run coverage preflight + RequestedFile build (no Rust UDFs).",
    )
    return parser.parse_args(argv)


def build_lazy_pq_extract_config(args: argparse.Namespace) -> LazyPqExtractConfig:
    ob_topics = tuple(dict.fromkeys(int(value) for value in args.ob_topics))
    if any(value <= 0 for value in ob_topics):
        raise SystemExit("--ob-topics values must be positive integers.")
    pt_dir = (
        quant_env.historical_upload_dir()
        if args.pt_dir is None
        else quant_env.resolve_project_path(args.pt_dir)
    )
    return LazyPqExtractConfig(
        symbol=str(args.symbol or quant_env.QUANT_SYMBOL or "BTCUSDT"),
        ob_topics=ob_topics,
        kinds=resolve_sources(args.sources),
        check_subtypes=resolve_chunk_subtypes(args.check_chunks_subtype),
        extract_subtypes=resolve_chunk_subtypes(args.extract_chunks_subtypes),
        ob_dir=quant_env.resolve_project_path(args.ob_dir),
        pt_dir=pt_dir,
        start=args.start,
        end=args.end,
        workers=args.workers,
        force=bool(args.force),
        skip_extract=bool(args.skip_extract),
        quiet=bool(args.quiet),
        pg_client=build_postgresql_client(),
        database=quant_env.POSTGRES_SCHEMA,
    )
