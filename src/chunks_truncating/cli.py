from __future__ import annotations

import argparse

from chunks_truncating.config import ChunksTruncatingConfig
from quant_system import quant_env
from quant_system.cli_helpers import add_connection_args
from storages.postgresql.client import build_postgresql_client

CHUNK_TYPE_CHOICES = ("train", "validation", "test")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Truncate marked chunks by entity horizons.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    add_connection_args(
        parser,
        include_symbol=True,
        include_replace_range=False,
        include_insert_batch=False,
        include_io_batch=False,
        include_quiet=True,
        start_flags=(),
        end_flags=(),
    )
    parser.add_argument(
        "--chunk-types",
        nargs="+",
        choices=CHUNK_TYPE_CHOICES,
        default=["train"],
        metavar="TYPE",
        help=(
            "Chunk subtypes to truncate "
            f"({', '.join(CHUNK_TYPE_CHOICES)}; combinations allowed)."
        ),
    )
    return parser.parse_args()


def build_chunks_truncating_config(args: argparse.Namespace) -> ChunksTruncatingConfig:
    chunk_types = tuple(dict.fromkeys(str(value) for value in args.chunk_types))
    return ChunksTruncatingConfig(
        client=build_postgresql_client(),
        database=quant_env.POSTGRES_SCHEMA,
        symbol=str(args.symbol),
        quiet=bool(args.quiet),
        chunk_types=chunk_types,
    )
