"""
TODO: expose this stage as a reusable tool rather than a script.

Truncate marked chunks by entity horizons and persist bounded windows to ClickHouse.

Pipeline lives in src/chunks_truncating/.
"""

from __future__ import annotations

from pathlib import Path

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from chunks_truncating import declarations  # noqa: F401,E402
from chunks_truncating.cli import build_chunks_truncating_config, parse_args  # noqa: E402
from chunks_truncating.runner import run_chunks_truncating  # noqa: E402


def main() -> None:
    run_chunks_truncating(build_chunks_truncating_config(parse_args()))


if __name__ == "__main__":
    main()
