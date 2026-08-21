"""Preflight + lazy extract for raw order-book / public-trades.

Pipeline lives in src/lazy_pq_extract/.
"""

from __future__ import annotations

import sys
from pathlib import Path

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from lazy_pq_extract.cli import build_lazy_pq_extract_config, parse_args  # noqa: E402
from lazy_pq_extract.runner import run_lazy_pq_extract  # noqa: E402
from scripts.recovery_tools.run_context_logger import finish_run, start_run  # noqa: E402


def main() -> None:
    uid = start_run("03_lazy_extract.py", sys.argv[1:], stage="lazy-extract")
    try:
        code = run_lazy_pq_extract(build_lazy_pq_extract_config(parse_args()))
        finish_run(uid, state="success")
        raise SystemExit(code)
    except Exception as exc:  # noqa: BLE001
        finish_run(uid, state="error", extras={"error": str(exc)})
        raise


if __name__ == "__main__":
    main()
