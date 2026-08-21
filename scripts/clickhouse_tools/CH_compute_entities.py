"""Compute expressions on the union of trimmed chunk horizons.

Loads the latest chunk_marking result_hash, joins selected chunk subtypes to
trimmed_chunks, merges those horizons, then writes entities_kv.
"""



from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from expression_computers.clickhouse.cli import build_compute_config, parse_args  # noqa: E402
from expression_computers.clickhouse.runner import run_compute  # noqa: E402
from scripts.recovery_tools.run_context_logger import finish_run, start_run  # noqa: E402


def main() -> None:
    config = build_compute_config(parse_args())
    print(config)
    run_compute(config)

if __name__ == "__main__":
    uid = start_run("02_compute_entities.py", sys.argv[1:], stage="compute_entities-compute-entities")
    try:
        main()
        finish_run(uid, state="success")
    except Exception as exc:  # noqa: BLE001
        finish_run(uid, state="error", extras={"error": str(exc)})
        raise
