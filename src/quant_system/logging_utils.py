from __future__ import annotations

import sys
import time
from typing import Any


def stage_log(
    msg: str,
    *,
    quiet: bool,
    t0: float | None = None,
    name: str = "stage",
) -> None:
    if quiet:
        return
    prefix = f"[{name}"
    if t0 is not None:
        prefix += f" +{time.perf_counter() - t0:.1f}s"
    prefix += "] "
    sys.stderr.write(f"{prefix}{msg}\n")
    sys.stderr.flush()


def vprint(*a: Any, quiet: bool, verbose: bool = True, **kw: Any) -> None:
    if (not quiet) and verbose:
        kw.setdefault("flush", True)
        print(*a, **kw)
