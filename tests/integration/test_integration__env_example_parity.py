"""Parity between .env.example assignments and quant_env."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Keys in .env.example (active assignments) → quant_env attribute + how to compare.
ENV_CHECKS: list[tuple[str, str, str]] = [
    ("HISTORICAL_UPLOAD_DIR", "HISTORICAL_UPLOAD_DIR", "str"),
    ("CLICKHOUSE_HOST", "CLICKHOUSE_HOST", "str"),
    ("CLICKHOUSE_PORT", "CLICKHOUSE_PORT", "int"),
    ("CLICKHOUSE_USER", "CLICKHOUSE_USER", "str"),
    ("CLICKHOUSE_PASSWORD", "CLICKHOUSE_PASSWORD", "str"),
    ("CLICKHOUSE_DATABASE", "CLICKHOUSE_DATABASE", "str"),
    ("UPLOAD_CONFIG_NAME", "UPLOAD_CONFIG_NAME", "str"),
    ("CLICKHOUSE_INSERT_BATCH_ROWS", "insert_batch_rows", "func"),
    ("CLICKHOUSE_CSV_BUFFER_ROWS", "CLICKHOUSE_CSV_BUFFER_ROWS", "int"),
    ("STAGE01_REPLACE_RANGE", "STAGE01_REPLACE_RANGE", "bool"),
]


def parse_dotenv_assignments(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        if key:
            out[key] = val.strip()
    return out


def _child_dump_quant_env() -> dict[str, object]:
    code = """
import json
from pathlib import Path

# Ignore developer .env.local so this process sees only injected .env.example values.
_orig_is_file = Path.is_file
def _is_file(self):
    if self.name == ".env.local":
        return False
    return _orig_is_file(self)
Path.is_file = _is_file

from quant_system import quant_env as q
def p(path):
    return str(path).replace("\\\\", "/")
out = {
    "PROJECT_ROOT": p(q.project_root()),
    "historical_upload_dir": p(q.historical_upload_dir()),
}
for env_key, attr, kind in json.loads(__import__("os").environ["_ENV_CHECKS_JSON"]):
    v = getattr(q, attr)
    if kind == "func":
        v = v()
    if kind == "list":
        out[attr] = list(v)
    elif kind == "bool":
        out[attr] = bool(v)
    else:
        out[attr] = v
print(json.dumps(out))
"""
    expected = parse_dotenv_assignments(ROOT / ".env.example")
    env = os.environ.copy()
    env.update(expected)
    env["PYTHONPATH"] = str(ROOT / "src")
    env["_ENV_CHECKS_JSON"] = json.dumps(ENV_CHECKS)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"quant_env child failed ({proc.returncode}):\n{proc.stderr}\n{proc.stdout}"
        )
    return json.loads(proc.stdout.strip().splitlines()[-1])


def collect_env_example_parity_errors() -> list[str]:
    expected = parse_dotenv_assignments(ROOT / ".env.example")
    got = _child_dump_quant_env()
    errors: list[str] = []
    for env_key, attr, kind in ENV_CHECKS:
        if env_key not in expected:
            errors.append(f"missing key in .env.example: {env_key}")
            continue
        raw = expected[env_key]
        val = got.get(attr)
        if kind == "list":
            exp_list = [p for p in re.split(r"[\s,]+", raw) if p]
            if list(val) != exp_list:
                errors.append(f"{env_key}: expected {exp_list!r}, got {val!r}")
        elif kind == "bool":
            exp_b = raw.lower() in ("1", "true", "yes", "on")
            if bool(val) != exp_b:
                errors.append(f"{env_key}: expected {exp_b}, got {val}")
        elif kind == "int":
            if int(val) != int(raw):
                errors.append(f"{env_key}: expected {raw}, got {val}")
        elif kind == "float":
            if abs(float(val) - float(raw)) > 1e-12:
                errors.append(f"{env_key}: expected {raw}, got {val}")
        else:
            if str(val) != raw:
                errors.append(f"{env_key}: expected {raw!r}, got {val!r}")

    root = Path(str(got["PROJECT_ROOT"]))
    hist = Path(str(got["historical_upload_dir"]))
    expected_hist = (root / expected["HISTORICAL_UPLOAD_DIR"]).resolve()
    if hist != expected_hist:
        errors.append(f"HISTORICAL_UPLOAD_DIR path mismatch: {hist}")
    return errors


class TestEnvExampleParity(unittest.TestCase):
    def test_example_matches_quant_env_subprocess(self) -> None:
        errors = collect_env_example_parity_errors()
        self.assertFalse(errors, "env.example parity FAILED:\n  " + "\n  ".join(errors))


if __name__ == "__main__":
    unittest.main()
