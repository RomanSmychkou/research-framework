"""
Load repo-root `.env` / `.env.local` and expose typed defaults for pipeline scripts.

Priority when resolving each setting:
  1. Variable already in the process environment (shell export)
  2. `.env.local` (overrides `.env` for the same key)
  3. `.env`
  4. Hardcoded fallback in this module / imported module constants

Not configured here (pass per run on CLI): time ranges, run-specific symbols if you
prefer CLI-only, secrets you do not want in a shared file.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path


def _strip_quotes(value: str) -> str:
    v = value.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        return v[1:-1]
    return v


def _load_env_file(path: Path, *, override: bool) -> None:
    if not path.is_file():
        return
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
        if not key:
            continue
        val = _strip_quotes(val.strip())
        if override or key not in os.environ:
            os.environ[key] = val


def _discover_repo_root() -> Path:
    """Walk up from this package for pyproject.toml (repo root)."""
    here = Path(__file__).resolve().parent
    for candidate in (here, *here.parents):
        if (candidate / "pyproject.toml").is_file():
            return candidate
    if here.name == "quant_system" and here.parent.name == "src":
        return here.parent.parent
    return here


def _bootstrap_env_files() -> None:
    root = _discover_repo_root()
    _load_env_file(root / ".env", override=False)
    _load_env_file(root / ".env.local", override=True)


_bootstrap_env_files()


def env_str(key: str, default: str) -> str:
    raw = os.environ.get(key)
    if raw is None:
        return default
    stripped = raw.strip()
    return default if stripped == "" else stripped


def env_optional_str(key: str) -> str | None:
    raw = os.environ.get(key)
    if raw is None:
        return None
    stripped = raw.strip()
    return None if stripped == "" else stripped


def env_int(key: str, default: int) -> int:
    raw = os.environ.get(key)
    if raw is None or not str(raw).strip():
        return default
    return int(str(raw).strip())


def env_optional_int(key: str) -> int | None:
    raw = os.environ.get(key)
    if raw is None or not str(raw).strip():
        return None
    return int(str(raw).strip())


def env_bool(key: str, default: bool) -> bool:
    raw = os.environ.get(key)
    if raw is None or not str(raw).strip():
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def env_insert_row_override() -> int | None:
    """Optional explicit INSERT batch size (legacy env key names)."""
    for key in (
        "CLICKHOUSE_INSERT_BATCH_ROWS",
        "FEATURES_KV_BATCH_ROWS",
        "UPLOAD_BATCH_SIZE",
    ):
        value = env_optional_int(key)
        if value is not None:
            return value
    return None


def project_root() -> Path:
    """Repository root: QUANT_PROJECT_ROOT or directory with pyproject.toml."""
    override = env_optional_str("QUANT_PROJECT_ROOT")
    if override:
        p = Path(override)
        return p.resolve() if p.is_absolute() else (Path.cwd() / p).resolve()
    return _discover_repo_root()


def current_git_hash() -> str:
    """Return current git commit hash, or 'unknown' if unavailable."""
    root = project_root()
    try:
        value = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(root),
            text=True,
        ).strip()
        if value and len(value) == 40:
            return value
    except Exception:
        pass
    return "unknown"


def resolve_project_path(spec: str) -> Path:
    """Absolute path: use as-is; otherwise resolve under project_root()."""
    p = Path(spec)
    if p.is_absolute():
        return p.resolve()
    return (project_root() / p).resolve()


# --- Paths ---

HISTORICAL_UPLOAD_DIR = env_str("HISTORICAL_UPLOAD_DIR", "data_storage/raw_history/spot_pt")


def historical_upload_dir() -> Path:
    return resolve_project_path(HISTORICAL_UPLOAD_DIR)


# --- ClickHouse (shared) ---

CLICKHOUSE_HOST = env_str("CLICKHOUSE_HOST", "127.0.0.1")
CLICKHOUSE_PORT = env_int("CLICKHOUSE_PORT", 9000)
CLICKHOUSE_HTTP_PORT = env_int("CLICKHOUSE_HTTP_PORT", 8123)
CLICKHOUSE_USER = env_str("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = env_str("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DATABASE = env_str("CLICKHOUSE_DATABASE", "crypto_db")

# --- PostgreSQL (pipeline metadata schema) ---

POSTGRES_HOST = env_str("POSTGRES_HOST", "127.0.0.1")
POSTGRES_PORT = env_int("POSTGRES_PORT", 5432)
POSTGRES_USER = env_str("POSTGRES_USER", "crypto_user")
POSTGRES_PASSWORD = env_str("POSTGRES_PASSWORD", "crypto_db_dev_password")
POSTGRES_DB = env_str("POSTGRES_DB", "crypto_db")
POSTGRES_SCHEMA = env_str("POSTGRES_SCHEMA", "crypto_db")

# --- ClickHouse ingest (00_upload_pt) ---

UPLOAD_CONFIG_NAME = env_str("UPLOAD_CONFIG_NAME", "upload_history_config.json")

# Stage 00: rows to accumulate from CSV before flush (capped per insert chunk).
CLICKHOUSE_CSV_BUFFER_ROWS = env_int("CLICKHOUSE_CSV_BUFFER_ROWS", 1_000_000)
DEFAULT_INSERT_BATCH_ROWS = 500_000
INSERT_MIN_ROWS = 4_000


def insert_batch_rows(row_override: int | None = None) -> int:
    """Rows per INSERT batch (CLI override, then env, then default)."""
    if row_override is not None:
        return max(INSERT_MIN_ROWS, row_override)
    override = env_insert_row_override()
    if override is not None:
        return max(INSERT_MIN_ROWS, override)
    return max(
        INSERT_MIN_ROWS,
        env_int("CLICKHOUSE_INSERT_BATCH_ROWS", DEFAULT_INSERT_BATCH_ROWS),
    )


# --- 01_add_features / 01_add_target ---

QUANT_SYMBOL = env_optional_str("QUANT_SYMBOL")
RECEIVE_TIMEOUT_SEC = env_optional_int("RECEIVE_TIMEOUT_SEC")

STAGE01_REPLACE_RANGE = env_bool("STAGE01_REPLACE_RANGE", True)
