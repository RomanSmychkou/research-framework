"""Config for ClickHouse ingest of gzip history files."""

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from clickhouse_driver import Client

from quant_system import quant_env
from storages.clickhouse.client import build_clickhouse_client

FILENAME_RE_MONTH = re.compile(r"^(.+)-(\d{4})-(\d{2})\.csv\.gz$")
FILENAME_RE_DAY = re.compile(r"^(.+)_(\d{4})-(\d{2})-(\d{2})\.csv\.gz$")
ORDERBOOK_FILENAME_RE = re.compile(
    r"^(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})_(?P<symbol>.+)_ob(?P<levels>\d+)\.data\.zip$",
    re.IGNORECASE,
)
RAW_ORDERBOOK_DIR = quant_env.resolve_project_path("data_storage/raw_history/spot_ob")
DEFAULT_CONFIG_NAME = quant_env.UPLOAD_CONFIG_NAME
INSERT_SQL = """
INSERT INTO {database}.{table} (
    exchange_ts, symbol, price, quantity, side
) VALUES
"""

# Progress line every N rows read (stderr).
READ_PROGRESS_EVERY_ROWS = 500_000
_GZIP_IO_BUFFER = 1 << 20  # 1 MiB compressed read buffer


@dataclass(frozen=True)
class UploaderConfig:
    folder: Path
    config_name: str
    config_path: Path
    client: Client = field(compare=False, hash=False, repr=False)
    force: bool
    table: str
    insert_batch_rows: int
    max_upload_rows: int | None
    start_ms: int | None
    symbols: frozenset[str] | None
    replace_range: bool
    quiet: bool
    verbose: bool


def default_clickhouse_client() -> Client:
    return build_clickhouse_client()


def load_upload_config(config_path: Path) -> dict[str, Any]:
    if not config_path.is_file():
        return {"files": {}}
    with config_path.open(encoding="utf-8") as fp:
        raw = json.load(fp)
    if "files" not in raw:
        raw["files"] = {}
    return raw


def save_upload_config(config_path: Path, data: dict[str, Any]) -> None:
    config_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = config_path.with_suffix(config_path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as fp:
        json.dump(data, fp, indent=2, ensure_ascii=False)
        fp.write("\n")
    tmp.replace(config_path)
