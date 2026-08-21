import gzip
import io
from pathlib import Path

from CH_ingest.config import _GZIP_IO_BUFFER
from CH_ingest.parse_utils import _parse_ts_ms


def _iter_data_lines(gz_path: Path):
    """Yield stripped UTF-8 data lines from gzip CSV (skip header)."""
    with gzip.open(gz_path, "rb") as gz_raw:
        stream = io.BufferedReader(gz_raw, buffer_size=_GZIP_IO_BUFFER)
        first = True
        for raw in stream:
            if first:
                first = False
                if raw.startswith(b"\xef\xbb\xbf"):
                    raw = raw[3:]
                continue
            if raw.endswith(b"\r\n"):
                raw = raw[:-2]
            elif raw.endswith(b"\n"):
                raw = raw[:-1]
            elif raw.endswith(b"\r"):
                raw = raw[:-1]
            if raw:
                yield raw


def _scan_gz_timestamp_bounds(gz_path: Path, start_ms: int | None) -> tuple[int | None, int | None]:
    min_ms: int | None = None
    max_ms: int | None = None
    for line in _iter_data_lines(gz_path):
        parts = line.split(b",")
        if len(parts) < 5:
            continue
        ts_ms = _parse_ts_ms(parts[1])
        if start_ms is not None and ts_ms < start_ms:
            continue
        if min_ms is None or ts_ms < min_ms:
            min_ms = ts_ms
        if max_ms is None or ts_ms > max_ms:
            max_ms = ts_ms
    return min_ms, max_ms
