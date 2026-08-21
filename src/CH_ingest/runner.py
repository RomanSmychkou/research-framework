from __future__ import annotations

import os
import sys
import time
from functools import partial
from typing import Any

from CH_ingest.config import UploaderConfig, load_upload_config, save_upload_config
from CH_ingest.io_utils import _PendingUpload, _upload_one_file
from CH_ingest.parse_utils import parse_symbol
from quant_system import quant_env
from quant_system.logging_utils import stage_log as _stage_log
from quant_system.logging_utils import vprint
from quant_system.time_formatting import iso_range_utc

stage_log = partial(_stage_log, name="ch_ingest")


def run_upload(config: UploaderConfig) -> None:
    session_started_at = time.perf_counter()
    try:
        _run_upload(config, session_started_at)
    finally:
        try:
            config.client.disconnect()
        except Exception:
            pass


def _run_upload(config: UploaderConfig, session_started_at: float) -> None:
    data_folder = config.folder
    upload_manifest_path = config.config_path
    upload_manifest = load_upload_config(upload_manifest_path)
    uploaded_files_by_name: dict[str, Any] = upload_manifest.setdefault("files", {})

    gzip_filenames = sorted(
        filename
        for filename in os.listdir(data_folder)
        if filename.endswith(".csv.gz")
    )
    if not gzip_filenames:
        print(f"No *.csv.gz files in {data_folder}", file=sys.stderr)
        return

    if not config.quiet:
        clickhouse_target = f"{quant_env.CLICKHOUSE_DATABASE}.{config.table}"
        stage_log(
            f"{len(gzip_filenames)} files → {clickhouse_target} | "
            f"insert_batch_rows={config.insert_batch_rows:,} | "
            f"max_upload_rows={config.max_upload_rows}",
            quiet=config.quiet,
            t0=session_started_at,
        )

    symbols_filter = config.symbols
    scanned_file_count = 0
    uploaded_file_count = 0
    inserted_row_count = 0
    pending_uploads: list[_PendingUpload] = []

    for gzip_filename in gzip_filenames:
        gzip_path = data_folder / gzip_filename
        scanned_file_count += 1
        try:
            symbol = parse_symbol(gzip_path)
        except ValueError as parse_error:
            vprint(
                f"Skip {gzip_path.name}: {parse_error}",
                quiet=config.quiet,
                verbose=config.verbose,
            )
            continue

        if symbols_filter is not None and symbol not in symbols_filter:
            vprint(
                f"Skip (--symbols): {gzip_path.name} ({symbol})",
                quiet=config.quiet,
                verbose=config.verbose,
            )
            continue

        relative_gzip_filename = gzip_path.name
        if not config.force and relative_gzip_filename in uploaded_files_by_name:
            vprint(
                f"Skip (already in manifest): {relative_gzip_filename}",
                quiet=config.quiet,
                verbose=config.verbose,
            )
            continue

        pending_uploads.append(
            _PendingUpload(
                gz_path=gzip_path,
                symbol=symbol,
                rel_name=relative_gzip_filename,
            )
        )

    if not pending_uploads:
        print("No files to upload", file=sys.stderr)
        return

    for pending_upload in pending_uploads:
        remaining_row_count: int | None = None
        if config.max_upload_rows is not None:
            remaining_row_count = max(config.max_upload_rows - inserted_row_count, 0)
            if remaining_row_count == 0:
                break
        upload_outcome = _upload_one_file(
            config.client,
            pending_upload,
            insert_batch_rows=config.insert_batch_rows,
            start_ms=config.start_ms,
            max_rows=remaining_row_count,
            session_t0=session_started_at,
            database=quant_env.CLICKHOUSE_DATABASE,
            table=config.table,
            quiet=config.quiet,
            verbose=config.verbose,
            replace_range=config.replace_range,
        )
        if upload_outcome.error is not None:
            raise upload_outcome.error
        if upload_outcome.row_count <= 0:
            continue
        range_start_iso, range_end_iso = iso_range_utc(
            upload_outcome.min_ms,
            upload_outcome.max_ms,
        )
        uploaded_files_by_name[upload_outcome.rel_name] = {
            "start_date": range_start_iso,
            "end_date": range_end_iso,
        }
        save_upload_config(upload_manifest_path, upload_manifest)
        uploaded_file_count += 1
        inserted_row_count += upload_outcome.row_count
        if (
            config.max_upload_rows is not None
            and inserted_row_count >= config.max_upload_rows
        ):
            break

    if not config.quiet:
        print(
            "ClickHouse ingest [OK]: "
            f"scanned={scanned_file_count} "
            f"uploaded_files={uploaded_file_count} "
            f"inserted_rows={inserted_row_count}",
            flush=True,
        )
