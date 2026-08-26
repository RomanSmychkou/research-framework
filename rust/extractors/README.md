# Rust extractors

Low-latency ports of historical spot OB / PT extractors.

Python owns coverage / existence checks and builds `RequestedFile` jobs.
Rust extractors are **in-process native UDFs** (`extract_ob` / `extract_pt`)
plus optional CLI binaries for ad-hoc runs.

Schema knobs live in `crates/hive_parquet/src/scheme.rs`. Active Hive path is
chunk-oriented (`SCHEME.md` beside that crate). The public data-layout summary
is in [`public_docs/data-layout.md`](../../public_docs/data-layout.md).

## Build (CLI binaries)

```bash
cd rust/extractors
# Optional: if the user profile path is non-ASCII, point RUSTUP_HOME and
# CARGO_HOME at ASCII-only directories before invoking cargo.
cargo build --release -p extract_pt -p extract_ob
```

Host Windows GNU builds may copy `.cargo/config.toml.example` to
`.cargo/config.toml` when `gcc` and `ar` are on PATH. That file is gitignored
and excluded from the Docker build context so machine-specific linker paths
cannot leak into the image.

Binaries:

- `target/release/extract-pt`
- `target/release/extract-ob`

## Build (Python UDFs)

Docker-first build from repo root:

```bash
docker compose build app
```

The multi-stage Docker build compiles both crates with maturin and installs the
resulting wheels into the same Python runtime that executes the pipeline. No
host Rust, C compiler, or maturin installation is required.

Then, inside the application container or a matching Python environment:

```python
from domain import RequestedFile
import extract_ob
import extract_pt

stats_ob = extract_ob.extract(ob_files, force=False)   # GIL released for compute
stats_pt = extract_pt.extract(pt_files, force=False)
# -> {"rows": int, "files": int, "workers_used": int}
```

Boundary contract:

1. Under GIL: read `RequestedFile` fields → Rust structs (`PathBuf` + epoch-ms).
2. `allow_threads` / GIL release: coalesce paths, rayon inflate/parse/write.
3. No Python callbacks from worker threads.

Duplicate paths are coalesced (whole-file wins; else bounding `[min_start, max_end)`).

## Pipeline entry

`03_lazy_pq_extract.py` builds `RequestedFile` lists after coverage checks, then
calls `extract_ob.extract` → `extract_pt.extract` in that order.

```bash
python 03_lazy_pq_extract.py --sources both
python 03_lazy_pq_extract.py --sources ob --ob-topics 200 500
python 03_lazy_pq_extract.py --skip-extract   # preflight only
```

`--ob-topics` filters order-book input files by the numeric depth suffix in
names such as `2025-08-27_BTCUSDT_ob200.data.zip`. The default is `200`;
multiple values are allowed, for example `--ob-topics 200 500`. This is a
file-level filter: it does not inspect or filter individual JSONL rows.

## CLI usage (optional)

```bash
./target/release/extract-pt [folder] --symbols BTCUSDT --workers 4 --force \
  --start 2025-08-27 --end 2025-08-28 \
  --result-hash RH --chunk-subtype train --chunk-hash CH

./target/release/extract-ob [folder] --symbols BTCUSDT --workers 4 --force \
  --start 2025-08-27T00:00:00Z --end 2025-08-28T00:00:00Z \
  --result-hash RH --chunk-subtype train --chunk-hash CH
```

CLI scans a folder into `RequestedFile` jobs (same core as the UDF). Time bounds
match `quant_system.cli_helpers`: `--start` inclusive, `--end` exclusive.

Output path (both extractors):

```text
data_storage/parquet_files/result_hash={RH}/chunk_subtype={subtype}/chunk_hash={CH}/{ob|pt}.parquet
```

### extract-pt notes

- Payload schema / row-groups: `scheme.rs` (`SPOT_TRADES_ROWS_PER_GROUP` = **1_000_000**).
- Hot path: hand-rolled CSV byte scanner + `lexical-core` into columnar SoA buffers.
- Gzip inflate uses **libdeflate** (fallback: streaming `flate2`).
- set `EXTRACT_PT_PERF=1` for phase timings.
- Default allocator: `mimalloc`. Release profile uses thin LTO.

### extract-ob notes

- Payload schema / row-groups: `scheme.rs` (`SPOT_ORDERBOOK_ROWS_PER_GROUP` = **250_000**).
- Hot path: hand-rolled JSONL scanner; simd-json / serde_json only as fallback.
- ZIP inflate uses **libdeflate** (fallback: streaming `zip` crate).
- set `EXTRACT_OB_PERF=1` for phase timings.
- Default allocator: `mimalloc`. Release profile uses thin LTO.
