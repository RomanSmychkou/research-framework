# Research Framework

Docker-first Python/Rust framework for reproducible market-microstructure
research, feature/target computation, and leakage-aware dataset preparation.

## Happy path

The happy path is the one supported demonstration workflow. It builds the
Python/Rust image, starts ClickHouse and PostgreSQL, runs the test and Ruff
quality gates, ingests raw data, computes entities, and writes chunked Parquet
artifacts.

### 1. Download raw data once

Bybit public-trade and order-book history is downloaded by in-repo scripts.
No sibling `bybit-parser` checkout is required. The default demonstration
covers five calendar days, from 2025-08-21 through 2025-08-25 inclusive:

```bash
python scripts/download_bybit_history.py BTCUSDT --source both --start 2025-08-21 --end 2025-08-25
```

The launcher writes a flat layout under `data_storage/raw_history/{spot_pt,spot_ob}`.
Downloading is intentionally separate from the pipeline and is not repeated
by the happy path or project reset.

### 2. Run the pipeline

```bash
docker compose run --rm --build app ./scripts/run_happy_path.sh BTCUSDT
```

Rust UDFs compile inside Docker; no host Rust, C compiler, or `maturin`
installation is required. The default compute batch limit is 10 million rows.
For a smaller machine, pass a lower limit:

```bash
docker compose run --rm --build app ./scripts/run_happy_path.sh BTCUSDT 1000000
```

### Reset and rerun

To recreate both databases and derived Parquet output while keeping downloaded
raw files:

```bash
./scripts/project-reinit.sh BTCUSDT
```

`--skip-upload` is an optional fallback for rerunning downstream stages against
already initialized databases. It is not part of the primary happy path.

## Project map

- `active_declarations/` — certified feature and target definitions.
- `scripts/` — ingestion, chunking, computation, transfer, and extraction entrypoints.
- `src/` — domain model, storage adapters, and pipeline implementation.
- `rust/extractors/` — native Parquet extractors built by Docker.
- `public_docs/` — curated architecture, data-layout, and roadmap documentation.

See [`public_docs/README.md`](public_docs/README.md) for the documentation index.
