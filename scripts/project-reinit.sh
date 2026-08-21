#!/usr/bin/env bash

# Recreate the Docker-first development databases and run the canonical pipeline.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker not found; install Docker Desktop and retry" >&2
  exit 1
fi

SYMBOL="${1:-BTCUSDT}"
MAX_ROWS_BATCH="${2:-10000000}"

if [[ "$#" -gt 2 ]]; then
  echo "Usage: ./scripts/project-reinit.sh [SYMBOL] [MAX_ROWS_BATCH]" >&2
  exit 2
fi

shopt -s nullglob
trade_files=("${ROOT}/data_storage/raw_history/spot_pt/"*.csv.gz)
orderbook_files=("${ROOT}/data_storage/raw_history/spot_ob/"*.data.zip)
shopt -u nullglob
if ((${#trade_files[@]} == 0 || ${#orderbook_files[@]} == 0)); then
  echo "Raw Bybit files are missing; run scripts/download_bybit_history.py first." >&2
  exit 2
fi

echo "Removing derived Parquet output..."
mkdir -p "${ROOT}/data_storage/parquet_files"
rm -rf -- "${ROOT}/data_storage/parquet_files/"*

echo "Recreating Docker database volumes..."
docker compose --profile app down --volumes --remove-orphans
docker compose up -d clickhouse postgresql

echo "Running the Docker happy path..."
docker compose run --rm --build app ./scripts/run_happy_path.sh \
  "${SYMBOL}" "${MAX_ROWS_BATCH}"

echo "Project reinitialization completed."
