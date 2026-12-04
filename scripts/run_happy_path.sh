#!/usr/bin/env bash

set -euo pipefail
export PYTHONIOENCODING=utf-8
export PYTHONUTF8=1

# Usage:
#   ./scripts/run_happy_path.sh [SYMBOL] [MAX_ROWS_BATCH] [--skip-upload]
# Example:
#   ./scripts/run_happy_path.sh BTCUSDT 10000000 --skip-upload

SYMBOL="BTCUSDT"
MAX_ROWS_BATCH="10000000"
SKIP_UPLOAD="false"
# Happy-path window: 2025-08-21 inclusive through 2025-08-26 exclusive (5 days).
START_DATE="2025-08-21T00:00:00Z"
END_DATE="2025-08-26T00:00:00Z"
UPLOAD_ROWS_LIMIT="10000000"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
if [[ -x "${ROOT}/.venv/Scripts/python.exe" ]]; then
  PYTHON="${ROOT}/.venv/Scripts/python.exe"
elif [[ -x "${ROOT}/.venv/bin/python" ]]; then
  PYTHON="${ROOT}/.venv/bin/python"
else
  PYTHON="python"
fi

POSITIONAL_INDEX=0
for arg in "$@"; do
  case "$arg" in
    --skip-upload)
      SKIP_UPLOAD="true"
      ;;
    *)
      POSITIONAL_INDEX=$((POSITIONAL_INDEX + 1))
      if [[ "${POSITIONAL_INDEX}" -eq 1 ]]; then
        SYMBOL="$arg"
      elif [[ "${POSITIONAL_INDEX}" -eq 2 ]]; then
        MAX_ROWS_BATCH="$arg"
      else
        echo "Unknown argument: $arg" >&2
        exit 1
      fi
      ;;
  esac
done

run_quality_gate() {
  local name="$1"
  shift
  echo "=== ${name} ==="
  "$@"
  echo "=== ${name}: ok ==="
}

# project-reinit.sh delegates here, so keep the quality gate in this single
# entrypoint and do not duplicate it in the wrapper.
run_quality_gate "pytest" "${PYTHON}" -m pytest
run_quality_gate "ruff" "${PYTHON}" -m ruff check .

FAILED_STEPS=()

run_step() {
  local name="$1"
  shift
  echo "=== ${name} ==="
  if "$@"; then
    echo "=== ${name}: ok ==="
  else
    local code=$?
    echo "=== ${name}: failed (exit ${code}), continuing ===" >&2
    FAILED_STEPS+=("${name} (exit ${code})")
  fi
}

echo "Running happy path for symbol=${SYMBOL}, max_rows_batch=${MAX_ROWS_BATCH}, skip_upload=${SKIP_UPLOAD}, start=${START_DATE}, end=${END_DATE}"

if [[ "${SKIP_UPLOAD}" != "true" ]]; then
  run_step "00_upload_pt.py" "${PYTHON}" ./scripts/clickhouse_tools/00_upload_pt.py --force --replace-range --symbols "${SYMBOL}" --max-upload-rows "${UPLOAD_ROWS_LIMIT}" --start "${START_DATE}"
  run_step "00_upload_ob.py" "${PYTHON}" ./scripts/clickhouse_tools/00_upload_ob.py --replace-range --symbols "${SYMBOL}" --start "${START_DATE}" --end "${END_DATE}"
else
  echo "Skipping ClickHouse ingest (00_upload_pt.py, 00_upload_ob.py)."
fi

run_step "01_check_catalog.py" "${PYTHON}" 01_check_catalog.py

run_step "02_chunks_marker.py" "${PYTHON}" 02_chunks_marker.py \
  --symbol "${SYMBOL}" \
  --start-date "${START_DATE}" \
  --end-date "${END_DATE}" \
  --n-chunks-united 2 \
  --tables-to-mark spot_trades \
  --debug --submit-ranges

run_step "04_chunks_truncating.py" "${PYTHON}" 04_chunks_truncating.py --symbol "${SYMBOL}" --chunk-types train

run_step "CH_compute_entities.py" "${PYTHON}" ./scripts/clickhouse_tools/CH_compute_entities.py \
  --symbol "${SYMBOL}" \
  --max-rows-batch "${MAX_ROWS_BATCH}" \
  --chunk-types train

run_step "05_data_transfer.py" "${PYTHON}" ./scripts/clickhouse_tools/05_data_transfer.py --symbol "${SYMBOL}" --chunk-types train

run_step "03_lazy_pq_extract.py" "${PYTHON}" 03_lazy_pq_extract.py \
  --symbol "${SYMBOL}" \
  --start "${START_DATE}" \
  --end "${END_DATE}" \
  --check-chunks-subtype train \
  --extract-chunks-subtypes train

if [[ "${#FAILED_STEPS[@]}" -eq 0 ]]; then
  echo "Happy path completed."
else
  echo "Happy path finished with ${#FAILED_STEPS[@]} failed step(s):" >&2
  printf '  - %s\n' "${FAILED_STEPS[@]}" >&2
  exit 1
fi
