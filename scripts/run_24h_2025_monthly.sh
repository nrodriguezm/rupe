#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="$ROOT/logs"
mkdir -p "$LOG_DIR"

if [ -x "$ROOT/.venv/bin/python" ]; then
  PY="$ROOT/.venv/bin/python"
else
  PY="python3"
fi

if [ -f "$ROOT/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT/.env"
  set +a
fi

END_EPOCH=$(( $(date +%s) + 24*60*60 ))

echo "[24h-2025] start $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h-2025.log"

while [ "$(date +%s)" -lt "$END_EPOCH" ]; do
  for M in 1 2 3 4 5 6 7 8 9 10 11 12; do
    TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
    echo "[$TS] backfill 2025-$M start" | tee -a "$LOG_DIR/worker-24h-2025.log"

    "$PY" "$ROOT/pipeline/jobs/run_backfill_month.py" 2025 "$M" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true
    "$PY" "$ROOT/pipeline/jobs/run_open_calls_refresh.py" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true
    "$PY" "$ROOT/pipeline/jobs/run_assignment_etl.py" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true

    # keep attachment/raw processing in step
    "$PY" "$ROOT/pipeline/jobs/run_capture_raw_details.py" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true
    "$PY" "$ROOT/pipeline/jobs/run_attachment_ingest.py" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true
    SYNC_LIMIT=200 "$PY" "$ROOT/pipeline/jobs/run_sync_storage.py" >> "$LOG_DIR/worker-24h-2025.log" 2>&1 || true

    echo "[$TS] backfill 2025-$M end" | tee -a "$LOG_DIR/worker-24h-2025.log"

    [ "$(date +%s)" -ge "$END_EPOCH" ] && break
  done
  sleep $((20*60))
done

echo "[24h-2025] end $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h-2025.log"
