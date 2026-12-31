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

echo "[24h] start $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h.log"

while [ "$(date +%s)" -lt "$END_EPOCH" ]; do
  TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  echo "[$TS] cycle start" | tee -a "$LOG_DIR/worker-24h.log"

  "$PY" "$ROOT/pipeline/jobs/run_rss_etl.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_capture_raw_details.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_details_enrich.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_replay_from_raw.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_attachment_ingest.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  SYNC_LIMIT=200 "$PY" "$ROOT/pipeline/jobs/run_sync_storage.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_open_calls_refresh.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_outcomes_extract.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true
  "$PY" "$ROOT/pipeline/jobs/run_assignment_etl.py" >> "$LOG_DIR/worker-24h.log" 2>&1 || true

  echo "[$TS] cycle end" | tee -a "$LOG_DIR/worker-24h.log"
  sleep $((30*60))
done

echo "[24h] end $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h.log"
