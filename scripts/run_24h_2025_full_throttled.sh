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

# throttle knobs
SYNC_LIMIT_DEFAULT="${SYNC_LIMIT_DEFAULT:-100}"
SLEEP_BETWEEN_STEPS_SEC="${SLEEP_BETWEEN_STEPS_SEC:-20}"
SLEEP_BETWEEN_MONTHS_SEC="${SLEEP_BETWEEN_MONTHS_SEC:-90}"
SLEEP_BETWEEN_CYCLES_SEC="${SLEEP_BETWEEN_CYCLES_SEC:-900}"

END_EPOCH=$(( $(date +%s) + 24*60*60 ))

echo "[24h-2025-full] start $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h-2025-full.log"

while [ "$(date +%s)" -lt "$END_EPOCH" ]; do
  for M in 1 2 3 4 5 6 7 8 9 10 11 12; do
    TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
    echo "[$TS] month $M start" | tee -a "$LOG_DIR/worker-24h-2025-full.log"

    "$PY" "$ROOT/pipeline/jobs/run_backfill_month_paginated.py" 2025 "$M" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_capture_raw_details.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_details_enrich.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_replay_from_raw.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_attachment_ingest.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    SYNC_LIMIT="$SYNC_LIMIT_DEFAULT" "$PY" "$ROOT/pipeline/jobs/run_sync_storage.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_open_calls_refresh.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_outcomes_extract.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true
    sleep "$SLEEP_BETWEEN_STEPS_SEC"

    "$PY" "$ROOT/pipeline/jobs/run_assignment_etl.py" >> "$LOG_DIR/worker-24h-2025-full.log" 2>&1 || true

    echo "[$TS] month $M end" | tee -a "$LOG_DIR/worker-24h-2025-full.log"

    [ "$(date +%s)" -ge "$END_EPOCH" ] && break
    sleep "$SLEEP_BETWEEN_MONTHS_SEC"
  done

  [ "$(date +%s)" -ge "$END_EPOCH" ] && break
  echo "[cycle] completed 1..12, sleeping before next cycle" | tee -a "$LOG_DIR/worker-24h-2025-full.log"
  sleep "$SLEEP_BETWEEN_CYCLES_SEC"
done

echo "[24h-2025-full] end $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/worker-24h-2025-full.log"
