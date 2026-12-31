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

while true; do
  TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  echo "[$TS] snapshot" >> "$LOG_DIR/progress-8h.log"
  REPO_ROOT="$ROOT" "$PY" "$ROOT/pipeline/jobs/run_progress_snapshot.py" >> "$LOG_DIR/progress-8h.log" 2>&1 || true
  sleep $((8*60*60))
done
