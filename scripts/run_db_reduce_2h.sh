#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG="$ROOT/logs/db-reduce-2h.log"
mkdir -p "$ROOT/logs"

if [ -f "$ROOT/.env" ]; then
  set -a
  source "$ROOT/.env"
  set +a
fi

PY="$ROOT/.venv/bin/python"
END=$(( $(date +%s) + 2*60*60 ))

echo "[start] $(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$LOG"
while [ "$(date +%s)" -lt "$END" ]; do
  TEXT_MIGRATE_LIMIT=500 "$PY" "$ROOT/pipeline/jobs/run_migrate_text_to_storage.py" >> "$LOG" 2>&1 || true
  sleep 20
done
"$PY" "$ROOT/pipeline/jobs/run_purge_legacy_raw_columns.py" >> "$LOG" 2>&1 || true
"$PY" - <<'PY' >> "$LOG" 2>&1
import os, psycopg, json
with psycopg.connect(os.environ['DATABASE_URL']) as conn:
  with conn.cursor() as cur:
    cur.execute('select count(*) from opportunity_attachments where extracted_text is not null and length(extracted_text)>0')
    inline_txt=cur.fetchone()[0]
    cur.execute('select count(*) from opportunity_attachments where extracted_text_path is not null')
    path_txt=cur.fetchone()[0]
    cur.execute('select coalesce(sum(extracted_text_bytes),0) from opportunity_attachments where extracted_text_path is not null')
    moved=cur.fetchone()[0]
print(json.dumps({'inline_text_remaining':inline_txt,'text_migrated_to_path':path_txt,'migrated_bytes':int(moved)}))
PY

echo "[end] $(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$LOG"
