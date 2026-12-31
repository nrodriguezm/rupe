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

END_EPOCH=$(( $(date +%s) + 48*60*60 ))

echo "[monitor-2024] start $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/monitor-2024-hourly.log"

while [ "$(date +%s)" -lt "$END_EPOCH" ]; do
  TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  {
    echo "[$TS] hourly status"
    "$PY" - <<'PY'
import os, json, psycopg
from datetime import datetime, timezone

dsn=os.getenv('DATABASE_URL')
out={'ts': datetime.now(timezone.utc).isoformat()}
if not dsn:
  out['ok']=False
  out['error']='DATABASE_URL missing'
  print(json.dumps(out,ensure_ascii=False))
  raise SystemExit

with psycopg.connect(dsn) as conn:
  with conn.cursor() as cur:
    cur.execute("select count(*) from opportunities")
    out['opportunities_total']=cur.fetchone()[0]
    cur.execute("select count(*) from opportunities where publish_at >= '2024-01-01' and publish_at < '2025-01-01'")
    out['publish_2024_rows']=cur.fetchone()[0]
    cur.execute("select count(*) from raw_detail_snapshots")
    out['raw_detail_total']=cur.fetchone()[0]
    cur.execute("select count(*) from opportunity_attachments")
    out['attachments_total']=cur.fetchone()[0]
    cur.execute("select count(*) from attachment_specs")
    out['specs_total']=cur.fetchone()[0]
print(json.dumps(out,ensure_ascii=False))
PY
  } >> "$LOG_DIR/monitor-2024-hourly.log" 2>&1

  sleep $((60*60))
done

echo "[monitor-2024] end $(date -u +"%Y-%m-%dT%H:%M:%SZ")" | tee -a "$LOG_DIR/monitor-2024-hourly.log"
