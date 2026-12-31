from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, UTC

import psycopg


def git_changes(repo: str) -> dict:
    def sh(cmd: str) -> str:
        p = subprocess.run(cmd, shell=True, cwd=repo, capture_output=True, text=True)
        return (p.stdout or p.stderr).strip()

    return {
        "head": sh("git rev-parse --short HEAD"),
        "branch": sh("git rev-parse --abbrev-ref HEAD"),
        "status_short": sh("git status --short | head -n 40"),
        "last_commit": sh("git log --oneline -n 1"),
    }


def db_metrics(dsn: str) -> dict:
    out = {}
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("select count(*) from opportunities")
            out["opportunities_total"] = cur.fetchone()[0]
            cur.execute("select count(*) from opportunities where publish_at is not null")
            out["publish_filled"] = cur.fetchone()[0]
            cur.execute("select count(*) from opportunities where amount is not null")
            out["amount_filled"] = cur.fetchone()[0]
            cur.execute("select count(*) from opportunity_attachments")
            out["attachments_total"] = cur.fetchone()[0]
            cur.execute("select count(*) from opportunity_attachments where extracted_text is not null and length(extracted_text)>0")
            out["attachments_with_text"] = cur.fetchone()[0]
            cur.execute("select count(*) from attachment_specs")
            out["specs_total"] = cur.fetchone()[0]
            cur.execute("select count(*) from raw_detail_snapshots")
            out["raw_detail_total"] = cur.fetchone()[0]
            cur.execute("select count(*) from raw_detail_snapshots where synced_at is not null")
            out["raw_detail_synced"] = cur.fetchone()[0]
            cur.execute("select count(*) from opportunity_outcomes")
            out["outcomes_total"] = cur.fetchone()[0]
    return out


def main() -> None:
    repo = os.getenv("REPO_ROOT", "/home/node/.openclaw/workspace/rupe")
    dsn = os.getenv("DATABASE_URL", "")
    if dsn:
        try:
            db = db_metrics(dsn)
        except Exception as e:
            db = {"error": str(e)}
    else:
        db = {"error": "DATABASE_URL missing"}

    payload = {
        "ts": datetime.now(UTC).isoformat(),
        "db": db,
        "git": git_changes(repo),
    }
    print(json.dumps(payload, ensure_ascii=False))


if __name__ == "__main__":
    main()
