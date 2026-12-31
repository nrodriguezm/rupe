from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parents[2]
TEXT_ROOT = ROOT / "raw_storage" / "attachment_text"


def ensure_cols(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("alter table opportunity_attachments add column if not exists extracted_text_path text")
        cur.execute("alter table opportunity_attachments add column if not exists extracted_text_bytes bigint")


def rows_to_migrate(conn, limit: int):
    q = """
    select id, external_id, file_name, extracted_text
    from opportunity_attachments
    where extracted_text is not null
      and length(extracted_text) > 0
      and (extracted_text_path is null or extracted_text_path = '')
    order by id asc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def save_text(external_id: str, file_name: str, text: str) -> tuple[str, int]:
    TEXT_ROOT.mkdir(parents=True, exist_ok=True)
    safe = (file_name or "file").replace("/", "_").replace("\\", "_")
    rel = Path("raw_storage") / "attachment_text" / f"{external_id}-{safe}.txt"
    full = ROOT / rel
    full.parent.mkdir(parents=True, exist_ok=True)
    data = text.encode("utf-8", errors="replace")
    full.write_bytes(data)
    return str(rel), len(data)


def migrate_batch(conn, limit: int = 300) -> dict:
    rows = rows_to_migrate(conn, limit)
    migrated = 0
    bytes_written = 0
    for rid, ext, fname, txt in rows:
        rel, nbytes = save_text(ext, fname, txt)
        with conn.cursor() as cur:
            cur.execute(
                """
                update opportunity_attachments
                set extracted_text_path=%s,
                    extracted_text_bytes=%s,
                    extracted_text=null,
                    updated_at=now()
                where id=%s
                """,
                (rel, nbytes, rid),
            )
        migrated += 1
        bytes_written += nbytes
    return {"scanned": len(rows), "migrated": migrated, "bytes_written": bytes_written}


def main() -> None:
    dsn = os.getenv("DATABASE_URL", "")
    if not dsn:
        print(json.dumps({"ok": False, "error": "DATABASE_URL missing"}))
        return

    limit = int(os.getenv("TEXT_MIGRATE_LIMIT", "300"))
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("set statement_timeout = 0")
        ensure_cols(conn)
        res = migrate_batch(conn, limit=limit)

    print(json.dumps({"ok": True, **res}))


if __name__ == "__main__":
    main()
