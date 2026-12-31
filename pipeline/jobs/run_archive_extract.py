from __future__ import annotations

import hashlib
import json
import os
import zipfile
from datetime import datetime, UTC
from pathlib import Path

from pypdf import PdfReader

try:
    import py7zr  # type: ignore
except Exception:
    py7zr = None

import sys
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import get_conn

EXTRACT_ROOT = ROOT / "raw_storage" / "attachments_extracted"


def pending_archives(conn, limit: int = 100):
    q = """
    select id, opportunity_id, external_id, file_url, storage_path, file_name
    from opportunity_attachments
    where extraction_status = 'queued_archive'
      and storage_path is not null
    order by id asc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def save_bytes(external_id: str, name: str, blob: bytes) -> str:
    now = datetime.now(UTC)
    h = hashlib.sha256(blob).hexdigest()[:20]
    safe = name.replace("/", "_").replace("\\", "_")
    outdir = EXTRACT_ROOT / f"{now.year:04d}" / f"{now.month:02d}" / f"{now.day:02d}"
    outdir.mkdir(parents=True, exist_ok=True)
    p = outdir / f"{external_id}-{h}-{safe}"
    p.write_bytes(blob)
    return str(p.relative_to(ROOT))


def extract_pdf_text(path: Path) -> str:
    try:
        r = PdfReader(str(path))
        txt = []
        for pg in r.pages[:20]:
            txt.append(pg.extract_text() or "")
        return "\n".join(txt).replace("\x00", "").strip()
    except Exception:
        return ""


def insert_child(conn, parent, entry_name: str, rel_path: str, blob: bytes):
    aid, opp_id, ext_id, file_url, _storage_path, _file_name = parent
    low = entry_name.lower()
    mime = "application/pdf" if low.endswith('.pdf') else None
    status = "ok" if low.endswith('.pdf') else "none"
    text = extract_pdf_text(ROOT / rel_path) if low.endswith('.pdf') else None
    if text == "":
        status = "none"
        text = None
    summary = (text[:600] if text else None)
    file_hash = hashlib.sha256(blob).hexdigest()

    child_url = f"{file_url}#entry={entry_name}"
    q = """
    insert into opportunity_attachments (
      opportunity_id, external_id, file_url, file_name, mime_type, file_size_bytes,
      file_hash, storage_path, downloaded_at, extraction_status, extracted_text, summary, updated_at
    ) values (%s,%s,%s,%s,%s,%s,%s,%s,now(),%s,%s,%s,now())
    on conflict (external_id,file_url)
    do update set
      file_name=excluded.file_name,
      mime_type=excluded.mime_type,
      file_size_bytes=excluded.file_size_bytes,
      file_hash=excluded.file_hash,
      storage_path=excluded.storage_path,
      extraction_status=excluded.extraction_status,
      extracted_text=excluded.extracted_text,
      summary=excluded.summary,
      updated_at=now()
    """
    with conn.cursor() as cur:
        cur.execute(q, (opp_id, ext_id, child_url, entry_name, mime, len(blob), file_hash, rel_path, status, text, summary))


def mark_done(conn, attachment_id: int, status: str):
    with conn.cursor() as cur:
        cur.execute("update opportunity_attachments set extraction_status=%s, updated_at=now() where id=%s", (status, attachment_id))


def process_zip(conn, parent, path: Path):
    count = 0
    with zipfile.ZipFile(path, 'r') as zf:
        for name in zf.namelist()[:200]:
            if name.endswith('/'):
                continue
            try:
                blob = zf.read(name)
            except Exception:
                continue
            rel = save_bytes(parent[2], name, blob)
            insert_child(conn, parent, name, rel, blob)
            count += 1
    return count


def process_7z(conn, parent, path: Path):
    if py7zr is None:
        return -1
    count = 0
    with py7zr.SevenZipFile(path, mode='r') as z:
        names = z.getnames()[:200]
        extracted = z.read(names)
        for name, bio in extracted.items():
            try:
                blob = bio.read()
            except Exception:
                continue
            rel = save_bytes(parent[2], name, blob)
            insert_child(conn, parent, name, rel, blob)
            count += 1
    return count


def main() -> None:
    done = 0
    children = 0
    errs = []
    with get_conn() as conn:
        rows = pending_archives(conn, limit=int(os.getenv('ARCHIVE_EXTRACT_LIMIT', '50')))
        for parent in rows:
            aid, _opp, ext, _url, storage_path, fname = parent
            p = ROOT / storage_path
            if not p.exists():
                mark_done(conn, aid, 'archive_missing')
                continue
            low = (fname or p.name).lower()
            try:
                c = 0
                if low.endswith('.zip'):
                    c = process_zip(conn, parent, p)
                elif low.endswith('.7z'):
                    c = process_7z(conn, parent, p)
                    if c == -1:
                        mark_done(conn, aid, 'archive_7z_support_missing')
                        continue
                else:
                    mark_done(conn, aid, 'archive_unsupported')
                    continue
                mark_done(conn, aid, 'archive_processed')
                done += 1
                children += max(c, 0)
            except Exception as e:
                errs.append({'id': aid, 'external_id': ext, 'error': str(e)[:220]})
                mark_done(conn, aid, 'archive_error')

    print(json.dumps({'ok': True, 'archives_processed': done, 'children_created': children, 'errors': errs[:10]}, ensure_ascii=False))


if __name__ == '__main__':
    main()
