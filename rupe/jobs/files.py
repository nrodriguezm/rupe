"""`rupe files`: index the attachment files on disk by publication (names and sizes only)."""
from __future__ import annotations

import json
import re
from itertools import product

from rupe import db, settings

_ID = re.compile(r"^(i?\d+)-")


def index(conn, raw) -> dict:
    rows = []
    for raw_dir, (folder, tipo) in product(settings.raw_dirs(raw), (("attachments", "original"), ("attachments_extracted", "original"),
                                                                    ("attachment_text", "texto"))):
        for path in (raw_dir / folder).rglob("*") if (raw_dir / folder).is_dir() else ():
            m = _ID.match(path.name)
            if m and path.is_file():
                rows.append((path.relative_to(raw_dir).as_posix(), m[1], tipo, path.stat().st_size))
    conn.execute("delete from archivos")
    conn.executemany("insert or replace into archivos values (?,?,?,?)", rows)
    conn.commit()
    return {t: sum(r[2] == t for r in rows) for t in ("original", "texto")}


def _cmd(args) -> int:
    conn = db.connect()
    with db.pipeline_run(conn, "files") as metrics:
        metrics.update(index(conn, args.raw))
    print(json.dumps(metrics))
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("files", help="index the attachment files on disk")
    p.add_argument("--raw")
    p.set_defaults(func=_cmd)
