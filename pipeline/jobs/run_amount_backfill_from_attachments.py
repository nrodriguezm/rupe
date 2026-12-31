from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import get_conn
from pipeline.transforms.normalize_opportunities import _amount_from_text


def candidates(conn, limit: int = 8000):
    q = """
    select o.id, o.external_id, coalesce(a.extracted_text,'')
    from opportunities o
    join opportunity_attachments a on a.opportunity_id = o.id
    where o.amount is null
      and a.extracted_text is not null
      and length(a.extracted_text) > 0
    order by o.id desc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def main() -> None:
    scanned = 0
    updated = 0

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute('set statement_timeout = 0')

        rows = candidates(conn)
        best = {}
        for oid, ext, txt in rows:
            scanned += 1
            amt, cur = _amount_from_text(txt)
            if amt is not None:
                prev = best.get(oid)
                if prev is None or amt > prev[0]:
                    best[oid] = (amt, cur)

        with conn.cursor() as cur:
            for oid, (amt, curcode) in best.items():
                cur.execute(
                    "update opportunities set amount=%s, currency=coalesce(currency,%s), last_seen_at=now() where id=%s",
                    (amt, curcode, oid),
                )
                updated += 1

    print(json.dumps({"ok": True, "scanned": scanned, "updated": updated}, ensure_ascii=False))


if __name__ == "__main__":
    main()
