from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.collectors.compras_details import parse_detail
from pipeline.db import get_conn
from pipeline.transforms.normalize_opportunities import parse_uy_dt


def rows_to_fix(conn, limit: int = 5000):
    q = """
    select distinct on (o.external_id)
      o.external_id, r.payload_path
    from opportunities o
    join raw_detail_snapshots r on r.external_id = o.external_id
    where o.publish_at is null
    order by o.external_id, r.fetched_at desc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def main() -> None:
    scanned = 0
    updated_pub = 0
    updated_dead = 0

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute('set statement_timeout = 0')
            cur.execute("set lock_timeout = '2s'")

        rows = rows_to_fix(conn)
        for ext_id, path in rows:
            scanned += 1
            p = ROOT / path
            if not p.exists():
                continue
            html = p.read_text(encoding='utf-8', errors='replace')
            d = parse_detail(html, ext_id)
            pub_dt = parse_uy_dt(d.published_text or "")
            dead_dt = parse_uy_dt(d.deadline_text or "")
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        update opportunities
                        set publish_at = coalesce(%s, publish_at),
                            deadline_at = coalesce(%s, deadline_at),
                            last_seen_at = now()
                        where external_id = %s
                        """,
                        (pub_dt, dead_dt, ext_id),
                    )
                if pub_dt:
                    updated_pub += 1
                if dead_dt:
                    updated_dead += 1
            except Exception:
                conn.rollback()
                continue

    print(json.dumps({"ok": True, "scanned": scanned, "updated_publish": updated_pub, "updated_deadline": updated_dead}, ensure_ascii=False))


if __name__ == "__main__":
    main()
