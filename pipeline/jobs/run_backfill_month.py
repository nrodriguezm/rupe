from __future__ import annotations

import calendar
import json
import sys
from datetime import date
from pathlib import Path
from urllib.parse import quote_plus

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.collectors.compras_rss import fetch_items
from pipeline.db import get_conn
from pipeline.transforms.normalize_opportunities import normalize_listing_item
from pipeline.transforms.upsert_opportunities import upsert_many


def build_rss_url(d0: date, d1: date) -> str:
    r0 = f"{d0.isoformat()}+00:00:00"
    r1 = f"{d1.isoformat()}+23:59:59"
    return (
        "https://www.comprasestatales.gub.uy/consultas/rss/"
        "tipo-pub/ALL/tipo-fecha/PUB/orden/ORD_PUB/tipo-orden/DESC/"
        f"rango-fecha/{quote_plus(r0)}_{quote_plus(r1)}"
    )


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("Usage: run_backfill_month.py <year> <month>")

    year = int(sys.argv[1])
    month = int(sys.argv[2])
    last_day = calendar.monthrange(year, month)[1]
    d0 = date(year, month, 1)
    d1 = date(year, month, last_day)

    url = build_rss_url(d0, d1)
    items = fetch_items(url=url, limit=4000)

    normalized = []
    for it in items:
        obj = {
            "external_id": it.external_id,
            "title": it.title,
            "description": it.description,
            "published": it.published or "",
            "deadline": it.deadline or "",
            "status": "open",
        }
        normalized.append(normalize_listing_item(obj, it.source_url))

    with get_conn() as conn:
        n = upsert_many(conn, normalized)

    print(json.dumps({"ok": True, "year": year, "month": month, "fetched": len(items), "upserted": n}, ensure_ascii=False))


if __name__ == "__main__":
    main()
