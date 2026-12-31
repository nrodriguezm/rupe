from __future__ import annotations

import json
import re
import sys
from datetime import datetime, UTC
from pathlib import Path
from urllib.parse import quote_plus

import requests

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.collectors.compras_details import DETAIL_PREFIX, fetch_html, parse_detail
from pipeline.db import get_conn
from pipeline.transforms.normalize_opportunities import normalize_listing_item
from pipeline.transforms.upsert_opportunities import upsert_many

HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.comprasestatales.gub.uy/"}
ID_RE = re.compile(r"/consultas/detalle/mostrar-llamado/1/id/([^\"']+)")


def base_url(year: int, month: int) -> str:
    from calendar import monthrange
    d1 = monthrange(year, month)[1]
    r0 = f"{year:04d}-{month:02d}-01+00:00:00"
    r1 = f"{year:04d}-{month:02d}-{d1:02d}+23:59:59"
    return (
        "https://www.comprasestatales.gub.uy/consultas/buscar/"
        "tipo-pub/ALL/tipo-fecha/PUB/orden/ORD_PUB/tipo-orden/DESC/"
        f"rango-fecha/{quote_plus(r0)}_{quote_plus(r1)}"
    )


def discover_ids(year: int, month: int, max_pages: int = 1500) -> list[str]:
    base = base_url(year, month)
    seen: set[str] = set()
    ordered: list[str] = []
    repeat_sig = 0
    last_sig = None

    for p in range(1, max_pages + 1):
        url = base if p == 1 else f"{base}/page/{p}"
        r = requests.get(url, headers=HEADERS, timeout=50)
        r.raise_for_status()
        ids = list(dict.fromkeys(ID_RE.findall(r.text)))
        sig = tuple(ids)
        if sig == last_sig:
            repeat_sig += 1
        else:
            repeat_sig = 0
            last_sig = sig
        if repeat_sig >= 3:
            break

        for i in ids:
            if i not in seen:
                seen.add(i)
                ordered.append(i)

    return ordered


def existing_ids(conn, ids: list[str]) -> set[str]:
    if not ids:
        return set()
    with conn.cursor() as cur:
        cur.execute("select external_id from opportunities where external_id = any(%s)", (ids,))
        return {r[0] for r in cur.fetchall()}


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("Usage: run_backfill_month_paginated.py <year> <month>")

    year = int(sys.argv[1])
    month = int(sys.argv[2])

    ids = discover_ids(year, month)
    normalized = []

    with get_conn() as conn:
        already = existing_ids(conn, ids)
    missing = [i for i in ids if i not in already]

    for ext in missing:
        try:
            html = fetch_html(DETAIL_PREFIX + ext)
            d = parse_detail(html, ext)
            item = {
                "external_id": ext,
                "title": d.title or f"Llamado {ext}",
                "description": d.body_text,
                "published": d.published_text or "",
                "deadline": d.deadline_text or "",
                "status": "open",
                "buyer_name": d.buyer or d.organismo,
                "category": d.category,
                "amount": d.amount,
                "currency": d.currency,
            }
            normalized.append(normalize_listing_item(item, DETAIL_PREFIX + ext))
        except Exception:
            continue

    # chunked upserts with reconnects for long runs
    n = 0
    chunk = 200
    for i in range(0, len(normalized), chunk):
        part = normalized[i:i+chunk]
        try:
            with get_conn() as conn:
                n += upsert_many(conn, part)
        except Exception:
            continue

    print(json.dumps({
        "ok": True,
        "year": year,
        "month": month,
        "discovered_ids": len(ids),
        "missing_found": len(missing),
        "inserted": n,
        "ts": datetime.now(UTC).isoformat(),
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
