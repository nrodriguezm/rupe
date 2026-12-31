from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import get_conn

SPEC_HINTS = [
    "item", "ítem", "renglón", "renglon", "especific", "modelo", "marca",
    "servicio", "suministro", "unidad", "cantidad", "plazo", "garant",
    "norma", "requisito", "alcance", "objeto",
]

QTY_RE = re.compile(r"\b\d+[\.,]?\d*\s*(unidades?|u\.?|kg|lts?|litros?|m2|m3|horas?)\b", re.IGNORECASE)


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            create table if not exists attachment_specs (
              id bigserial primary key,
              opportunity_id bigint references opportunities(id) on delete cascade,
              attachment_id bigint references opportunity_attachments(id) on delete cascade,
              external_id text not null,
              spec_text text not null,
              spec_type text,
              confidence numeric,
              source text default 'attachment_text',
              created_at timestamptz default now(),
              unique (attachment_id, spec_text)
            )
            """
        )


def classify(line: str) -> tuple[str, float]:
    l = line.lower()
    if QTY_RE.search(line):
        return "item_qty", 0.8
    if any(k in l for k in ["servicio", "mantenimiento", "limpieza", "instalación", "instalacion"]):
        return "service_spec", 0.7
    if any(k in l for k in ["modelo", "marca", "norma", "especific", "requisito"]):
        return "product_spec", 0.75
    return "generic_spec", 0.55


def extract_specs(text: str, max_lines: int = 80) -> list[tuple[str, str, float]]:
    lines = []
    for raw in re.split(r"[\n\r]+", text or ""):
        line = re.sub(r"\s+", " ", raw).strip(" -\t")
        if len(line) < 20 or len(line) > 260:
            continue
        low = line.lower()
        if any(k in low for k in SPEC_HINTS) or QTY_RE.search(line):
            stype, conf = classify(line)
            lines.append((line, stype, conf))
        if len(lines) >= max_lines:
            break
    return lines


def pending_attachments(conn, limit: int = 200):
    q = """
    select a.id, a.opportunity_id, a.external_id, a.extracted_text
    from opportunity_attachments a
    left join attachment_specs s on s.attachment_id = a.id
    where a.extracted_text is not null
      and length(a.extracted_text) > 120
      and s.id is null
    order by a.id asc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def insert_specs(conn, attachment_id: int, opportunity_id: int, external_id: str, rows: list[tuple[str, str, float]]) -> int:
    if not rows:
        return 0
    q = """
    insert into attachment_specs (opportunity_id, attachment_id, external_id, spec_text, spec_type, confidence)
    values (%s,%s,%s,%s,%s,%s)
    on conflict (attachment_id, spec_text) do nothing
    """
    with conn.cursor() as cur:
        cur.executemany(q, [(opportunity_id, attachment_id, external_id, t, st, c) for t, st, c in rows])
        return cur.rowcount


def main() -> None:
    scanned = 0
    inserted = 0

    with get_conn() as conn:
        ensure_schema(conn)
        rows = pending_attachments(conn, limit=300)
        for aid, oid, ext, txt in rows:
            scanned += 1
            specs = extract_specs(txt)
            inserted += insert_specs(conn, aid, oid, ext, specs)

    print(json.dumps({"ok": True, "attachments_scanned": scanned, "specs_inserted": inserted}, ensure_ascii=False))


if __name__ == "__main__":
    main()
