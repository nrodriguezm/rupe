from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import get_conn


def cfg() -> dict:
    return {
        "api_key": os.getenv("GEMINI_API_KEY", ""),
        "model": os.getenv("GEMINI_MODEL", "gemini-2.0-flash-lite"),
        "limit": int(os.getenv("GEMINI_SUMMARY_LIMIT", "25")),
        "max_chars": int(os.getenv("GEMINI_SUMMARY_MAX_CHARS", "12000")),
    }


def pending_rows(conn, limit: int):
    q = """
    select id, external_id, file_name, extracted_text
    from opportunity_attachments
    where extracted_text is not null
      and length(extracted_text) > 200
      and (summary is null or length(summary)=0)
    order by id asc
    limit %s
    """
    with conn.cursor() as cur:
        cur.execute(q, (limit,))
        return cur.fetchall()


def call_gemini(api_key: str, model: str, text: str) -> str:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"
    prompt = (
        "Resume este documento de compras públicas en español, en 5-8 bullets. "
        "Incluye: objeto, organismo, montos (si aparecen), fechas clave, riesgos/requisitos. "
        "No inventes datos.\n\nDOCUMENTO:\n" + text
    )
    body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2, "maxOutputTokens": 350},
    }
    r = requests.post(url, json=body, timeout=60)
    r.raise_for_status()
    data = r.json()
    try:
        return data["candidates"][0]["content"]["parts"][0]["text"].strip()
    except Exception:
        return ""


def main() -> None:
    c = cfg()
    if not c["api_key"]:
        print(json.dumps({"ok": False, "error": "GEMINI_API_KEY missing"}, ensure_ascii=False))
        return

    done = 0
    errors = []

    with get_conn() as conn:
        rows = pending_rows(conn, c["limit"])
        for row_id, ext_id, fname, txt in rows:
            try:
                clipped = txt[: c["max_chars"]]
                summary = call_gemini(c["api_key"], c["model"], clipped)
                with conn.cursor() as cur:
                    cur.execute(
                        "update opportunity_attachments set summary=%s, updated_at=now() where id=%s",
                        (summary, row_id),
                    )
                done += 1
            except Exception as e:
                errors.append({"id": row_id, "external_id": ext_id, "file": fname, "error": str(e)[:220]})

    print(json.dumps({"ok": len(errors) == 0, "processed": done, "errors": errors[:10], "model": c["model"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
