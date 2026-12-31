from __future__ import annotations

import json
import os

import psycopg


def main() -> None:
    dsn = os.getenv("DATABASE_URL", "")
    if not dsn:
        print(json.dumps({"ok": False, "error": "DATABASE_URL missing"}))
        return

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("set statement_timeout = 0")

            # purge legacy inline payloads when file path exists
            cur.execute(
                """
                update raw_detail_snapshots
                set payload_html = null
                where payload_path is not null
                  and payload_html is not null
                """
            )
            detail_purged = cur.rowcount

            cur.execute(
                """
                update raw_rss_snapshots
                set payload_xml = null
                where payload_path is not null
                  and payload_xml is not null
                """
            )
            rss_purged = cur.rowcount

            # optional: shrink oversized summary
            cur.execute(
                """
                update opportunity_attachments
                set summary = left(summary, 1200)
                where summary is not null and length(summary) > 1200
                """
            )
            summary_trimmed = cur.rowcount

    print(json.dumps({"ok": True, "detail_purged": detail_purged, "rss_purged": rss_purged, "summary_trimmed": summary_trimmed}))


if __name__ == "__main__":
    main()
