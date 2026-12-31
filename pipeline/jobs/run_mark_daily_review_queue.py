from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import get_conn


def main() -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                create table if not exists daily_review_queue (
                  id bigserial primary key,
                  opportunity_id bigint not null references opportunities(id) on delete cascade,
                  external_id text not null,
                  reason text not null,
                  active boolean default true,
                  created_at timestamptz default now(),
                  updated_at timestamptz default now(),
                  unique (opportunity_id, reason)
                )
                """
            )

            # open calls: pending assignment/outcome evolution
            cur.execute(
                """
                insert into daily_review_queue (opportunity_id, external_id, reason, active, updated_at)
                select o.id, o.external_id, 'open_call_followup', true, now()
                from opportunities o
                where o.status = 'open'
                on conflict (opportunity_id, reason)
                do update set active=true, updated_at=now()
                """
            )
            open_marked = cur.rowcount

            # closed calls with no extracted outcome yet
            cur.execute(
                """
                insert into daily_review_queue (opportunity_id, external_id, reason, active, updated_at)
                select o.id, o.external_id, 'closed_missing_outcome', true, now()
                from opportunities o
                left join opportunity_outcomes oo on oo.opportunity_id = o.id
                where o.status = 'closed'
                  and oo.id is null
                on conflict (opportunity_id, reason)
                do update set active=true, updated_at=now()
                """
            )
            closed_marked = cur.rowcount

            # amount still missing
            cur.execute(
                """
                insert into daily_review_queue (opportunity_id, external_id, reason, active, updated_at)
                select o.id, o.external_id, 'missing_amount', true, now()
                from opportunities o
                where o.amount is null
                on conflict (opportunity_id, reason)
                do update set active=true, updated_at=now()
                """
            )
            amount_marked = cur.rowcount

            cur.execute("select reason, count(*) from daily_review_queue where active=true group by 1 order by 2 desc")
            dist = cur.fetchall()

    print(json.dumps({
        "ok": True,
        "open_marked": open_marked,
        "closed_marked": closed_marked,
        "amount_marked": amount_marked,
        "active_distribution": dist,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
