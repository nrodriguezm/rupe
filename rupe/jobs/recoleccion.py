"""Copy from collector.db to the database how far each list was read, for the coverage that the tools declare."""
from __future__ import annotations

import sqlite3
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from rupe.collector.feed import CALLS, LOCAL, OUTCOMES, UTC_FORMAT

NAMES = {CALLS: "llamados", OUTCOMES: "resultados"}


def update(conn, collector_db: Path) -> dict:
    """The last unbroken run of days of each list. A day counts when its list was read after the day ended and its pages were fetched."""
    if not collector_db.is_file():
        return {}
    state = sqlite3.connect(f"file:{collector_db}?mode=ro", uri=True, timeout=60)
    try:
        pending = state.execute("select count(*) from paginas where estado = 'pendiente'").fetchone()[0]
        newest = state.execute("select lista, dia from listas order by leido_en desc, dia desc limit 1").fetchone()
        rows = state.execute("select lista, dia, leido_en from listas order by lista, dia").fetchall()
    finally:
        state.close()
    runs: dict[str, list] = {}
    closed = set()
    for lista, dia, read in rows:
        ended = datetime.strptime(read, UTC_FORMAT).replace(tzinfo=UTC).astimezone(LOCAL).date() > date.fromisoformat(dia)
        # the queue is emptied after each list, so what is pending is of the one read last
        if lista in closed or not ended or pending and (lista, dia) == newest:
            closed.add(lista)           # the run ends the day before
            continue
        day, run = date.fromisoformat(dia), runs.get(lista)
        if run and day - run[1] == timedelta(days=1):
            run[1], run[2] = day, max(run[2], read)
        else:
            runs[lista] = [day, day, read]
    conn.execute("delete from recoleccion")
    conn.executemany("insert into recoleccion values (?,?,?,?)",
                     [(NAMES[lista], a.isoformat(), b.isoformat(), read) for lista, (a, b, read) in runs.items()])
    conn.commit()
    return {NAMES[lista]: [a.isoformat(), b.isoformat()] for lista, (a, b, _) in runs.items()}
