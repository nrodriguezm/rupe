"""Copy from collector.db to the database which days of each list were read whole, for the coverage that the tools declare."""
from __future__ import annotations

import sqlite3
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from rupe.collector.feed import CALLS, LOCAL, OUTCOMES, UTC_FORMAT

NAMES = {CALLS: "llamados", OUTCOMES: "resultados"}


def read(collector_db: Path) -> dict[str, list[tuple[str, str, str]]]:
    """Every unbroken run of whole days of each list: first day, last day, last reading. A day is whole when its list was read after the day ended and
    the pages it asked for were fetched. `rupe replay` calls it before it looks for files: a page fetched later may not be in the database yet."""
    if not collector_db.is_file():
        return {}
    state = sqlite3.connect(f"file:{collector_db}?mode=ro", uri=True, timeout=60)
    try:
        rows = state.execute("select lista, dia, leido_en from listas where completa = 1 order by lista, dia").fetchall()
    finally:
        state.close()
    runs: dict[str, list] = {}
    for lista, dia, at in rows:
        if datetime.strptime(at, UTC_FORMAT).replace(tzinfo=UTC).astimezone(LOCAL).date() <= date.fromisoformat(dia):
            continue           # read before the day was over
        day, mine = date.fromisoformat(dia), runs.setdefault(NAMES[lista], [])
        if mine and day - mine[-1][1] == timedelta(days=1):
            mine[-1][1:] = [day, max(mine[-1][2], at)]
        else:
            mine.append([day, day, at])
    return {lista: [(a.isoformat(), b.isoformat(), at) for a, b, at in mine] for lista, mine in runs.items()}


def write(conn, runs: dict) -> dict:
    """`recoleccion_tramos` has every run; `recoleccion`, the last one of each list."""
    conn.execute("delete from recoleccion")
    conn.execute("delete from recoleccion_tramos")
    conn.executemany("insert into recoleccion values (?,?,?,?)", [(lista, *mine[-1]) for lista, mine in runs.items()])
    conn.executemany("insert into recoleccion_tramos values (?,?,?,?)", [(lista, *run) for lista, mine in runs.items() for run in mine])
    conn.commit()
    return {lista: list(mine[-1][:2]) for lista, mine in runs.items()}


def update(conn, collector_db: Path) -> dict:
    return write(conn, runs) if (runs := read(collector_db)) else {}
