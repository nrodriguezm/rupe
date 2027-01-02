"""What the collector did and what is left: <data>/collector.db, apart from rupe.db, which it only reads."""
from __future__ import annotations

import sqlite3
from pathlib import Path

_SCHEMA = """
create table if not exists listas (        -- days whose list of publications was read completely
  lista     text not null,                 -- ALL (calls, by the day of the call) | ADJ (outcomes, by the day of the outcome)
  dia       text not null,
  listadas  integer not null,
  leido_en  text not null,
  completa  integer not null default 0,    -- 1 once the pages that it asked for were fetched; a later reading keeps it, unless the day was not over at the last one
  primary key (lista, dia)
);
create table if not exists paginas (       -- one row per page ever wanted
  tipo        text not null,               -- detalle | items | ampliacion
  id          text not null,
  pagina      integer not null default 1,
  estado      text not null default 'pendiente',   -- pendiente | ok | ausente | ilegible
  motivo      text not null,               -- nueva | modificada | abierta | lineas | ampliacion
  pedida_en   text,                        -- UTC, last time it was fetched
  clase       text,                        -- llamado | resultado, in the last fetch
  relecturas  integer not null default 0,  -- times it was fetched again as an open call and was still open
  sha256      text,
  path        text,                        -- relative to the collector's raw directory
  primary key (tipo, id, pagina)
);
create index if not exists paginas_estado on paginas(estado);
create table if not exists meta (clave text primary key, valor text);
"""


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.executescript("pragma journal_mode = wal;" + _SCHEMA)
    return conn


def get_meta(conn, clave: str, default: str = "") -> str:
    row = conn.execute("select valor from meta where clave = ?", (clave,)).fetchone()
    return row[0] if row else default


def set_meta(conn, clave: str, valor) -> None:
    conn.execute("insert or replace into meta values (?,?)", (clave, str(valor)))
    conn.commit()


def want(conn, tipo: str, id_: str, motivo: str, pagina: int = 1) -> None:
    """Queue a page, or queue it again."""
    conn.execute("insert into paginas (tipo, id, pagina, motivo) values (?,?,?,?) "
                 "on conflict do update set estado = 'pendiente', motivo = excluded.motivo", (tipo, id_, pagina, motivo))
