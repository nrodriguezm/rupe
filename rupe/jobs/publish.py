"""`rupe publish`: the copy of the database that the HTTP server serves.

It is made from a snapshot, without the internal tables (documentos_personales, raw_files, raw_items, pipeline_runs),
with every C.I. number removed from the free text, and packed again, so that no deleted page is left in the file. A query
cannot get out of it what it does not hold. Run it after each load; the file is replaced in one step.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from pathlib import Path

from rupe import db, settings
from rupe.tools import core, privacy
from rupe.transforms.normalize import norm

# Ids, dates, addresses of files and RUTs: a masked digit would break them, and they are not free text.
_KEPT = frozenset("""id publicacion_id relacionada_id original_id release_id rut proveedor_rut identificacion source_url doc
    sha256 capturado descargado cargado_en generado fecha hora fecha_publicacion hora_publicacion fecha_resolucion fecha_compra recepcion_ofertas
    primera_fecha ultima_fecha cod_articulo comprador_cod codigo parser_version paquete archivo mes huecos""".split())


# Addresses of documents: a number is masked when it is a known one, also if that breaks the address.
_ADDRESSES = frozenset({"url", "documento_url"})
# Names of suppliers: no publication ids there, so a bare number of 6 or 7 digits that is a known C.I. is one.
_NAMES = frozenset({"nombre", "nombre_norm", "proveedor_nombre", "denominacion", "denominacion_norm"})


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _redact(conn, known: frozenset) -> int:
    """Mask the C.I. numbers of every text column. Returns how many values changed."""
    for name, mask in (("rupe_mask", privacy.mask_text), ("rupe_mask_name", privacy.mask_name), ("rupe_mask_address", privacy.mask_address)):
        conn.create_function(name, 1, lambda v, mask=mask: mask(v, known) if isinstance(v, str) else v, deterministic=True)
    conn.create_function("rupe_is_known", 1, lambda v: re.sub(r"\D", "", v or "") in known, deterministic=True)
    # An id of a supplier that is also the number of a person: hidden, and the row stays (the ids must remain different)
    changed = conn.execute("update proveedores set doc = 'oculto-' || id where tipo_doc <> 'RUT' and rupe_is_known(doc)").rowcount
    for table in sorted(core.PUBLIC_TABLES):
        for _, column, kind, *_ in conn.execute(f"pragma table_info({_quoted(table)})").fetchall():
            if column in _KEPT or kind.lower() != "text":
                continue
            c = _quoted(column)
            mask = "rupe_mask_address" if column in _ADDRESSES else "rupe_mask_name" if column in _NAMES else "rupe_mask"
            verb = "update or replace" if table == "proveedor_nombres" else "update"          # two spellings of a name may become one
            changed += conn.execute(f"{verb} {_quoted(table)} set {c} = {mask}({c}) where {c} glob '*[0-9]*' and {mask}({c}) <> {c}").rowcount
    return changed


def _rebuild_index(conn, table: str) -> None:
    """A new full-text index from the masked text: an updated one keeps the old words."""
    ddl = conn.execute("select sql from sqlite_master where name = ?", (table,)).fetchone()[0]
    columns = [r[1] for r in conn.execute(f"pragma table_info({table})")]
    conn.execute(f"create temp table textos_publicos as select rowid as n, {', '.join(f'rupe_mask({c}) as {c}' for c in columns)} from {table}")
    conn.execute(f"drop table {table}")
    conn.execute(ddl)
    conn.execute(f"insert into {table} (rowid, {', '.join(columns)}) select n, {', '.join(columns)} from temp.textos_publicos")
    conn.execute("drop table temp.textos_publicos")


def publish(source: Path, target: Path) -> dict:
    if source.resolve() == target.resolve():
        raise SystemExit("rupe publish: the copy cannot replace the database it is made from")
    known = privacy.known_ci_digits(source)          # raises when it cannot be read: no copy is better than an unmasked one
    target.parent.mkdir(parents=True, exist_ok=True)
    # Made next to the source, never in the directory that the server sees: until the end it holds everything.
    staging = source.resolve().parent / ".publish"
    staging.mkdir(mode=0o700, exist_ok=True)
    partial = staging / target.name
    for leftover in staging.iterdir():
        leftover.unlink()
    try:
        origin = sqlite3.connect(f"file:{source.resolve()}?mode=ro", uri=True, timeout=60)
        origin.execute("vacuum into ?", (str(partial),))
        origin.close()
        conn = sqlite3.connect(partial, isolation_level=None)
        conn.create_function("rupe_norm", 1, norm, deterministic=True)
        conn.execute("pragma journal_mode = off")
        conn.execute("pragma foreign_keys = off")
        conn.execute("pragma temp_store = file")
        for table in core.INTERNAL_TABLES:
            conn.execute(f"drop table if exists {table}")
        masked = _redact(conn, known)
        conn.execute("update publicaciones set raw_path = ''")        # a path of this machine
        for table in core.PUBLIC_FTS:
            _rebuild_index(conn, table)
        unknown = [n for (n,) in conn.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'")
                   if n not in core.PUBLIC_TABLES and not core.is_index_table(n)]
        if unknown:
            raise SystemExit(f"rupe publish: tables that are neither public nor internal in rupe/tools/core.py: {', '.join(unknown)}")
        conn.execute(f"create table {core.PUBLIC_MARK} (creada text not null default (datetime('now')))")
        conn.execute(f"insert into {core.PUBLIC_MARK} default values")
        conn.execute("vacuum")
        conn.execute("pragma journal_mode = delete")
        if (check := conn.execute("pragma quick_check").fetchone()[0]) != "ok":
            raise SystemExit(f"rupe publish: the copy is damaged: {check}")
        conn.close()
        os.chmod(partial, 0o644)
        os.replace(partial, target)
    finally:
        for leftover in staging.iterdir():
            leftover.unlink()
        staging.rmdir()
    return {"file": str(target), "bytes": target.stat().st_size, "masked_values": masked}


def _cmd(args) -> int:
    conn, started = db.connect(), time.monotonic()
    with db.pipeline_run(conn, "publish") as metrics:
        metrics.update(publish(Path(settings.DB_PATH), Path(args.to) if args.to else settings.PUBLIC_DB_PATH))
        metrics["seconds"] = round(time.monotonic() - started, 1)
    print(json.dumps(metrics, ensure_ascii=False))
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("publish", help="make the copy that the HTTP server serves, without personal documents")
    p.add_argument("--to", metavar="FILE", help="default $RUPE_PUBLIC_DB_PATH or $RUPE_DATA_DIR/public/rupe.db")
    p.set_defaults(func=_cmd)
