"""`rupe scan`, `rupe parse`, `rupe replay` (= scan + parse + suppliers): raw detail pages -> database.

Reads <raw>/detail/**/<id>-<hash>.html and never writes there. Resumable: `scan` skips files whose
size and mtime it already knows, `parse` takes the latest capture of each publication that this
parser version has not processed, and commits every BATCH pages.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import UTC, datetime
from multiprocessing import Pool
from pathlib import Path

from rupe import db, settings
from rupe.parsers.detail import PARSER_VERSION, NotAPublication, decode, parse_detail
from rupe.transforms.documentos import PERSONALES, posible_persona_fisica, rut_valido
from rupe.transforms.normalize import norm

BATCH = 500
_YEAR = re.compile(r"Fecha Publicaci(?:ó|&oacute;)n:(?:&nbsp;|</li>|<li[^>]*>|\s)*<strong>\d\d(?:&sol;|/)\d\d(?:&sol;|/)(\d{4})")
_NAME = re.compile(r"^(i?\d+)-[0-9a-f]+\.html$")


# ---------------------------------------------------------------- scan

def _scan_one(task: tuple[str, str]) -> tuple:
    raw, rel = task
    path = Path(raw, rel)
    data, stat = path.read_bytes(), path.stat()
    year = _YEAR.search(decode(data))
    return (rel, _NAME.match(path.name)[1], datetime.fromtimestamp(stat.st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            stat.st_size, hashlib.sha256(data).hexdigest(), int(year[1]) if year else None)


def scan(conn, raw_dir: Path, workers: int, limit: int | None = None) -> dict:
    root = raw_dir / "detail"
    if not root.is_dir():
        raise SystemExit(f"rupe scan: {root} does not exist (set RUPE_RAW_DIR or --raw)")
    known = {r["path"]: (r["bytes"], r["capturado"]) for r in conn.execute("select path, bytes, capturado from raw_files")}
    tasks, ignored = [], 0
    for path in sorted(root.rglob("*.html")):
        if not _NAME.match(path.name):
            ignored += 1
            continue
        rel, stat = path.relative_to(raw_dir).as_posix(), path.stat()
        mtime = datetime.fromtimestamp(stat.st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        if known.get(rel) != (stat.st_size, mtime):
            tasks.append((str(raw_dir), rel))
    tasks = tasks[:limit]
    with Pool(workers) as pool:
        for row in pool.imap_unordered(_scan_one, tasks, chunksize=100):
            conn.execute("insert into raw_files (path, publicacion_id, capturado, bytes, sha256, anio) values (?,?,?,?,?,?) "
                         "on conflict(path) do update set capturado=excluded.capturado, bytes=excluded.bytes, "
                         "sha256=excluded.sha256, anio=excluded.anio, parser_version=null, error=null", row)
    if tasks:
        conn.execute("""
            update raw_files set ultimo = (path = (
              select f.path from raw_files f where f.publicacion_id = raw_files.publicacion_id
              order by f.capturado desc, f.path desc limit 1))""")
    conn.commit()
    return {"files_new": len(tasks), "files_known": len(known), "names_ignored": ignored}


# ---------------------------------------------------------------- parse

def _parse_one(task: tuple[str, str, str]) -> tuple[str, dict | None, str | None]:
    raw, rel, external_id = task
    try:
        return rel, parse_detail(Path(raw, rel).read_bytes(), external_id), None
    except NotAPublication as exc:
        return rel, None, str(exc)
    except Exception as exc:     # one bad page must not stop the run; it is recorded and counted
        return rel, None, f"{type(exc).__name__}: {exc}"


class Suppliers:
    """tipo_doc + number -> proveedores.id. Personal numbers go to documentos_personales."""

    def __init__(self, conn):
        self.conn, self.cache = conn, {}

    def get(self, row: dict) -> int | None:
        tipo, numero = row.get("tipo_doc"), row.get("doc")
        if not tipo or not numero:
            return None
        if (tipo, numero) not in self.cache:
            doc = numero
            if tipo in PERSONALES:
                self.conn.execute("insert or ignore into documentos_personales (tipo_doc, numero) values (?,?)", (tipo, numero))
                ref = self.conn.execute("select id from documentos_personales where tipo_doc=? and numero=?", (tipo, numero))
                doc = f"P-{ref.fetchone()[0]}"
            is_rut = tipo == "RUT" and len(doc) == 12 and doc.isdigit()
            self.conn.execute(
                "insert or ignore into proveedores (tipo_doc, doc, rut, rut_valido, nombre, nombre_norm, posible_persona_fisica) "
                "values (?,?,?,?,?,?,?)",
                (tipo, doc, doc if is_rut else None, int(rut_valido(doc)) if tipo == "RUT" else None, row.get("nombre"),
                 norm(row.get("nombre")), posible_persona_fisica(tipo, row.get("nombre") or "")))
            self.cache[tipo, numero] = self.conn.execute(
                "select id from proveedores where tipo_doc=? and doc=?", (tipo, doc)).fetchone()[0]
        return self.cache[tipo, numero]


def _balance(d: dict) -> tuple[float | None, int | None]:
    """Do the award lines add up to the page's total? None when it cannot be told."""
    lines = [i for i in d["items"] if i.get("monto_total") is not None]
    if d["clase"] != "resultado" or not lines or {i.get("moneda") for i in lines} != {d["moneda"]}:
        return None, None
    total = round(sum(i["monto_total"] for i in lines), 2)
    if d["paginas_items"] > 1 or d["monto_total"] is None:
        return total, None
    return total, int(abs(total - d["monto_total"]) <= max(1.0, abs(d["monto_total"]) * 1e-4))


_PUB = ("id clase tipo_procedimiento numero anio_compra inciso unidad_ejecutora objeto fecha_publicacion hora_publicacion "
        "recepcion_ofertas estado numero_resolucion fecha_resolucion fecha_compra monto_total moneda moneda_orig "
        "fondos_rotatorios paginas_items").split()
_AWARD = ("item_nro descripcion cod_articulo caracteristicas variacion cantidad unidad precio_unitario monto_total moneda "
          "moneda_orig regimen_preferencia").split()
_CALL = "item_nro descripcion cod_articulo caracteristicas cantidad unidad".split()


def _insert(conn, table: str, row: dict) -> int:
    return conn.execute(f"insert into {table} ({', '.join(row)}) values ({', '.join('?' * len(row))})", list(row.values())).lastrowid


def store(conn, d: dict, rel: str, suppliers: Suppliers) -> None:
    """Replace everything known about one publication."""
    pid = d["id"]
    old = conn.execute("select pid from publicaciones where id = ?", (pid,)).fetchone()
    if old:
        conn.execute("delete from publicaciones_fts where rowid = ?", (old[0],))
        conn.execute("delete from publicaciones where pid = ?", (old[0],))
    info = conn.execute("select count(*), max(capturado) from raw_files where publicacion_id = ?", (pid,)).fetchone()
    suma, cuadra = _balance(d)
    row = {k: d[k] for k in _PUB}
    if old:
        row["pid"] = old[0]
    row |= {"inciso_norm": norm(d["inciso"]), "unidad_norm": norm(d["unidad_ejecutora"]),
            "anio": int(d["fecha_publicacion"][:4]) if d["fecha_publicacion"] else None,
            "n_items": len(d["items"]), "suma_items": suma, "cuadra": cuadra, "source_url": settings.SOURCE_URL.format(id=pid),
            "raw_path": rel, "capturado": info[1], "n_capturas": info[0], "parser_version": PARSER_VERSION}
    rowid = _insert(conn, "publicaciones", row)
    for n, item in enumerate(d["items"], 1):
        if d["clase"] == "resultado":
            _insert(conn, "adjudicaciones", {
                "publicacion_id": pid, "orden": n, "proveedor_id": suppliers.get(item),
                "proveedor_rut": item["doc"] if item.get("tipo_doc") == "RUT" and len(item["doc"]) == 12 else None,
                "proveedor_nombre": item.get("nombre"), **{k: item.get(k) for k in _AWARD}})
        else:
            _insert(conn, "items_llamado", {"publicacion_id": pid, "orden": n, **{k: item.get(k) for k in _CALL}})
    for part in d["participantes"]:
        conn.execute("insert or ignore into participantes values (?,?,?)", (pid, suppliers.get(part), part["nombre"]))
    for table in ("relaciones", "adjuntos"):
        for item in d[table]:
            _insert(conn, table, {"publicacion_id": pid, **item})
    texts = dict.fromkeys(" ".join(filter(None, (i.get("descripcion"), i.get("caracteristicas")))) for i in d["items"])
    conn.execute("insert into publicaciones_fts (rowid, objeto, items, comprador) values (?,?,?,?)",
                 (rowid, d["objeto"], "\n".join(texts), " | ".join(filter(None, (d["inciso"], d["unidad_ejecutora"])))))


def parse(conn, raw_dir: Path, workers: int, year: int | None = None, limit: int | None = None, force: bool = False) -> dict:
    where, params = ["ultimo = 1"], []
    if not force:
        where.append("parser_version is not ?")
        params.append(PARSER_VERSION)
    if year:
        where.append("anio = ?")
        params.append(year)
    rows = conn.execute(f"select path, publicacion_id from raw_files where {' and '.join(where)} "
                        "order by anio desc, path limit ?", [*params, limit or -1]).fetchall()
    suppliers, done, errors = Suppliers(conn), 0, 0
    with Pool(workers) as pool:
        tasks = ((str(raw_dir), r["path"], r["publicacion_id"]) for r in rows)
        for rel, d, error in pool.imap(_parse_one, tasks, chunksize=50):
            if d is not None:
                store(conn, d, rel, suppliers)
            errors += error is not None
            conn.execute("update raw_files set parser_version = ?, error = ? where path = ?", (PARSER_VERSION, error, rel))
            done += 1
            if done % BATCH == 0:
                conn.commit()
    conn.commit()
    return {"pages": done, "errors": errors, "year": year, "parser_version": PARSER_VERSION}


# ---------------------------------------------------------------- commands

def _run(args, stages) -> int:
    from rupe.jobs import suppliers as suppliers_job

    conn, raw = db.connect(), Path(args.raw or settings.RAW_DIR)
    calls = {
        "scan": lambda: scan(conn, raw, args.workers),
        "parse": lambda: parse(conn, raw, args.workers, args.year, args.limit, args.force),
        "suppliers": lambda: suppliers_job.build(conn),
    }
    for stage in stages:
        started = time.monotonic()
        with db.pipeline_run(conn, stage) as metrics:
            metrics.update(calls[stage]())
            metrics["seconds"] = round(time.monotonic() - started, 1)
        print(json.dumps({"stage": stage, **metrics}, ensure_ascii=False), flush=True)
    conn.close()
    return 0


def register(subparsers) -> None:
    for name, stages, text in (
        ("scan", ("scan",), "index the raw detail pages (path, capture time, hash, year)"),
        ("parse", ("parse",), "parse the latest capture of each pending publication"),
        ("replay", ("scan", "parse", "suppliers"), "scan + parse + suppliers"),
    ):
        p = subparsers.add_parser(name, help=text)
        p.add_argument("--raw", help="directory that contains detail/ (default $RUPE_RAW_DIR); only read")
        p.add_argument("--year", type=int, help="only publications of this year")
        p.add_argument("--limit", type=int)
        p.add_argument("--force", action="store_true", help="parse again pages this parser version already processed")
        p.add_argument("--workers", type=int, default=min(6, os.cpu_count() or 1))
        p.set_defaults(func=lambda args, stages=stages: _run(args, stages))
