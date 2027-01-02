"""`rupe scan`, `rupe parse`, `rupe replay` (= scan + parse + suppliers): raw detail pages -> database.

Reads <raw>/detail/**/<id>-<hash>.html and the further pages of lines in <raw>/items, in every directory of
RUPE_RAW_DIR, and never writes there. Resumable: `scan` skips files whose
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
from rupe.parsers.detail import PARSER_VERSION, NotAPublication, decode, page_items, parse_detail
from rupe.transforms.documentos import PERSONALES, personal_reference, posible_persona_fisica, rut_valido
from rupe.transforms.normalize import norm

BATCH = 500
_YEAR = re.compile(r"Fecha Publicaci(?:ó|&oacute;)n:(?:&nbsp;|</li>|<li[^>]*>|\s)*<strong>\d\d(?:&sol;|/)\d\d(?:&sol;|/)(\d{4})")
_NAME = re.compile(r"^(i?\d+)-[0-9a-f]+\.html$")
_ITEMS_NAME = re.compile(r"^(i?\d+)-p(\d+)-[0-9a-f]+\.html$")


# ---------------------------------------------------------------- scan

def _scan_one(task: tuple[str, str]) -> tuple:
    raw, rel = task
    path = Path(raw, rel)
    data = path.read_bytes()
    year = _YEAR.search(decode(data))
    return (rel, _NAME.match(path.name)[1], _stamp(path), len(data), hashlib.sha256(data).hexdigest(), int(year[1]) if year else None)


def _stamp(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _scan_items(conn, roots: list[Path]) -> int:
    """Index the further pages of lines; the publication of a new one, or of one that the collector saw again unchanged (a new time), is parsed again."""
    known, new = dict(conn.execute("select path, capturado from raw_items").fetchall()), 0
    for root in roots:
        for path in sorted((root / "items").rglob("*.html")) if (root / "items").is_dir() else ():
            rel, m = path.relative_to(root).as_posix(), _ITEMS_NAME.match(path.name)
            if m and known.get(rel) != (stamp := _stamp(path)):
                known[rel] = stamp
                new += 1
                conn.execute("insert or replace into raw_items values (?,?,?,?,?)", (rel, m[1], int(m[2]), stamp, path.stat().st_size))
                conn.execute("update raw_files set parser_version = null where publicacion_id = ? and ultimo = 1", (m[1],))
    return new


def scan(conn, raw, workers: int, limit: int | None = None) -> dict:
    roots = settings.raw_dirs(raw)
    if not any((root / "detail").is_dir() for root in roots):
        raise SystemExit(f"rupe scan: no detail/ directory in {', '.join(map(str, roots))} (set RUPE_RAW_DIR or --raw)")
    known = {r["path"]: (r["bytes"], r["capturado"]) for r in conn.execute("select path, bytes, capturado from raw_files")}
    tasks, ignored = [], 0
    for root in roots:
        for path in sorted((root / "detail").rglob("*.html")):
            if not _NAME.match(path.name):
                ignored += 1
                continue
            rel = path.relative_to(root).as_posix()
            if known.get(rel) != (path.stat().st_size, _stamp(path)):
                tasks.append((str(root), rel))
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
    items_new = _scan_items(conn, roots)
    conn.commit()
    return {"files_new": len(tasks), "items_pages_new": items_new, "files_known": len(known), "names_ignored": ignored}


# ---------------------------------------------------------------- parse

def _read(roots: list[Path], rel: str) -> bytes:
    return next((p for root in roots if (p := root / rel).is_file()), roots[0] / rel).read_bytes()


def _parse_one(task: tuple[list[Path], str, str, list[str]]) -> tuple[str, dict | None, str | None]:
    """`more`: further pages of lines, in order, starting at page 2."""
    roots, rel, external_id, more = task
    try:
        d = parse_detail(_read(roots, rel), external_id)
        d["paginas_capturadas"] = 1
        for path in more:
            items, pages = page_items(_read(roots, path))
            if not items:
                break
            d["items"] += items
            d["paginas_capturadas"] += 1
            d["paginas_items"] = max(d["paginas_items"], pages)
        return rel, d, None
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
                doc = personal_reference(self.conn, tipo, numero)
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
    if d["paginas_items"] > d["paginas_capturadas"] or d["monto_total"] is None:
        return total, None
    return total, int(abs(total - d["monto_total"]) <= max(1.0, abs(d["monto_total"]) * 1e-4))


_PUB = ("id clase tipo_procedimiento numero anio_compra inciso unidad_ejecutora objeto fecha_publicacion hora_publicacion "
        "recepcion_ofertas estado numero_resolucion fecha_resolucion fecha_compra monto_total moneda moneda_orig "
        "fondos_rotatorios paginas_items paginas_capturadas").split()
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
                "proveedor_rut": item["doc"] if item.get("tipo_doc") == "RUT" and re.fullmatch(r"[0-9]{12}", item["doc"]) else None,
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


def _more_pages(conn, publicacion_id: str, since: str) -> list[str]:
    """The latest capture of pages 2, 3, ... taken after the first page, up to the first gap."""
    out = []
    for pagina, path, _ in conn.execute("select pagina, path, max(capturado) from raw_items where publicacion_id = ? and capturado >= ? "
                                        "group by pagina order by pagina", (publicacion_id, since)):
        if pagina != len(out) + 2:
            break
        out.append(path)
    return out


def parse(conn, raw, workers: int, year: int | None = None, limit: int | None = None, force: bool = False) -> dict:
    where, params = ["ultimo = 1"], []
    if not force:
        where.append("parser_version is not ?")
        params.append(PARSER_VERSION)
    if year:
        where.append("anio = ?")
        params.append(year)
    rows = conn.execute(f"select path, publicacion_id, capturado from raw_files where {' and '.join(where)} "
                        "order by anio desc, path limit ?", [*params, limit or -1]).fetchall()
    suppliers, done, errors, roots = Suppliers(conn), 0, 0, settings.raw_dirs(raw)
    with_more = {r[0] for r in conn.execute("select distinct publicacion_id from raw_items")}
    tasks = [(roots, r["path"], r["publicacion_id"], _more_pages(conn, r["publicacion_id"], r["capturado"]) if r["publicacion_id"] in with_more else [])
             for r in rows]
    with Pool(workers) as pool:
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
    from rupe.jobs import cobertura, recoleccion
    from rupe.jobs import suppliers as suppliers_job

    conn, raw = db.connect(), args.raw
    calls = {
        "scan": lambda: scan(conn, raw, args.workers),
        "parse": lambda: parse(conn, raw, args.workers, args.year, args.limit, args.force),
        "suppliers": lambda: suppliers_job.build(conn),
    }
    collected = recoleccion.read(settings.DATA_DIR / "collector.db")         # before the files are listed: the coverage may say less than there is, never more
    for stage in stages:
        started = time.monotonic()
        with db.pipeline_run(conn, stage) as metrics:
            metrics.update(calls[stage]())
            if stage == "suppliers" and collected and not (args.year or args.limit):          # every page is in `compras`
                metrics["collected"] = recoleccion.write(conn, collected)
                cobertura.build(conn)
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
        p.add_argument("--raw", help="directories that contain detail/, separated by ':' (default $RUPE_RAW_DIR); only read")
        p.add_argument("--year", type=int, help="only publications of this year")
        p.add_argument("--limit", type=int)
        p.add_argument("--force", action="store_true", help="parse again pages this parser version already processed")
        p.add_argument("--workers", type=int, default=min(6, os.cpu_count() or 1))
        p.set_defaults(func=lambda args, stages=stages: _run(args, stages))
