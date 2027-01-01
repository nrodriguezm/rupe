"""`rupe bulk --zip FILE`: ARCE's yearly open-data file (OCDS) into the ocds_* tables. No network access.

A ZIP has one package of calls (`l-mm-yyyy.json`) and one of outcomes (`a-mm-yyyy.json`) per month. They are read
one at a time, and the whole year is replaced in one transaction: same file, same result. Contact points
(names, e-mails, phones) are not loaded, and the numbers of personal documents go to documentos_personales.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
import zipfile
from pathlib import Path

from rupe import db, settings
from rupe.transforms.documentos import documento_ocds
from rupe.transforms.normalize import clean

OCID = "ocds-yfs5dr-"
_MEMBER = re.compile(r"(?:^|/)([al])-(\d\d)-(\d{4})\.json$")


def _members(z: zipfile.ZipFile) -> list[tuple[str, str, int]]:
    """(name, 'a' | 'l', year), by month."""
    found = sorted((m[3], m[2], m[1], name) for name in z.namelist() if (m := _MEMBER.search(name)))
    return [(name, kind, int(year)) for year, _month, kind, name in found]


def _stamp(value) -> tuple[str | None, str | None]:
    """'2024-03-01T08:50:00Z' -> ('2024-03-01', '08:50'). The Z is wrong: it is the local time the site prints."""
    m = re.match(r"(\d{4}-\d\d-\d\d)(?:T(\d\d:\d\d))?", value or "")
    return (m[1], m[2]) if m else (None, None)


def _common(release: dict, year: int, member: str) -> dict:
    tender, buyer = release.get("tender") or {}, release.get("buyer") or {}
    fecha, hora = _stamp(release.get("date"))
    tipo, title = clean(tender.get("procurementMethodDetails")) or None, clean(tender.get("title"))
    numero = title[len(tipo):].strip() if tipo and title.startswith(tipo) else title
    anio_compra = re.search(r"/(\d{4})$", numero)
    return {"publicacion_id": release["ocid"].removeprefix(OCID), "release_id": release["id"], "archivo_anio": year,
            "paquete": member.rsplit("/", 1)[-1], "fecha": fecha, "hora": hora, "anio": int(fecha[:4]) if fecha else None,
            "comprador_cod": buyer.get("id"), "comprador": clean(buyer.get("name")) or None, "tipo_procedimiento": tipo,
            "numero": numero or None, "anio_compra": int(anio_compra[1]) if anio_compra else None,
            "objeto": clean(tender.get("description")) or None}


def _line(item: dict, n: int) -> dict:
    kind, unit, nro = item.get("classification") or {}, item.get("unit") or {}, str(item.get("id") or "")
    return {"orden": n, "item_nro": int(nro) if nro.isdigit() else None,
            "descripcion": clean(item.get("description") or kind.get("description")) or None,
            "cod_articulo": str(kind.get("id") or "") or None if kind.get("scheme") == "x_catalogo_arce" else None,
            "cantidad": item.get("quantity"), "unidad": clean(unit.get("name")) or None}


def read_call(release: dict, year: int, member: str) -> tuple[dict, list[dict]]:
    tender = release.get("tender") or {}
    lines = [_line(item, n) for n, item in enumerate(tender.get("items") or [], 1)]
    cierre = _stamp((tender.get("tenderPeriod") or {}).get("endDate"))
    return _common(release, year, member) | {
        "recepcion_ofertas": " ".join(filter(None, cierre)) or None, "estado": tender.get("status"), "n_items": len(lines),
        "n_aclaraciones": len(tender.get("documents") or [])}, lines


def read_outcome(release: dict, year: int, member: str) -> tuple[dict, list[dict]]:
    """Lines carry tipo_doc, doc and nombre of their supplier."""
    lines, awards = [], release.get("awards") or []
    # cancelled and rejected awards may still carry their lines, and short lists (pending) do, as on the pages; never next to active ones
    awards = [a for a in awards if a.get("status") == "active" and (a.get("value") or a.get("items"))] or awards
    for award in awards:
        suppliers = award.get("suppliers") or [{}]
        if len(suppliers) > 1:
            raise ValueError(f"{release['id']}: an award with {len(suppliers)} suppliers; its lines would be counted twice")
        tipo, doc = documento_ocds(suppliers[0].get("id") or "") if suppliers[0].get("id") else (None, None)
        for item in award.get("items") or []:
            value = (item.get("unit") or {}).get("value") or {}
            line, price = _line(item, len(lines) + 1), value.get("amount")
            total = round(line["cantidad"] * price, 2) if price is not None and line["cantidad"] is not None else None
            lines.append(line | {"tipo_doc": tipo, "doc": doc, "nombre": clean(suppliers[0].get("name")) or None, "precio_unitario": price,
                                 "monto_sin_impuestos": total, "moneda": value.get("currency") or None})
    values = [a["value"] for a in awards if a.get("value")]
    won = any(a.get("status") == "active" and (a.get("value") or a.get("items")) for a in awards)
    return _common(release, year, member) | {
        "estado": "adjudicada" if won else "sin_adjudicacion",
        "fecha_compra": min((d for a in awards if a.get("suppliers") and (d := _stamp(a.get("date"))[0])), default=None),
        "monto_total": values[0].get("amount") if len(values) == 1 else None, "moneda": values[0].get("currency") if len(values) == 1 else None,
        "documento_url": next((d["url"] for a in awards for d in a.get("documents") or [] if d.get("url")), None),
        "n_items": len(lines)}, lines


def _insert(conn, table: str, row: dict) -> None:
    conn.execute(f"insert into {table} ({', '.join(row)}) values ({', '.join('?' * len(row))})", list(row.values()))


def load(conn, path: Path, source_url: str | None = None, downloaded: str | None = None) -> dict:
    """Replace what the ocds_* tables hold of the file's year. Does not commit."""
    from rupe.jobs.replay import Suppliers

    suppliers, counts = Suppliers(conn), {"llamados": 0, "resultados": 0, "lineas": 0, "lineas_llamado": 0, "repetidos": 0, "otro_ocid": 0}
    with zipfile.ZipFile(path) as z:
        members = _members(z)
        years = {year for _, _, year in members}
        if len(years) != 1:
            raise SystemExit(f"rupe bulk: {path} must hold the a-mm-yyyy.json and l-mm-yyyy.json packages of one year, found {sorted(years)}")
        [year] = years
        for table in ("ocds_llamados", "ocds_resultados"):
            conn.execute(f"delete from {table} where archivo_anio = ?", (year,))      # the lines go with them
        generated, releases = "", 0
        for name, kind, _year in members:
            package = json.loads(z.read(name))
            generated = max(generated, package.get("publishedDate") or "")
            table, lines_table = (("ocds_resultados", "ocds_adjudicaciones") if kind == "a" else ("ocds_llamados", "ocds_items_llamado"))
            for release in package["releases"]:
                releases += 1
                if not release["ocid"].startswith(OCID):
                    counts["otro_ocid"] += 1
                    continue
                row, lines = (read_outcome if kind == "a" else read_call)(release, year, name)
                # the same publication twice: the latest file wins, then the latest release, then the last one read
                old = conn.execute(f"select archivo_anio, fecha || coalesce(hora, '') from {table} where publicacion_id = ?",
                                   (row["publicacion_id"],)).fetchone()
                if old:
                    counts["repetidos"] += 1
                    if (old[0], old[1] or "") > (year, (row["fecha"] or "") + (row["hora"] or "")):
                        continue
                    conn.execute(f"delete from {table} where publicacion_id = ?", (row["publicacion_id"],))
                _insert(conn, table, row)
                for line in lines:
                    if kind == "a":
                        line = {"proveedor_id": suppliers.get(line), "proveedor_nombre": line.pop("nombre"),
                                "proveedor_rut": line["doc"] if line["tipo_doc"] == "RUT" and re.fullmatch(r"\d{12}", line["doc"]) else None, **line}
                        del line["tipo_doc"], line["doc"]
                    _insert(conn, lines_table, {"publicacion_id": row["publicacion_id"], **line})
    for key, table in (("llamados", "ocds_llamados"), ("resultados", "ocds_resultados")):
        counts[key], counts["lineas" if key == "resultados" else "lineas_llamado"] = conn.execute(
            f"select count(*), coalesce(sum(n_items), 0) from {table} where archivo_anio = ?", (year,)).fetchone()
    _record(conn, path, "zip", source_url, downloaded, anio=year, generado=generated or None, releases=releases)
    return {"file": path.name, "year": year, "generated": generated, "releases": releases, **counts}


def _record(conn, path: Path, tipo: str, source_url, downloaded, anio=None, generado=None, releases=None) -> None:
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    old = conn.execute("select source_url, descargado from ocds_archivos where archivo = ? and sha256 = ?", (path.name, digest)).fetchone()
    # one ZIP per year, whatever its name: its rows replaced those of the one before
    conn.execute("delete from ocds_archivos where archivo = ? or (tipo = 'zip' and ? = 'zip' and anio = ?)", (path.name, tipo, anio))
    conn.execute("insert into ocds_archivos (archivo, tipo, anio, source_url, descargado, sha256, bytes, generado, releases) values (?,?,?,?,?,?,?,?,?)",
                 (path.name, tipo, anio, source_url or (old and old[0]), downloaded or (old and old[1]), digest, path.stat().st_size, generado, releases))


def _cmd(args) -> int:
    from rupe.jobs import suppliers as suppliers_job

    path = Path(args.zip or args.document)
    if not path.is_file():
        raise SystemExit(f"rupe bulk: {path} not found. Download the ZIP of a year by hand from {settings.BULK_DATASET_PAGE}")
    conn, started = db.connect(), time.monotonic()
    with db.pipeline_run(conn, "bulk") as metrics:
        if args.document:
            _record(conn, path, "documento", args.source_url, args.downloaded)
            metrics["document"] = path.name
        else:
            metrics.update(load(conn, path, args.source_url, args.downloaded))
        conn.commit()
        if args.zip:
            metrics["suppliers"] = suppliers_job.build(conn)
        metrics["seconds"] = round(time.monotonic() - started, 1)
    print(json.dumps(metrics, ensure_ascii=False))
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("bulk", help="load ARCE's yearly open-data file (OCDS), already downloaded")
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--zip", help="ocds-<year>.zip: replaces that year in the ocds_* tables")
    source.add_argument("--document", help="only record a file of documentation in ocds_archivos")
    p.add_argument("--source-url", help="where the file came from")
    p.add_argument("--downloaded", metavar="YYYY-MM-DD", help="when it was downloaded")
    p.set_defaults(func=_cmd)
