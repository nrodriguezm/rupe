"""`rupe suppliers [--csv FILE]`: supplier names and counts from the parsed pages, plus the RUPE register."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import sys
from pathlib import Path

from rupe import db, settings
from rupe.transforms.documentos import PERSONALES, documento_registro, personal_reference, posible_persona_fisica
from rupe.transforms.normalize import clean, norm

_COLUMNS = ("PAIS_PROV", "IDENTIFICACION_PROV", "DENOMINACION_SOCIAL_PROV", "DOMICILIO_FISCAL", "LOCALIDAD_PROV",
            "DEPARTAMENTO_PROV", "ESTADO_PROV")


def build(conn) -> dict:
    """Recompute names, counts and dates of every supplier, from the pages and the official files. Same input, same result."""
    from rupe.jobs import anuales, mayores, unify

    sources = unify.build(conn)
    conn.execute("delete from proveedor_nombres")
    conn.execute("""
        insert into proveedor_nombres (proveedor_id, nombre, n)
        select proveedor_id, nombre, count(*) from (
          select proveedor_id, publicacion_id, proveedor_nombre as nombre from adjudicaciones
          union select proveedor_id, publicacion_id, nombre from participantes
          union select proveedor_id, publicacion_id, proveedor_nombre from ocds_adjudicaciones)
        where proveedor_id is not null and coalesce(nombre, '') <> '' group by 1, 2""")
    # suppliers whose publications were replaced by a later capture
    orphans = conn.execute("delete from proveedores where not exists (select 1 from proveedor_nombres n where n.proveedor_id = id) "
                           "and not exists (select 1 from adjudicaciones a where a.proveedor_id = proveedores.id) "
                           "and not exists (select 1 from ocds_adjudicaciones o where o.proveedor_id = proveedores.id) "
                           "and not exists (select 1 from participantes p where p.proveedor_id = proveedores.id)").rowcount
    names: dict[int, list] = {}
    for pid, nombre, n in conn.execute("select proveedor_id, nombre, n from proveedor_nombres order by proveedor_id, n desc, nombre"):
        names.setdefault(pid, []).append(nombre)
    tipos = dict(conn.execute("select id, tipo_doc from proveedores").fetchall())
    # the register's name is the canonical one; the names seen on the pages stay as variants in proveedor_nombres
    registro = dict(conn.execute("select p.id, r.denominacion from proveedores p join rupe_registro r on r.rut = p.rut"
                                 " where r.denominacion <> ''").fetchall())
    # by the canonical name alone: one page that writes a word too many must not make a company of a person
    conn.executemany(
        "update proveedores set nombre=?, nombre_norm=?, n_nombres=?, posible_persona_fisica=? where id=?",
        [(name := registro.get(k, v[0]), norm(name), len(v), posible_persona_fisica(tipos[k], name), k)
         for k, v in names.items()])
    # the rule may have changed since the register was loaded
    conn.create_function("rupe_persona", 2, lambda tipo, nombre: posible_persona_fisica("RUT" if tipo == "EXTRANJERO" else tipo, nombre), deterministic=True)
    conn.execute("update rupe_registro set posible_persona_fisica = rupe_persona(tipo_doc, denominacion) where posible_persona_fisica <> rupe_persona(tipo_doc, denominacion)")
    # a supplier that no source names may be a person, unless the register shows an organisation
    conn.execute("update proveedores set posible_persona_fisica = 1 where posible_persona_fisica = 0 and id not in (select proveedor_id from proveedor_nombres) "
                 "and tipo_doc = 'RUT' and (rut is null or rut not in (select rut from rupe_registro where posible_persona_fisica = 0 and rut is not null))")
    conn.execute("""
        with a as (select a.proveedor_id as k, count(distinct a.publicacion_id) as n, min(c.fecha) as d0, max(c.fecha) as d1
                   from v_lineas a join compras c on c.id = a.publicacion_id where c.estado like 'adjudicada%' group by 1),
             b as (select t.proveedor_id as k, count(*) as n, min(p.fecha_publicacion) as d0, max(p.fecha_publicacion) as d1
                   from participantes t join publicaciones p on p.id = t.publicacion_id group by 1)
        update proveedores set
          n_adjudicaciones = coalesce((select n from a where k = proveedores.id), 0),
          n_participaciones = coalesce((select n from b where k = proveedores.id), 0),
          primera_fecha = (select min(d0) from (select d0 from a where k = proveedores.id union all select d0 from b where k = proveedores.id)),
          ultima_fecha = (select max(d1) from (select d1 from a where k = proveedores.id union all select d1 from b where k = proveedores.id)),
          rupe_estado = (select estado from rupe_registro r where r.rut = proveedores.rut),
          en_rupe = case when rut is not null and exists (select 1 from rupe_registro)
                         then exists (select 1 from rupe_registro r where r.rut = proveedores.rut) end""")
    conn.commit()
    conn.execute("analyze")
    conn.commit()
    mayores.build(conn)
    anuales.build(conn)
    conn.commit()
    row = conn.execute("select count(*), count(distinct rut), sum(rut_valido = 0), sum(posible_persona_fisica), sum(en_rupe) from proveedores").fetchone()
    return {"compras": sources, "proveedores": row[0], "ruts": row[1], "rut_invalidos": row[2], "posibles_personas": row[3], "ruts_en_rupe": row[4], "orphans_removed": orphans,
            "registro_rupe": conn.execute("select count(*) from rupe_registro").fetchone()[0]}


_MESES = {m: n for n, m in enumerate(("ENERO", "FEBRERO", "MARZO", "ABRIL", "MAYO", "JUNIO", "JULIO", "AGOSTO", "SETIEMBRE",
                                      "OCTUBRE", "NOVIEMBRE", "DICIEMBRE"), 1)} | {"SEPTIEMBRE": 9}


def _month(name: str) -> str | None:
    """'rupe-noviembre-2026.csv' -> '2026-11'."""
    m = re.search(r"([A-Z]+)[-_ ]?(20\d\d)", norm(name))
    return f"{m[2]}-{_MESES[m[1]]:02d}" if m and m[1] in _MESES else None


def load_register(conn, path: Path, source_url: str | None = None, downloaded: str | None = None) -> dict:
    """Replace the register with the file: UTF-8, `;`, fields quoted when they hold a `;` or a line break.
    Columns are checked, never guessed. C.I. and other numbers that are not a RUT go to documentos_personales."""
    data = path.read_bytes()
    rows = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), delimiter=";", strict=True)
    header = tuple(norm(c) for c in next(rows, []))
    if header != _COLUMNS:
        raise SystemExit(f"rupe suppliers: unexpected columns in {path}: {header}; expected {_COLUMNS}")
    out, bad, merged, tipos = {}, 0, 0, {}
    for row in rows:
        if not any(row):
            continue
        row = [clean(c) for c in row]
        if len(row) != len(_COLUMNS) or not row[1]:
            bad += 1
            continue
        pais, ident, nombre, _address, localidad, departamento, estado = row
        tipo, numero = documento_registro(pais, ident)
        doc = personal_reference(conn, tipo, numero) if tipo in PERSONALES else numero
        persona = posible_persona_fisica("RUT" if tipo == "EXTRANJERO" else tipo, nombre)     # by name, for the foreign ones
        if (pais, tipo, doc) in out:
            merged += 1
            if len(ident) < len(numero):     # the same RUT, printed a second time without its leading zero: older record
                continue
        out[pais, tipo, doc] = (pais, tipo, doc, doc if tipo == "RUT" else None, nombre, norm(nombre),
                                persona, None if tipo in ("CI", "OTRO") else localidad, departamento, estado)
    for _pais, tipo, _doc in out:
        tipos[tipo] = tipos.get(tipo, 0) + 1
    conn.execute("delete from rupe_registro")
    conn.executemany("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, localidad, departamento, estado) "
                     "values (?,?,?,?,?,?,?,?,?,?)", out.values())
    conn.execute("insert into rupe_archivos (archivo, mes, source_url, descargado, sha256, bytes, filas) values (?,?,?,?,?,?,?)",
                 (path.name, _month(path.name), source_url, downloaded, hashlib.sha256(data).hexdigest(), len(data), len(out)))
    conn.commit()
    return {"file": path.name, "month": _month(path.name), "rows": len(out), "rows_rejected": bad, "rows_merged": merged, "by_type": tipos}


def _cmd(args) -> int:
    conn = db.connect()
    with db.pipeline_run(conn, "suppliers") as metrics:
        if args.csv:
            path = Path(args.csv)
            if not path.is_file():
                raise SystemExit(f"rupe suppliers: {path} not found. Download the monthly CSV by hand from {settings.RUPE_DATASET_PAGE}")
            metrics["register"] = load_register(conn, path, args.source_url, args.downloaded)
        metrics.update(build(conn))
    print(json.dumps(metrics, ensure_ascii=False))
    if not metrics["registro_rupe"]:
        print("The RUPE register is not loaded: suppliers come from awards and participants only. Download the monthly CSV by hand "
              f"from {settings.RUPE_DATASET_PAGE} and run: rupe suppliers --csv FILE", file=sys.stderr)
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("suppliers", help="rebuild supplier names and counts; --csv loads the RUPE register")
    p.add_argument("--csv", help="RUPE register CSV already downloaded (no network access here)")
    p.add_argument("--source-url", help="where the CSV came from, stored in rupe_archivos")
    p.add_argument("--downloaded", metavar="YYYY-MM-DD", help="when it was downloaded")
    p.set_defaults(func=_cmd)
