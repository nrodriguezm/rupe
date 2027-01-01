"""`rupe suppliers [--csv FILE]`: supplier names and counts from the parsed pages, plus the RUPE register."""
from __future__ import annotations

import csv
import io
import json
import re
import sys
from pathlib import Path

from rupe import db, settings
from rupe.transforms.documentos import normalize_rut, posible_persona_fisica
from rupe.transforms.normalize import clean, norm

_COLUMNS = ("PAIS_PROV", "IDENTIFICACION_PROV", "DENOMINACION_SOCIAL_PROV", "DOMICILIO_FISCAL", "LOCALIDAD_PROV",
            "DEPARTAMENTO_PROV", "ESTADO_PROV")


def build(conn) -> dict:
    """Recompute names, counts and dates of every supplier. Same input, same result."""
    conn.execute("delete from proveedor_nombres")
    conn.execute("""
        insert into proveedor_nombres (proveedor_id, nombre, n)
        select proveedor_id, nombre, count(*) from (
          select proveedor_id, publicacion_id, proveedor_nombre as nombre from adjudicaciones
          union select proveedor_id, publicacion_id, nombre from participantes)
        where proveedor_id is not null and coalesce(nombre, '') <> '' group by 1, 2""")
    # suppliers whose publications were replaced by a later capture
    orphans = conn.execute("delete from proveedores where not exists (select 1 from proveedor_nombres n where n.proveedor_id = id) "
                           "and not exists (select 1 from adjudicaciones a where a.proveedor_id = proveedores.id) "
                           "and not exists (select 1 from participantes p where p.proveedor_id = proveedores.id)").rowcount
    names: dict[int, list] = {}
    for pid, nombre, n in conn.execute("select proveedor_id, nombre, n from proveedor_nombres order by proveedor_id, n desc, nombre"):
        names.setdefault(pid, []).append(nombre)
    tipos = dict(conn.execute("select id, tipo_doc from proveedores").fetchall())
    conn.executemany(
        "update proveedores set nombre=?, nombre_norm=?, n_nombres=?, posible_persona_fisica=? where id=?",
        [(v[0], norm(v[0]), len(v), min(posible_persona_fisica(tipos[k], x) for x in v), k) for k, v in names.items()])
    conn.execute("""
        with a as (select a.proveedor_id as k, count(distinct a.publicacion_id) as n, min(p.fecha_publicacion) as d0,
                          max(p.fecha_publicacion) as d1
                   from adjudicaciones a join publicaciones p on p.id = a.publicacion_id group by 1),
             b as (select t.proveedor_id as k, count(*) as n, min(p.fecha_publicacion) as d0, max(p.fecha_publicacion) as d1
                   from participantes t join publicaciones p on p.id = t.publicacion_id group by 1)
        update proveedores set
          n_adjudicaciones = coalesce((select n from a where k = proveedores.id), 0),
          n_participaciones = coalesce((select n from b where k = proveedores.id), 0),
          primera_fecha = (select min(d0) from (select d0 from a where k = proveedores.id union all select d0 from b where k = proveedores.id)),
          ultima_fecha = (select max(d1) from (select d1 from a where k = proveedores.id union all select d1 from b where k = proveedores.id)),
          rupe_estado = (select estado from rupe_registro r where r.rut = proveedores.rut limit 1)""")
    conn.commit()
    conn.execute("analyze")
    conn.commit()
    row = conn.execute("select count(*), count(distinct rut), sum(rut_valido = 0), sum(posible_persona_fisica) from proveedores").fetchone()
    return {"proveedores": row[0], "ruts": row[1], "rut_invalidos": row[2], "posibles_personas": row[3], "orphans_removed": orphans,
            "registro_rupe": conn.execute("select count(*) from rupe_registro").fetchone()[0]}


def load_register(conn, path: Path) -> dict:
    """Replace the register with the file. Columns are checked, never guessed. The address is not
    quoted in the source and may contain the delimiter, so long rows are read from both ends."""
    data = path.read_bytes()
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    rows = csv.reader(io.StringIO(text), delimiter=";", quoting=csv.QUOTE_NONE)
    header = tuple(norm(c.strip('"')) for c in next(rows, []))
    if header != _COLUMNS:
        raise SystemExit(f"rupe suppliers: unexpected columns in {path}: {header}; expected {_COLUMNS}")
    out, bad = [], 0
    for row in rows:
        row = [clean(c.strip('"')) for c in row]
        if len(row) < len(_COLUMNS) or not row[1]:
            bad += any(row)
            continue
        ident = re.sub(r"\s", "", row[1])
        out.append((row[0], ident, normalize_rut(ident) if norm(row[0]) in ("UY", "URUGUAY") else None, row[2], *row[-3:], path.name))
    conn.execute("delete from rupe_registro")
    conn.executemany("insert or replace into rupe_registro values (?,?,?,?,?,?,?,?)", out)
    conn.commit()
    return {"file": path.name, "rows": len(out), "rows_rejected": bad}


def _cmd(args) -> int:
    conn = db.connect()
    with db.pipeline_run(conn, "suppliers") as metrics:
        if args.csv:
            path = Path(args.csv)
            if not path.is_file():
                raise SystemExit(f"rupe suppliers: {path} not found. Download the monthly CSV by hand from {settings.RUPE_DATASET_PAGE}")
            metrics["register"] = load_register(conn, path)
        metrics.update(build(conn))
    print(json.dumps(metrics, ensure_ascii=False))
    if not metrics["registro_rupe"]:
        print("The RUPE register is not loaded: suppliers come from awards and participants only. Download the monthly CSV by hand "
              f"from {settings.RUPE_DATASET_PAGE} and run: rupe suppliers --csv FILE", file=sys.stderr)
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("suppliers", help="rebuild supplier names and counts; --csv loads the RUPE register")
    p.add_argument("--csv", help="RUPE register CSV already downloaded (no network access here)")
    p.set_defaults(func=_cmd)
