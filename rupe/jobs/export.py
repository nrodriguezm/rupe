"""`rupe export-ruts`: the register's RUTs as a CSV, for the sister project. Companies and organisations only, no addresses."""
from __future__ import annotations

import csv
import json
import os
from pathlib import Path

from rupe import db, settings
from rupe.transforms.documentos import es_organizacion, rut_valido
from rupe.transforms.normalize import nombre_clave

HEADER = ("rut", "nombre", "estado", "nombre_norm")


def export_ruts(conn, directory: Path) -> dict:
    """Write ruts.csv, one row per RUT of the register with a right check digit and the name of an
    organisation (`es_organizacion`: sole proprietors have a RUT too, and stay out), ordered by RUT. The file is
    replaced in one step: a reader sees the old one or the new one."""
    rows = conn.execute("select rut, denominacion, estado from rupe_registro where rut is not null order by rut").fetchall()
    if not rows:
        raise SystemExit("rupe export-ruts: the register is not loaded (rupe suppliers --csv FILE)")
    valid = [row for row in rows if rut_valido(row[0])]
    kept = [(rut, nombre, estado or "", nombre_clave(nombre)) for rut, nombre, estado in valid if es_organizacion(nombre)]
    directory.mkdir(parents=True, exist_ok=True)
    path, partial = directory / "ruts.csv", directory / ".ruts.csv.part"
    with partial.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(HEADER)
        writer.writerows(kept)
    os.replace(partial, path)
    mes = conn.execute("select mes from rupe_archivos order by id desc limit 1").fetchone()
    return {"file": str(path), "rows": len(kept), "rut_invalidos": len(rows) - len(valid), "posibles_personas": len(valid) - len(kept), "register_month": mes and mes[0]}


def _cmd(args) -> int:
    conn = db.connect()
    with db.pipeline_run(conn, "export-ruts") as metrics:
        metrics.update(export_ruts(conn, Path(args.dir) if args.dir else settings.DATA_DIR / "export"))
    print(json.dumps(metrics, ensure_ascii=False))
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("export-ruts", help="write ruts.csv (rut, nombre, estado, nombre_norm) from the register")
    p.add_argument("--dir", help="directory of the file (default $RUPE_DATA_DIR/export)")
    p.set_defaults(func=_cmd)
