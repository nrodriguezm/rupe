"""`rupe export-ruts`: the register's RUTs as a CSV, for the sister project. No C.I. rows, no addresses."""
from __future__ import annotations

import csv
import json
import os
from pathlib import Path

from rupe import db, settings
from rupe.transforms.documentos import rut_valido
from rupe.transforms.normalize import nombre_clave

HEADER = ("rut", "nombre", "estado", "nombre_norm")


def export_ruts(conn, directory: Path) -> dict:
    """Write ruts.csv, one row per RUT of the register with a right check digit, ordered by RUT. The file is
    replaced in one step: a reader sees the old one or the new one."""
    rows = conn.execute("select rut, denominacion, estado from rupe_registro where rut is not null order by rut").fetchall()
    if not rows:
        raise SystemExit("rupe export-ruts: the register is not loaded (rupe suppliers --csv FILE)")
    kept = [(rut, nombre, estado or "", nombre_clave(nombre)) for rut, nombre, estado in rows if rut_valido(rut)]
    directory.mkdir(parents=True, exist_ok=True)
    path, partial = directory / "ruts.csv", directory / ".ruts.csv.part"
    with partial.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(HEADER)
        writer.writerows(kept)
    os.replace(partial, path)
    mes = conn.execute("select mes from rupe_archivos order by id desc limit 1").fetchone()
    return {"file": str(path), "rows": len(kept), "rut_invalidos": len(rows) - len(kept), "register_month": mes and mes[0]}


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
