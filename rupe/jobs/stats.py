"""`rupe stats`: what the database holds and how well it was parsed."""
from __future__ import annotations

import argparse

from rupe.jobs.sql import _cmd_sql

REPORTS = {
    "Publications by year": "select anio, count(*) n, sum(clase='resultado') resultados, sum(clase='llamado') llamados, "
                            "min(fecha_publicacion) desde, max(fecha_publicacion) hasta from publicaciones group by 1 order by 1",
    "Awards by year": "select p.anio, count(*) lineas, count(distinct a.publicacion_id) publicaciones, "
                      "count(distinct a.proveedor_rut) ruts from adjudicaciones a join publicaciones p on p.id = a.publicacion_id "
                      "group by 1 order by 1",
    "Awarded by year and currency": "select anio, moneda, count(*) lineas, round(sum(monto),2) total, sum(monto_dudoso) dudosas, "
                                    "round(sum(case when monto_dudoso=0 then monto end),2) total_sin_dudosas from v_adjudicaciones "
                                    "where monto is not null and es_venta=0 group by 1,2 order by 1, 3 desc",
    "Award RUTs found in the RUPE register": "select anio, count(distinct rut) ruts, count(distinct case when en_rupe=1 then rut end) en_rupe, "
                                             "round(100.0*count(distinct case when en_rupe=1 then rut end)/count(distinct rut),2) pct "
                                             "from v_adjudicaciones where rut is not null group by 1 order by 1",
    "Awarded amount found in the RUPE register (no sales, no doubtful lines)":
        "select anio, moneda, total, total_con_rut, total_en_rupe, round(100.0*total_en_rupe/total,2) pct, "
        "round(100.0*total_en_rupe/total_con_rut,2) pct_de_rut from v_cobertura_rupe where moneda in ('UYU','USD','EUR') order by 1, 2",
    "RUPE register": "select tipo_doc, estado, count(*) n, sum(posible_persona_fisica) posibles_personas from rupe_registro group by 1,2 order by 3 desc",
    "Do the lines add up to the page total?": "select anio, count(*) con_adjudicacion, sum(cuadra=1) cuadra, sum(cuadra=0) no_cuadra, "
                                              "sum(cuadra is null) no_comparable, sum(paginas_items>paginas_capturadas) paginas_faltantes from publicaciones "
                                              "where id in (select publicacion_id from adjudicaciones) group by 1 order by 1",
    "Pages not parsed": "select error, count(*) n from raw_files where error is not null group by 1 order by 2 desc limit 10",
}


def _cmd(_args) -> int:
    code = 0
    for title, sql in REPORTS.items():
        print(f"\n{title}")
        code |= _cmd_sql(argparse.Namespace(sql=sql, param=None, max_rows=200, width=60, json=False, quiet=True))
    return code


def register(subparsers) -> None:
    subparsers.add_parser("stats", help="counts, totals and parse quality").set_defaults(func=_cmd)
