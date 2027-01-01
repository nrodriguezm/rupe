"""`rupe stats`: what the database holds and how well it was parsed."""
from __future__ import annotations

from rupe.jobs.sql import _table
from rupe.tools import core

REPORTS = {
    "Publications by year and source (pagina = the site, archivo = ARCE's yearly files)": "select * from v_cobertura_fuentes",
    "Yearly files": "select archivo, generado, descargado, releases, bytes, huecos from ocds_archivos where tipo = 'zip' order by 1",
    "Awards by year": "select anio, fuente, count(*) lineas, count(distinct publicacion_id) publicaciones, count(distinct rut) ruts "
                      "from v_adjudicaciones group by 1, 2 order by 1, 2",
    "Awarded by year and currency, without taxes": "select anio, moneda, count(*) lineas, round(sum(monto_sin_impuestos),2) total, sum(monto_dudoso) dudosas, "
                                                   "round(sum(case when monto_dudoso=0 then monto_sin_impuestos end),2) total_sin_dudosas from v_adjudicaciones "
                                                   "where monto_sin_impuestos is not null and es_venta=0 group by 1,2 order by 1, 3 desc",
    "Award RUTs found in the RUPE register": "select anio, count(distinct rut) ruts, count(distinct case when en_rupe=1 then rut end) en_rupe, "
                                             "round(100.0*count(distinct case when en_rupe=1 then rut end)/count(distinct rut),2) pct "
                                             "from v_adjudicaciones where rut is not null group by 1 order by 1",
    "Awarded amount found in the RUPE register (no sales, no doubtful lines)":
        "select anio, moneda, total, total_con_rut, total_en_rupe, round(100.0*total_en_rupe/total,2) pct, "
        "round(100.0*total_en_rupe/total_con_rut,2) pct_de_rut from v_cobertura_rupe where moneda in ('UYU','USD','EUR') order by 1, 2",
    "RUPE register": "select tipo_doc, estado, count(*) n, sum(posible_persona_fisica) posibles_personas from rupe_registro group by 1,2 order by 3 desc",
    "Pages: do the lines add up to the total?": "select anio, count(*) con_adjudicacion, sum(cuadra=1) cuadra, sum(cuadra=0) no_cuadra, "
                                              "sum(cuadra is null) no_comparable, sum(paginas_items>paginas_capturadas) paginas_faltantes from publicaciones "
                                              "where id in (select publicacion_id from adjudicaciones) group by 1 order by 1",
    "Pages not parsed": "select error, count(*) n from raw_files where error is not null group by 1 order by 2 desc limit 10",
}


def _cmd(_args) -> int:
    conn = core.connect_ro()          # not through the query tool: one report reads internal tables
    try:
        for title, sql in REPORTS.items():
            cur = conn.execute(sql)
            print(f"\n{title}\n{_table([d[0] for d in cur.description], [list(r) for r in cur], 60)}")
    finally:
        conn.close()
    return 0


def register(subparsers) -> None:
    subparsers.add_parser("stats", help="counts, totals and parse quality").set_defaults(func=_cmd)
