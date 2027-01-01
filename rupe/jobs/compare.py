"""`rupe compare`: the pages against the yearly files, publication by publication. Read only; the reading is in docs/bulk.md."""
from __future__ import annotations

from rupe.jobs.sql import _table
from rupe.tools import core

YEARS = "(select anio from ocds_archivos where tipo = 'zip')"

# Per publication present in both with lines in both. Amounts without taxes; the file's missing currency counts as USD, as in v_adjudicaciones,
# and UR / UI / UYI as one, because the file merges them.
_SETUP = f"""
create temp table ambas as
  select p.id, p.anio, p.paginas_items > p.paginas_capturadas as incompleta,
         exists (select 1 from relaciones r where r.publicacion_id = p.id and r.tipo = 'ajuste' and r.fecha >= substr(a.generado, 1, 10)) as ajuste_posterior
  from publicaciones p join ocds_resultados o on o.publicacion_id = p.id left join ocds_archivos a on a.tipo = 'zip' and a.anio = o.archivo_anio
  where p.clase = 'resultado' and p.n_items > 0 and o.n_items > 0;
create temp table lp as select publicacion_id as id, count(*) as n, group_concat(distinct proveedor_rut order by proveedor_rut) as ruts
  from adjudicaciones group by 1;
create temp table la as select publicacion_id as id, count(*) as n, group_concat(distinct proveedor_rut order by proveedor_rut) as ruts
  from ocds_adjudicaciones group by 1;
create unique index lp_id on lp(id);
create unique index la_id on la(id);
create temp table montos as
  select id, moneda, sum(pagina) as pagina, sum(archivo) as archivo from (
    select publicacion_id as id, case when moneda in ('UR', 'UI') then 'UR/UI' else moneda end as moneda, round(cantidad * precio_unitario, 2) as pagina, 0.0 as archivo from adjudicaciones
    union all select publicacion_id, case when moneda in ('UR', 'UI', 'UYI') then 'UR/UI' else coalesce(moneda, 'USD') end, 0.0, monto_sin_impuestos from ocds_adjudicaciones)
  where id in (select id from ambas) and moneda is not null group by 1, 2
"""

REPORTS = {
    "Outcomes: in both, only on the pages, only in the files":
        f"""select anio, fuente, estado, count(*) as n from (
              select p.anio, case when o.publicacion_id is null then 'pagina' else 'ambas' end as fuente, p.estado from publicaciones p
                left join ocds_resultados o on o.publicacion_id = p.id where p.clase = 'resultado' and p.anio in {YEARS}
              union all select o.anio, case when l.publicacion_id is null then 'archivo, sin llamado' else 'archivo, con llamado' end, o.estado from ocds_resultados o
                left join ocds_llamados l on l.publicacion_id = o.publicacion_id where not exists (select 1 from publicaciones p where p.id = o.publicacion_id and p.clase = 'resultado'))
            group by 1, 2, 3 order by 1, 2, 4 desc""",
    "Calls of the pages without outcome, and whether the files have one":
        f"""select p.anio, count(*) as sin_resultado, sum(o.publicacion_id is not null) as con_resultado_en_archivo, sum(l.publicacion_id is not null) as llamado_en_archivo,
              sum(l.estado = 'cancelled') as cancelados from publicaciones p left join ocds_resultados o on o.publicacion_id = p.id
            left join ocds_llamados l on l.publicacion_id = p.id where p.clase = 'llamado' and p.anio in {YEARS} group by 1""",
    "Outcomes in both: date, unit, was there an award":
        """select p.anio, count(*) as n, sum(p.fecha_publicacion is o.fecha) as misma_fecha, sum(p.unidad_norm is rupe_norm(o.comprador)) as misma_unidad,
              sum((p.estado like 'adjudicada%') = (o.estado = 'adjudicada')) as mismo_resultado
            from publicaciones p join ocds_resultados o on o.publicacion_id = p.id where p.clase = 'resultado' group by 1""",
    "Outcomes with lines in both: suppliers and lines":
        """select anio, incompleta, ajuste_posterior, count(*) as n, sum(lp.ruts is la.ruts) as mismos_ruts, sum(lp.n = la.n) as mismas_lineas
            from ambas join lp using (id) join la using (id) group by 1, 2, 3""",
    "Amounts per publication and currency": """
        select a.anio, a.incompleta, a.ajuste_posterior, m.moneda, count(*) as n, sum(abs(m.pagina - m.archivo) <= 0.01) as iguales,
          sum(abs(m.pagina - m.archivo) > 0.01 and abs(m.pagina - m.archivo) <= 0.01 * abs(m.pagina)) as hasta_1_pct,
          sum(abs(m.pagina - m.archivo) > max(0.01, 0.01 * abs(m.pagina))) as distintos from montos m join ambas a using (id) group by 1, 2, 3, 4""",
    "Outcomes by month": """
        select substr(fecha, 1, 7) as mes, sum(en_pagina) as paginas, sum(en_archivo) as archivos from (
          select fecha_publicacion as fecha, 1 as en_pagina, 0 as en_archivo from publicaciones where clase = 'resultado'
          union all select fecha, 0, 1 from ocds_resultados) group by 1 order by 1""",
    "Awarded without taxes, no sales, no doubtful lines: publications that are on the pages, and only in the files": """
        select v.anio, v.moneda, sum(p.id is not null) as lineas_en_paginas, round(sum(case when p.id is not null then v.monto_sin_impuestos end), 2) as en_paginas,
          sum(p.id is null) as lineas_solo_archivo, round(sum(case when p.id is null then v.monto_sin_impuestos end), 2) as solo_archivo
        from v_adjudicaciones v left join publicaciones p on p.id = v.publicacion_id and p.clase = 'resultado'
        where v.es_venta = 0 and v.monto_dudoso = 0 and v.moneda in ('UYU', 'USD', 'EUR') group by 1, 2""",
    "Doubtful lines": """
        select publicacion_id, fuente, fecha, inciso, substr(descripcion, 1, 40) as descripcion, cantidad, precio_unitario, moneda, moneda_inferida, monto_sin_impuestos
        from v_adjudicaciones where monto_dudoso = 1 order by moneda, monto_sin_impuestos desc""",
}


def reports(conn):
    conn.executescript("".join(f"drop table if exists temp.{t};" for t in ("ambas", "lp", "la", "montos")) + _SETUP)
    for title, sql in REPORTS.items():
        cur = conn.execute(sql)
        yield title, [d[0] for d in cur.description], [list(r) for r in cur.fetchall()]


def _cmd(_args) -> int:
    conn = core.connect_ro()
    try:
        for title, columns, rows in reports(conn):
            print(f"\n{title}\n{_table(columns, rows, 60)}")
    finally:
        conn.close()
    return 0


def register(subparsers) -> None:
    subparsers.add_parser("compare", help="the parsed pages against ARCE's yearly files").set_defaults(func=_cmd)
