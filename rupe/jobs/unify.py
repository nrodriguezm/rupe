"""One row per publication out of two sources: the pages of the site and ARCE's yearly files.

`build` fills `compras` (and its full-text index) and `ocds_compradores`. It is the last step of `rupe suppliers`,
`rupe replay` and `rupe bulk`, always from scratch and in one transaction, and it never touches the source tables. The
award lines are not copied: `v_adjudicaciones` takes those of `compras.fuente_lineas` and leaves the others out.

Which source wins (docs/bulk.md):
- Header: the page when there is one (it has the object, the procedure, the kind of outcome); else the file.
- Outcome and lines: the page, because it has the totals with taxes, except when (1) the page is still a call, (2) the
  page misses lines (over 100) and the file has more, or (3) the file was made after the page was captured and its lines
  say something else (an adjustment published in between).
"""
from __future__ import annotations

import json
from datetime import date, timedelta

# Days in a row without one outcome that no holiday explains: the longest in the good files is 4 (Easter). That of 2023 lacks 10 to 31 October.
HUECO_DIAS = 7

_COMPRADORES = """
    insert into ocds_compradores (codigo, nombre, inciso, unidad_ejecutora, n_paginas)
    with codigos as (select comprador_cod as codigo, max(comprador) as nombre from
                       (select comprador_cod, comprador from ocds_resultados union select comprador_cod, comprador from ocds_llamados)
                     where comprador_cod is not null group by 1),
         vistos as (select o.comprador_cod as codigo, p.inciso, p.unidad_ejecutora, count(*) as n from
                       (select publicacion_id, comprador_cod from ocds_resultados union select publicacion_id, comprador_cod from ocds_llamados) o
                     join publicaciones p on p.id = o.publicacion_id where o.comprador_cod is not null and p.inciso is not null group by 1, 2, 3),
         unidad as (select codigo, inciso, unidad_ejecutora, n, row_number() over (partition by codigo order by n desc, unidad_ejecutora) as k from vistos),
         inciso as (select substr(codigo, 1, instr(codigo, '-') - 1) as cod, inciso,
                           row_number() over (partition by substr(codigo, 1, instr(codigo, '-') - 1) order by sum(n) desc, inciso) as k
                    from vistos group by 1, 2)
    select c.codigo, c.nombre, coalesce(u.inciso, i.inciso), coalesce(u.unidad_ejecutora, c.nombre), coalesce(u.n, 0)
    from codigos c left join unidad u on u.codigo = c.codigo and u.k = 1
    left join inciso i on i.cod = substr(c.codigo, 1, instr(c.codigo, '-') - 1) and i.k = 1"""

# Per publication present in both: does the file say something else than the page, and is it newer?
_FUENTES = """
    create temp table fuentes as
    with h as (select publicacion_id as id, count(*) as n, sum(round(cantidad * precio_unitario, 2)) as t,
                      group_concat(distinct proveedor_id order by proveedor_id) as quien from adjudicaciones group by 1),
         f as (select publicacion_id as id, count(*) as n, sum(monto_sin_impuestos) as t,
                      group_concat(distinct proveedor_id order by proveedor_id) as quien from ocds_adjudicaciones group by 1)
    select p.id, case
        when p.clase = 'llamado' then 'archivo'
        when p.paginas_items > p.paginas_capturadas and coalesce(f.n, 0) > coalesce(h.n, 0)
          and (p.estado like 'adjudicada%') = (r.estado = 'adjudicada') then 'archivo'
        when a.generado > p.capturado and ((p.estado like 'adjudicada%') <> (r.estado = 'adjudicada') or r.estado = 'adjudicada' and (
          coalesce(f.n, 0) <> coalesce(h.n, 0) or abs(coalesce(f.t, 0) - coalesce(h.t, 0)) > 1 or f.quien is not h.quien)) then 'archivo'
        else 'pagina' end as lineas,
      p.clase = 'llamado' or a.generado > p.capturado as reemplaza
    from publicaciones p join ocds_resultados r on r.publicacion_id = p.id
    left join (select anio, max(generado) as generado from ocds_archivos where tipo = 'zip' group by 1) a on a.anio = r.archivo_anio
    left join h on h.id = p.id left join f on f.id = p.id"""

_COLUMNS = ("id, clase, fuente, fuente_lineas, inciso, unidad_ejecutora, inciso_norm, unidad_norm, tipo_procedimiento, numero, anio_compra, objeto, "
            "fecha, hora, anio, recepcion_ofertas, estado, fecha_compra, monto_total, moneda, n_items, lineas_faltantes, cuadra, original_id, source_url")

# A page, with the outcome of the file when that one wins. `gano` keeps the page's finer status when both agree that there was an award, or none.
_PAGINAS = f"""
    insert into compras ({_COLUMNS})
    select p.id, case when u.lineas = 'archivo' then 'resultado' else p.clase end, 'pagina',
      case when u.lineas = 'archivo' then 'archivo' when p.clase = 'resultado' then 'pagina' end,
      p.inciso, p.unidad_ejecutora, p.inciso_norm, p.unidad_norm, p.tipo_procedimiento, p.numero, p.anio_compra, p.objeto,
      case when u.lineas = 'archivo' then r.fecha else p.fecha_publicacion end, case when u.lineas = 'archivo' then r.hora else p.hora_publicacion end,
      case when u.lineas = 'archivo' then r.anio else p.anio end, p.recepcion_ofertas,
      case when u.lineas = 'archivo' and (p.clase = 'llamado' or (p.estado like 'adjudicada%') <> (r.estado = 'adjudicada')) then r.estado else p.estado end,
      case when u.lineas = 'archivo' and u.reemplaza then r.fecha_compra else p.fecha_compra end,
      case when u.lineas = 'archivo' and u.reemplaza then r.monto_total else p.monto_total end,
      case when u.lineas = 'archivo' and u.reemplaza then r.moneda else p.moneda end,
      case when u.lineas = 'archivo' then r.n_items else p.n_items end,
      case when u.lineas = 'archivo' then 0 else p.paginas_items > p.paginas_capturadas end,
      case when u.lineas = 'archivo' then null else p.cuadra end, e.publicacion_id, p.source_url
    from publicaciones p left join temp.fuentes u on u.id = p.id left join ocds_resultados r on r.publicacion_id = p.id
    left join temp.originales e on e.id = p.id order by p.id"""

# Only in the files: an outcome (with the texts of its call, when there was one), or a call without outcome.
_ARCHIVOS = f"""
    insert into compras ({_COLUMNS})
    select o.id, case when r.publicacion_id is null then 'llamado' else 'resultado' end, 'archivo', case when r.publicacion_id is not null then 'archivo' end,
      c.inciso, c.unidad_ejecutora, rupe_norm(c.inciso), rupe_norm(c.unidad_ejecutora),
      coalesce(l.tipo_procedimiento, r.tipo_procedimiento), coalesce(l.numero, r.numero), coalesce(l.anio_compra, r.anio_compra), coalesce(l.objeto, r.objeto),
      coalesce(r.fecha, l.fecha), case when r.fecha is null then l.hora else r.hora end, coalesce(r.anio, l.anio), l.recepcion_ofertas,
      case when r.publicacion_id is not null then r.estado when l.estado = 'cancelled' then 'llamado_cancelado' else 'llamado' end,
      r.fecha_compra, r.monto_total, r.moneda, coalesce(r.n_items, l.n_items), 0, null, e.publicacion_id, ? || o.id
    from (select publicacion_id as id from ocds_resultados union select publicacion_id from ocds_llamados) o
    left join ocds_resultados r on r.publicacion_id = o.id left join ocds_llamados l on l.publicacion_id = o.id
    left join ocds_compradores c on c.codigo = coalesce(r.comprador_cod, l.comprador_cod)
    left join temp.originales e on e.id = o.id
    where not exists (select 1 from publicaciones p where p.id = o.id) order by o.id"""

# Descriptions to search and to show in place of a missing object.
_ARTICULOS = """
    create temp table textos as select publicacion_id as id, group_concat(descripcion, char(10) order by orden) as items from (
      select x.publicacion_id, x.descripcion, min(x.orden) as orden from (
        select publicacion_id, orden, descripcion from ocds_adjudicaciones
        union all select i.publicacion_id, i.orden, i.descripcion from ocds_items_llamado i
          where not exists (select 1 from ocds_resultados r where r.publicacion_id = i.publicacion_id and r.n_items > 0)) x
      join compras c on c.id = x.publicacion_id and 'archivo' in (c.fuente, c.fuente_lineas) where x.descripcion is not null group by 1, 2) group by 1"""


def _huecos(conn) -> None:
    """Write in ocds_archivos the stretches of each yearly file without any outcome: that year is not complete."""
    for anio in [r[0] for r in conn.execute("select distinct anio from ocds_archivos where tipo = 'zip'")]:
        days = [date.fromisoformat(r[0]) for r in conn.execute(
            "select distinct fecha from ocds_resultados where archivo_anio = ? and anio = ? order by 1", (anio, anio))]
        marks = [date(anio - 1, 12, 31), *days, date(anio + 1, 1, 1)]
        gaps = [[(a + timedelta(days=1)).isoformat(), (b - timedelta(days=1)).isoformat()] for a, b in zip(marks, marks[1:]) if (b - a).days - 1 >= HUECO_DIAS]
        conn.execute("update ocds_archivos set huecos = ? where tipo = 'zip' and anio = ?", (json.dumps(gaps) if gaps else None, anio))


def build(conn) -> dict:
    """Rebuild everything in one transaction. Same input, same result."""
    from rupe import settings

    conn.commit()
    for table in ("fuentes", "originales", "textos"):
        conn.execute(f"drop table if exists temp.{table}")
    conn.execute("begin immediate")
    _huecos(conn)
    conn.execute("delete from ocds_compradores")
    conn.execute(_COMPRADORES)
    conn.execute(_FUENTES)
    conn.execute("create unique index temp.fuentes_id on fuentes(id)")
    # the publication that an extension or renewal belongs to
    conn.execute("create temp table originales as select relacionada_id as id, min(publicacion_id) as publicacion_id from relaciones "
                 "where relacionada_id is not null and tipo <> 'ajuste' group by 1")
    conn.execute("create unique index temp.originales_id on originales(id)")
    conn.execute("delete from compras")
    conn.execute(_PAGINAS)
    conn.execute(_ARCHIVOS, (settings.SOURCE_URL.format(id=""),))
    conn.execute("update compras set monto_total_con_impuestos = monto_total where monto_total is not null")
    conn.execute(_ARTICULOS)
    conn.execute("create unique index temp.textos_id on textos(id)")
    conn.execute("update compras set articulos = (select substr(replace(items, char(10), '; '), 1, 300) from temp.textos t where t.id = compras.id) "
                 "where fuente = 'archivo'")
    ddl = conn.execute("select sql from sqlite_master where name = 'compras_fts'").fetchone()[0]
    conn.execute("drop table compras_fts")        # much faster than deleting its rows
    conn.execute(ddl)
    conn.execute("insert into compras_fts (rowid, objeto, items, comprador) select c.pid, f.objeto, concat_ws(char(10), f.items, t.items), f.comprador "
                 "from compras c join publicaciones p on p.id = c.id join publicaciones_fts f on f.rowid = p.pid left join temp.textos t on t.id = c.id")
    conn.execute("insert into compras_fts (rowid, objeto, items, comprador) select c.pid, c.objeto, t.items, "
                 "concat_ws(' | ', c.inciso, c.unidad_ejecutora) from compras c left join temp.textos t on t.id = c.id where c.fuente = 'archivo'")
    conn.commit()
    return {f"{fuente}/{lineas or '-'}": n for fuente, lineas, n in
            conn.execute("select fuente, fuente_lineas, count(*) from compras group by 1, 2 order by 1, 2")}
