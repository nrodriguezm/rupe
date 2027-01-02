"""The largest purchases of each year and currency, in a small table: `mayores_compras`.

A ranking over every award line needs more temporary space than the query server has, and "the largest purchases of each year" is asked all the time.
`rupe suppliers` and `rupe replay` build it at the end, and `rupe publish` builds it again in the copy, from the texts already masked. No supplier is in it, only how many there are.
"""
from __future__ import annotations

from rupe.tools import core

TOP = 10                  # of each year and currency
TIES = 20                 # ids listed of those with the same amount


def build(conn) -> int:
    """Replace the table. By the amount without implausible lines, like `largest` of the tools. Same input, same result."""
    conn.execute("drop table if exists temp.por_compra")
    conn.execute("""
        create temp table por_compra as
        select publicacion_id, anio, moneda, max(fecha) as fecha, round(sum(case when monto_dudoso = 0 then monto_sin_impuestos end), 2) as total, count(distinct proveedor_id) as proveedores,
               sum(monto_dudoso) as lineas_dudosas, round(sum(case when monto_dudoso = 1 then monto_sin_impuestos end), 2) as monto_lineas_dudosas
        from v_adjudicaciones where es_venta = 0 and anio is not null group by publicacion_id, moneda""")
    top = [tuple(r) for r in conn.execute("""
        select * from (select anio, moneda, row_number() over (partition by anio, moneda order by total desc, fecha desc, publicacion_id) as puesto, publicacion_id, fecha, total,
                              proveedores, lineas_dudosas, monto_lineas_dudosas from temp.por_compra where total > 0) where puesto <= ? order by anio, moneda, puesto""", (TOP,))]
    equal: dict = {}
    for pid, *key in conn.execute("""
        select publicacion_id, anio, moneda, total from temp.por_compra
        where (anio, coalesce(moneda, ''), total) in (select anio, coalesce(moneda, ''), total from temp.por_compra where total > 0 group by 1, 2, 3 having count(*) > 1) order by fecha desc, publicacion_id"""):
        equal.setdefault(tuple(key), []).append(pid)
    conn.execute("drop table temp.por_compra")
    items = core._main_items(conn, list(dict.fromkeys(row[3] for row in top)), "es_venta = 0")
    conn.execute("delete from mayores_compras")
    for anio, moneda, puesto, pid, fecha, total, proveedores, dudosas, monto_dudosas in top:
        same = [i for i in equal.get((anio, moneda, total), []) if i != pid]
        item = items.get((pid, moneda), {})
        conn.execute("""
            insert into mayores_compras (anio, moneda, puesto, publicacion_id, fecha, total_sin_impuestos, inciso, inciso_norm, unidad_ejecutora, numero, que, rubro_principal, rubro_principal_pct,
                                         proveedores, lineas_dudosas, monto_lineas_dudosas, aviso_lineas_repetidas, empates, empate_con, source_url)
            select ?, ?, ?, id, ?, ?, inciso, inciso_norm, unidad_ejecutora, numero, substr(coalesce(objeto, ?, articulos), 1, 200), ?, ?, ?, ?, ?, ?, ?, ?, source_url from compras where id = ?""",
                     (anio, moneda, puesto, fecha, total, item.get("rubro_principal"), item.get("rubro_principal"), item.get("rubro_principal_pct"), proveedores, dudosas, monto_dudosas,
                      core._WARNINGS.get(pid), len(same), ",".join(same[:TIES]) or None, pid))
    return len(top)
