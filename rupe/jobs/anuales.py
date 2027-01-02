"""The totals of the whole State by year and currency, in a small table: `totales_anuales`.

Adding up every award line takes seconds, and the notes beside "how much did the State buy each year" asked for it again and again: the whole call reached the limit of the server.
`rupe suppliers` builds it at the end, and `rupe publish` builds it again in the copy. The amounts are not rounded, so that a total of several years made from them is the same as one over the lines.
"""
from __future__ import annotations


def build(conn) -> int:
    """Replace the table. A publication has one year, so the counts of several years add up."""
    conn.execute("delete from totales_anuales")
    return conn.execute("""
        insert into totales_anuales (anio, moneda, publicaciones, publicaciones_sin_dudosas, lineas, lineas_dudosas, total_sin_impuestos, total_sin_impuestos_sin_dudosas, monto_lineas_dudosas)
        select anio, moneda, count(distinct publicacion_id), count(distinct case when monto_dudoso = 0 then publicacion_id end), count(*), sum(monto_dudoso), sum(monto_sin_impuestos),
               sum(case when monto_dudoso = 0 then monto_sin_impuestos end), sum(case when monto_dudoso = 1 then monto_sin_impuestos end)
        from v_adjudicaciones where es_venta = 0 group by anio, moneda order by anio, moneda""").rowcount
