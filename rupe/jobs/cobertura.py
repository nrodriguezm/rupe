"""What is loaded of the years that have no yearly file yet, month by month, in a small table: `cobertura_mensual`.

`rupe replay` builds it at the end, and `rupe publish` again in the copy. Whether a month is complete comes from the days that the collector
read whole (`recoleccion_tramos`), never from a comparison; the comparison is only the estimate `completitud_estimada`.
"""
from __future__ import annotations

from calendar import monthrange

from rupe.tools.core import local_day


def build(conn) -> int:
    """Replace the table. A month that has not begun when the collector last read a list has no row."""
    conn.execute("delete from cobertura_mensual")
    # the last whole year, to have an idea of how much is missing
    reference = conn.execute("select max(anio) from ocds_archivos where tipo = 'zip' and coalesce(huecos, '[]') = '[]'").fetchone()[0]
    usual = dict(conn.execute("select substr(fecha, 6, 2), count(*) from compras where anio = ? and clase = 'resultado' group by 1", (reference,)).fetchall())
    runs = [tuple(r) for r in conn.execute("select desde, hasta from recoleccion_tramos where lista = 'resultados'")]
    read = conn.execute("select max(actualizado) from recoleccion_tramos").fetchone()[0]
    rows = conn.execute("select anio, substr(fecha, 6, 2), sum(clase = 'llamado'), sum(clase = 'resultado'), sum(clase = 'resultado' and lineas_faltantes = 1) from compras "
                        "where anio not in (select anio from ocds_archivos where tipo = 'zip' and anio is not null) and anio >= (select min(substr(desde, 1, 4)) from recoleccion_tramos) "
                        "and fecha is not null group by 1, 2").fetchall() if read else []
    found = {(r[0], r[1]): tuple(r[2:]) for r in rows}
    done = 0
    for year in sorted({year for year, _ in found}):
        for month in (f"{m:02d}" for m in range(1, 13)):
            if (year, month) not in found and f"{year}-{month}" > local_day(read)[:7]:
                continue
            calls, outcomes, cut = found.get((year, month), (0, 0, 0))
            first, last = f"{year}-{month}-01", f"{year}-{month}-{monthrange(year, int(month))[1]}"
            complete = any(a <= first and last <= b for a, b in runs)
            estimate = min(100, round(100 * outcomes / usual[month], 1)) if usual.get(month) else None
            conn.execute("insert into cobertura_mensual values (?,?,?,?,?,?,?,?)", (year, int(month), calls, outcomes, int(complete), estimate, reference if estimate is not None else None, cut))
            done += 1
    return done
