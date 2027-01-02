"""The additions beside the rows of a query: ready totals, their own time, and what run 15 of the chatbot got wrong. Every name and amount is invented."""
import json
import time

import pytest

from rupe.jobs import anuales, mayores, publish
from rupe.tools import core
from rupe.tools.core import call_tool

INTENDENCIA, JUNTA = "INTENDENCIA DE PRUEBA", "JUNTA DEPARTAMENTAL DE PRUEBA"
EXAMPLE = ("select anio, moneda, count(distinct case when monto_dudoso = 0 then publicacion_id end) as compras, round(sum(case when monto_dudoso = 0 then monto_sin_impuestos end)) as total, sum(monto_dudoso) as lineas_dudosas, "
           "round(sum(case when monto_dudoso = 0 and publicacion_id <> '600000' then monto_sin_impuestos end)) as sin_600000\nfrom v_adjudicaciones where es_venta = 0 and moneda in ('UYU', 'USD') group by anio, moneda order by anio, moneda")


def sql(text, **more):
    return call_tool("rupe_sql_query", {"sql": text, **more})


def purchase(conn, pid, year, lines, unit=INTENDENCIA, state="adjudicada_totalmente"):
    conn.execute("insert into publicaciones (id, clase, estado, n_items, paginas_items, source_url, raw_path, capturado, n_capturas, parser_version) values (?, 'resultado', 'x', 1, 1, 'x', 'x', 'x', 1, 'x')", (pid,))
    conn.execute("insert into compras (id, publicacion_id, clase, fuente, fuente_lineas, inciso, inciso_norm, unidad_ejecutora, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                 "values (?, ?, 'resultado', 'pagina', 'pagina', ?, ?, ?, ?, ?, ?, ?, 1, 0, 'x')", (pid, pid, INTENDENCIA, INTENDENCIA, unit, unit, f"{year}-03-01", year, state))
    for n, (currency, amount, supplier) in enumerate(lines):
        conn.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, descripcion, proveedor_id) values (?, ?, 1, ?, ?, 'COSA', ?)", (pid, n, amount, currency, supplier))


@pytest.fixture
def state(database):
    """Purchases of four years in three currencies, with flagged lines, a sale, and five suppliers, two of them natural persons."""
    database.execute("pragma foreign_keys = off")
    suppliers = []
    for n in range(5):
        suppliers.append(database.execute("insert into proveedores (tipo_doc, doc, nombre, nombre_norm, posible_persona_fisica, n_adjudicaciones) values ('EMPRESA_EXTRANJERA', ?, ?, ?, ?, 1)",
                                          (f"E{n}", f"Proveedor {n}", f"PROVEEDOR {n}", int(n > 2))).lastrowid)
    for n in range(40):
        purchase(database, f"60{n:04d}"[:6] if n else "600000", 2021 + n % 4, [("UYU", 1000.335 + n, suppliers[n % 5]), ("UYU", 0.005 * n, suppliers[(n + 1) % 5]), *([("USD", 77.77 * n, suppliers[2])] if n % 3 == 0 else []), *([("UYI", 5.5, suppliers[0])] if n == 8 else [])])
    purchase(database, "610000", 2022, [("UYU", 4e9, suppliers[0]), ("USD", 2e8, suppliers[0]), ("UYU", 10, suppliers[1])])
    purchase(database, "610001", 2023, [("UYU", -500, suppliers[0])])
    database.commit()
    mayores.build(database)
    anuales.build(database)
    database.commit()
    return database


QUERIES = [EXAMPLE, EXAMPLE.replace(" and moneda in ('UYU', 'USD')", ""), EXAMPLE.replace("es_venta = 0 and", "es_venta = 0 and anio between 2022 and 2024 and"),
           "select anio, count(*), count(distinct publicacion_id) n, sum(monto_sin_impuestos), round(sum(case when monto_dudoso = 1 then monto_sin_impuestos end), 2) as raras from v_adjudicaciones where moneda = 'UYU' and es_venta = 0 group by 1",
           "select moneda as m, anio, round(sum(monto_sin_impuestos), 2) as total, count(*) as lineas from v_adjudicaciones where es_venta = 0 and monto_dudoso = 0 and anio >= 2022 group by anio, moneda order by 2",
           "select anio, moneda, sum(case when monto_dudoso = 0 and publicacion_id <> '610000' then monto_sin_impuestos end) as x from v_adjudicaciones where es_venta = 0 and anio in (2021, 2022) group by 1, 2"]


@pytest.mark.parametrize("query", QUERIES)
def test_the_ready_totals_are_those_of_the_lines(state, query, monkeypatch):
    read = []
    real = core._from_state_table
    monkeypatch.setattr(core, "_from_state_table", lambda *a: read.append(real(*a)) or read[-1])
    ready = sql(query)
    assert read and read[0], "it must come from the table"
    state.execute("delete from totales_anuales")
    state.commit()
    direct = sql(query)
    assert read[1] is None and direct["totales_de_la_consulta"]
    for name in ("rows", "totales_de_la_consulta", "lineas_dudosas_por_anio", "mayores_compras_por_anio", "note"):
        assert json.dumps(ready.get(name)).replace(".0", "") == json.dumps(direct.get(name)).replace(".0", "") or _close(ready[name], direct[name]), name


def _close(a, b) -> bool:
    return [list(r) for r in a] == [list(r) for r in b] and all(x == y or x == pytest.approx(y, abs=1e-6) for p, q in zip(a, b) for x, y in zip(p.values(), q.values()))


def test_the_table_has_each_year_as_the_lines_do(state):
    rows = state.execute("select anio, moneda, count(distinct publicacion_id), sum(monto_dudoso), round(sum(monto_sin_impuestos), 2) from v_adjudicaciones where es_venta = 0 group by 1, 2 order by 1, 2").fetchall()
    assert [tuple(r) for r in rows] == [tuple(r) for r in state.execute("select anio, moneda, publicaciones, lineas_dudosas, round(total_sin_impuestos, 2) from totales_anuales order by 1, 2")]
    assert sum(r[3] for r in rows) == 2


@pytest.mark.parametrize("query", [EXAMPLE.replace("es_venta = 0 and ", ""), EXAMPLE.replace("es_venta = 0", "es_venta = 1"), EXAMPLE.replace("where", "where inciso_norm = 'X' and"), EXAMPLE.replace("es_venta = 0 and", "es_venta = 0 and anio = 2022 or")])
def test_other_queries_do_not_read_the_table(state, query):
    conn = core._guarded(None, 5)
    assert not (whole := core._without_years(query)) or core._from_state_table(conn, whole, None) is None
    conn.close()


def test_a_table_made_from_other_lines_is_not_used(state):
    state.execute("update adjudicaciones set precio_unitario = 90000 where publicacion_id = '600000' and orden = 0")
    state.commit()
    result = sql(EXAMPLE)
    total = next(t for t in result["totales_de_la_consulta"] if t["moneda"] == "UYU")
    assert total["total"] - total["sin_600000"] == 90000


def test_an_earlier_copy_and_the_published_one(state, tmp_path, monkeypatch):
    assert publish.publish(core.settings.DB_PATH, tmp_path / "public" / "rupe.db")["totales_anuales"] == state.execute("select count(*) from totales_anuales").fetchone()[0] > 0
    before = sql(EXAMPLE)["totales_de_la_consulta"]
    state.execute("drop table totales_anuales")
    state.commit()
    assert sql(EXAMPLE)["totales_de_la_consulta"] == before


def test_the_additions_never_make_a_timeout_of_a_query_that_succeeded(state, monkeypatch):
    real = core._without_years
    endless = "with recursive c(x) as (select 1 union all select x + 1 from c) select sum(x) as total from c"
    monkeypatch.setattr(core, "_without_years", lambda text: endless if real(text) else None)
    monkeypatch.setattr(core, "EXTRAS_SECONDS", (0.2, 0.4))
    started = time.monotonic()
    result = sql(EXAMPLE)
    assert time.monotonic() - started < 3 and "error" not in result and result["row_count"] == 9
    assert result["extras_omitidos"] == ["totales_de_la_consulta"] and "extras_omitidos: " in result["note"] and "totales_de_la_consulta" not in result
    assert result["cobertura"], "what takes no time stays"
    monkeypatch.undo()


def test_the_time_of_the_additions_is_their_own(state, monkeypatch):
    """The query used nearly all of its time."""
    real = core._coverage_of_query

    def late(conn, *args):
        time.sleep(0.6)
        return real(conn, *args)

    monkeypatch.setattr(core, "_coverage_of_query", late)
    result = core.sql_query(EXAMPLE, timeout_s=0.5)
    assert result["totales_de_la_consulta"] and "extras_omitidos" not in result


def test_hints_of_qualify_and_of_parameters(state):
    error = sql("select publicacion_id, row_number() over (order by fecha) as puesto from compras qualify puesto <= 5")["error"]
    assert "QUALIFY is not SQLite" in error["hint"] and "outer query or CTE" in error["hint"]
    assert "drop params" in sql("select 1", params=["x"])["error"]["hint"]
    assert "one value for each ?" in sql("select ?, ?", params=["x"])["error"]["hint"]


RANKED = ("with t as (select publicacion_id, fecha, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where es_venta = 0 and monto_dudoso = 0 and moneda = 'UYU' group by publicacion_id, moneda), "
          "n as (select *, row_number() over (partition by moneda order by total desc) as puesto, min(fecha) over (partition by moneda) as desde from t) select * from n {} order by moneda, puesto")


def test_no_warning_of_ties_when_every_row_is_here(state):
    state.execute("update adjudicaciones set precio_unitario = 5000, cantidad = 1 where publicacion_id in ('600001', '600002') and orden = 0")
    state.execute("update adjudicaciones set precio_unitario = 0 where publicacion_id in ('600001', '600002') and orden = 1")
    state.commit()
    result = sql(RANKED.format(""))
    assert not result["truncated"] and "aviso_empates" not in result and sorted(result["empates"][0]["publicaciones"]) == ["600001", "600002"]
    assert "aviso_empates" not in sql(RANKED.format("") + " limit 2000")
    cut = sql(RANKED.format("where puesto <= 1"))                      # the other one is looked for
    assert sorted(cut["empates"][0]["publicaciones"]) == ["600001", "600002"]
    assert not core._returns_every_row(RANKED.format("where puesto <= 1"), 1, False) and not core._returns_every_row("select 1 limit 3", 3, False) and core._returns_every_row("select 1 limit 3", 2, False)
    assert not core._returns_every_row("select 1", 1, True)


def test_a_ranking_of_suppliers_says_first_how_many_there_are(state):
    query = ("select case when posible_persona_fisica = 1 then '(personas físicas)' else proveedor end as quien, round(sum(monto_sin_impuestos)) as total, count(*) over () as filas from v_adjudicaciones "
             "where inciso_norm = 'INTENDENCIA DE PRUEBA' and moneda = 'UYU' and es_venta = 0 and monto_dudoso = 0 group by case when posible_persona_fisica = 1 then 0 else proveedor_id end order by total desc limit 3")
    result = sql(query)
    firms, people = state.execute("select count(distinct case when posible_persona_fisica = 0 then proveedor_id end), count(distinct case when posible_persona_fisica = 1 then proveedor_id end) from v_adjudicaciones "
                                  "where inciso_norm = 'INTENDENCIA DE PRUEBA' and moneda = 'UYU' and es_venta = 0 and monto_dudoso = 0").fetchone()
    assert people > 1 and result["rows"][0][2] == firms + 1
    assert list(result)[0] == "proveedores_frase" and result["proveedores_frase"] == f"En pesos (UYU), {firms + people} proveedores distintos: {firms} empresas y organismos y {people} personas físicas."
    assert "proveedores_frase" not in sql(query.replace("es_venta = 0", "es_venta = 0 and posible_persona_fisica = 0")) and "proveedores_frase" not in sql(EXAMPLE)


def test_a_count_by_status_of_an_intendencia_comes_also_without_its_junta(state):
    for pid, unit in (("620000", INTENDENCIA), ("620001", INTENDENCIA), ("620002", JUNTA)):
        purchase(state, pid, 2025, [], unit, "sin_efecto")
    state.commit()
    result = sql("select c.estado, count(*) as n from compras c where c.inciso_norm = ? and c.anio = 2025 group by 1".replace("?", f"'{INTENDENCIA}'"))
    assert result["rows"] == [["sin_efecto", 3]] and list(result)[0] == "solo_la_intendencia"
    assert result["solo_la_intendencia"] == {"unidad_norm": INTENDENCIA, "columns": ["estado", "n"], "rows": [["sin_efecto", 2]]}
    for other in (f"select estado, count(*) from compras where inciso_norm = '{INTENDENCIA}' and unidad_norm = '{INTENDENCIA}' group by 1", f"select estado, count(*) from compras where inciso_norm = '{INTENDENCIA}' and anio = 2021 group by 1"):
        assert "solo_la_intendencia" not in sql(other)
    search = call_tool("rupe_search_publications", {"estado": "sin_efecto"})
    assert {b["inciso"]: b["n"] for b in search["total_por_comprador"]} == {INTENDENCIA: 2, JUNTA: 1} and search["total"] == 3


def test_uyi_is_labelled_and_never_read_as_ui(state):
    result = call_tool("rupe_buyer_awards", {"buyer": INTENDENCIA})
    assert "no dice" in result["moneda_uyi_nota"] and all(("moneda_etiqueta" in row) == (row["moneda"] == "UYI") for row in result["totals_all_years"]) and any(r["moneda"] == "UYI" for r in result["totals_all_years"])
    assert "moneda_uyi_nota" in sql("select moneda, count(*) from v_adjudicaciones group by 1") and "moneda_uyi_nota" not in sql("select 'UYU' as moneda")


def test_the_dates_covered_are_those_of_the_whole_table(state):
    low, high = state.execute("select min(fecha), max(fecha) from compras where anio >= (select min(anio) from compras where clase = 'resultado')").fetchone()
    found = call_tool("rupe_describe_schema")["coverage"]
    assert (found["fecha_min"], found["fecha_max"]) == (low, high)
