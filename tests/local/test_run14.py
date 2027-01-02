"""What run 14 of the chatbot got wrong. Every name and amount is invented."""
import json
import re

import pytest

from rupe.jobs import cobertura, publish, recoleccion
from rupe.tools import core
from rupe.tools.core import call_tool

READ = "2027-01-02T09:00:00Z"
BEFORE = "las primeras 100 líneas de cada compra"


def sql(text, **more):
    return call_tool("rupe_sql_query", {"sql": text, **more})


def outcome(conn, pid, fecha, clase="resultado", buyer="Intendencia de Prueba", amount=100.0, currency="UYU", cut=0):
    conn.execute("insert or replace into compras (id, publicacion_id, clase, fuente, fuente_lineas, inciso, inciso_norm, unidad_ejecutora, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                 "values (?, ?, ?, 'pagina', 'pagina', ?, ?, 'U', 'U', ?, ?, ?, 1, ?, 'x')",
                 (pid, pid, clase, buyer, buyer.upper(), fecha, int(fecha[:4]), "adjudicada_totalmente" if clase == "resultado" else "llamado", cut))
    conn.execute("insert or replace into publicaciones (id, clase, estado, n_items, paginas_items, source_url, raw_path, capturado, n_capturas, parser_version) values (?, ?, 'x', 1, 1, 'x', 'x', 'x', 1, 'x')", (pid, clase))
    if clase == "resultado":
        supplier = conn.execute("select id from proveedores where rut = '219999990016'").fetchone()[0]
        conn.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, descripcion, proveedor_id) values (?, 1, 1, ?, ?, 'COSA', ?)", (pid, amount, currency, supplier))


def yearly_file(conn, year):
    required = [r[1] for r in conn.execute("pragma table_info(ocds_archivos)") if r[3] and r[4] is None and r[1] not in ("anio", "tipo")]
    conn.execute(f"insert into ocds_archivos (anio, tipo{''.join(', ' + c for c in required)}) values (?, 'zip'{', ?' * len(required)})", (year, *[f"{c}{year}" for c in required]))


@pytest.fixture
def state(database):
    """2025 whole, and outcomes of 2026 all over the year."""
    yearly_file(database, 2024)
    yearly_file(database, 2025)
    for n in range(10):
        outcome(database, f"70{n}", f"2025-02-{n + 1:02d}")
    outcome(database, "750", "2026-02-03")
    outcome(database, "751", "2026-02-20")
    outcome(database, "752", "2026-12-31", cut=1)
    database.commit()
    return database


def coverage_with(conn, read=READ, **runs):
    recoleccion.write(conn, {lista: [(*run, read) for run in mine] for lista, mine in runs.items()})
    cobertura.build(conn)
    conn.commit()
    found = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["coverage"]
    phrase = next((p for p in found.get("anios_parciales", []) if p["anio"] == 2026), {})
    if phrase:
        assert sql("select count(*) from compras where anio = 2026")["cobertura"] == f"Cobertura: {phrase['frase']}."
        assert phrase["frase"] in found["frase"] and phrase["frase"] in found["aviso"]
    return found, phrase


def test_calls_and_outcomes_have_each_their_own_date(state):
    """'solo compras con llamado publicado, hasta el 26 de abril' stood beside a purchase of October."""
    assert coverage_with(state)[1] == {}            # the collector never ran
    calls = [("2026-04-01", "2026-04-26")]
    # a day read apart, in March, completes nothing
    for outcomes in ({}, {"resultados": [("2026-03-24", "2026-03-24")]}):
        found, year = coverage_with(state, llamados=calls, **outcomes)
        assert year["frase"] == "2026 es parcial, en carga: llamados hasta el 26 de abril y resultados incompletos en todos los meses (hay algunos hasta el 31 de diciembre)"
        assert (year["llamados_hasta"], year["resultados_hasta"], year["ultimo_resultado"], year["estado"], year["llamados_listados_desde"]) == ("2026-04-26", None, "2026-12-31", "en carga", "2026-04-01")
        assert found["resultados_completos_hasta"] == "2025-12-31" and found["ultimo_resultado_del_comprador"] == "2026-12-31"
        assert "31 de diciembre de 2026" in found["ultimo_resultado_nota"] and "solo hasta el 31 de diciembre de 2025" in found["ultimo_resultado_nota"]


def test_the_sentence_follows_the_collector_until_the_year_is_complete(state):
    # the day read apart is the last run, and not the one that counts
    found, year = coverage_with(state, llamados=[("2026-04-01", "2026-12-31")], resultados=[("2026-01-01", "2026-02-10"), ("2026-03-24", "2026-03-24")])
    assert year["frase"] == ("2026 es parcial, en carga: llamados hasta el 31 de diciembre y resultados completos (sin ampliaciones) hasta el 10 de febrero y parciales después (hay algunos hasta el 31 de diciembre)")
    assert found["resultados_completos_hasta"] == year["resultados_hasta"] == "2026-02-10"
    assert state.execute("select completo from cobertura_mensual where anio = 2026 and mes < 3 order by mes").fetchall()[0][0] == 1
    found, year = coverage_with(state, llamados=[("2026-04-01", "2026-12-31")], resultados=[("2026-01-01", "2026-12-30")])
    assert year["estado"] == "en carga"
    # the calls of January to March are listed last
    found, year = coverage_with(state, llamados=[("2026-01-01", "2026-02-01"), ("2026-04-01", "2027-01-03")], resultados=[("2026-01-01", "2027-01-03")])
    assert year["frase"] == "2026 es parcial, en carga: llamados hasta el 31 de diciembre y resultados completos, sin ampliaciones" and year["llamados_listados_desde"] == "2026-04-01"
    found, year = coverage_with(state, llamados=[("2026-01-01", "2027-01-03")], resultados=[("2026-01-01", "2027-01-03")])
    assert year["frase"] == f"2026 completo según las listas del sitio, sin ampliaciones y con {BEFORE}" and year["estado"] == "completo"
    assert "ultimo_resultado_nota" not in found and "say that they are partial" not in found["aviso"].split("2026: read whole")[1] and "Do not compare" in found["aviso"]
    assert len(year["no_incluye"]) == 3 and year["compras_con_lineas_faltantes"] == 1


def test_a_year_that_is_not_over(state):
    outcome(state, "760", "2027-05-08")
    found, _ = coverage_with(state, read="2027-05-10T09:00:00Z", llamados=[("2026-01-01", "2027-05-09")], resultados=[("2026-01-01", "2027-05-09")])
    old, new = found["anios_parciales"][-2:]
    assert old["estado"] == "completo" and new["frase"] == "2027 es parcial, en curso: llamados hasta el 9 de mayo y resultados completos (sin ampliaciones) hasta el 9 de mayo"
    assert state.execute("select max(mes) from cobertura_mensual where anio = 2027").fetchone()[0] == 5
    # before the lists get to it
    found, _ = coverage_with(state, read="2027-05-10T09:00:00Z", llamados=[("2026-04-01", "2026-06-01")])
    assert found["anios_parciales"][-1]["frase"] == "2027 es parcial, en curso: sin la lista de llamados y resultados incompletos en todos los meses (hay algunos hasta el 8 de mayo)"


def test_the_estimate_of_each_month_decides_nothing(state):
    _, year = coverage_with(state, llamados=[("2026-04-01", "2026-04-26")])
    assert year["completitud_estimada"]["febrero"] == 20 and "No sirve para comparar" in year["completitud_estimada_nota"]
    assert [tuple(r) for r in state.execute("select resultados, completo, completitud_estimada, anio_referencia from cobertura_mensual where anio = 2026 and mes = 2")] == [(2, 0, 20, 2025)]
    for n in range(20):
        outcome(state, f"77{n}", "2026-02-21")
    assert coverage_with(state, llamados=[("2026-04-01", "2026-04-26")])[1]["completitud_estimada"]["febrero"] == 100 and coverage_with(state, llamados=[("2026-04-01", "2026-04-26")])[1]["resultados_hasta"] is None


def test_the_served_copy_has_it_and_an_older_one_still_answers(state, tmp_path, monkeypatch):
    recoleccion.write(state, {"llamados": [("2026-04-01", "2026-04-26", READ)], "resultados": [("2026-01-01", "2026-01-05", READ), ("2026-03-24", "2026-03-24", READ)]})
    state.commit()
    target = tmp_path / "public/rupe.db"
    assert publish.publish(tmp_path / "rupe.db", target)["cobertura_mensual"] >= 12
    monkeypatch.setenv("RUPE_DB_PATH", str(target))
    monkeypatch.setattr(core.settings, "DB_PATH", target)
    assert "completos (sin ampliaciones) hasta el 5 de enero" in sql("select count(*) from compras where anio = 2026")["cobertura"]
    assert sql("select count(*) from cobertura_mensual")["rows"][0][0] >= 12
    import sqlite3
    old = sqlite3.connect(target)
    for table in ("recoleccion_tramos", "cobertura_mensual"):
        old.execute(f"drop table {table}")
    old.commit()
    old.close()
    assert "llamados hasta el 26 de abril y resultados incompletos" in sql("select count(*) from compras where anio = 2026")["cobertura"]


def test_each_agency_has_its_last_outcome_and_whether_it_is_in_the_complete_part(state):
    outcome(state, "780", "2025-06-01", buyer="Intendencia de Ensayo")
    state.commit()
    recoleccion.write(state, {"llamados": [("2026-04-01", "2026-04-26", READ)]})
    each = call_tool("rupe_buyer_awards", {"buyer": "intendencia"})["coverage"]["ultimo_resultado_por_comprador"]
    assert {e["inciso"]: e["en_periodo_completo"] for e in each} == {"Intendencia de Prueba": False, "Intendencia de Ensayo": True}


def test_the_largest_of_every_year_are_in_lines_to_copy(state):
    from rupe.jobs import mayores
    outcome(state, "790", "2026-02-22", amount=9000.0, currency="USD")
    outcome(state, "791", "2026-02-23", amount=7000.0)
    outcome(state, "792", "2026-02-24", amount=7000.0)
    recoleccion.write(state, {"llamados": [("2026-04-01", "2026-04-26", READ)]})
    mayores.build(state)
    state.commit()
    result = sql("select anio, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where es_venta = 0 and moneda in ('UYU', 'USD') group by anio, moneda")
    title, *lines = result["mayores_compras_frase"].split("\n")
    assert title == "La mayor compra de cada año en cada moneda, sin impuestos:"
    assert {tuple(re.match(r"- (\d{4})(?: \(parcial\))?, (\w+) ", line).groups()) for line in lines} == {(str(a), m) for a, m, _ in result["rows"]}
    assert "- 2026 (parcial), USD 9.000: Intendencia de Prueba, COSA, publicación 790, 22/02/2026 (x)" in lines
    assert next(line for line in lines if line.startswith("- 2026 (parcial), UYU")).endswith("publicación 792, 24/02/2026 (x); igual monto: publicación 791")
    assert list(result).index("mayores_compras_frase") < list(result).index("mayores_compras_por_anio")


def test_the_parts_of_a_search_add_up_to_its_total(state):
    """Six agencies, 676 of 682, were given as if they were all."""
    for n in range(15):
        outcome(state, f"80{n}", "2025-03-01", buyer=f"Organismo {n:02d}")
    state.commit()
    result = call_tool("rupe_search_publications", {"limit": 2})
    rows = result["total_por_comprador"]
    assert sum(r["n"] for r in rows) == result["total"] and rows[-1]["es_resto"] and rows[-1]["inciso"] == f"otros {result['compradores_total'] - 12} compradores" and len(rows) == 13
    said = result["total_por_comprador_frase"]
    assert sum(int(n) for n in re.findall(r": (\d+)(?=[; ])", said)) == result["total"] and "otros 12 compradores: 12 (en total" in said
    assert core._by_buyer_sentence([{"inciso": "A", "n": 3}, {"inciso": None, "n": 1}], 4) == "Por comprador: A: 3; comprador no indicado: 1 (en total, 4 publicaciones)."


def test_the_buyers_and_suppliers_left_out_are_one_row(state):
    for n in range(25):
        outcome(state, f"81{n}", "2025-03-01", buyer=f"Organismo {n:02d}")
    state.execute("update adjudicaciones set proveedor_id = (select id from proveedores where nombre = 'FAKE IMPORTS INC') where publicacion_id = '701'")
    state.commit()
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016"})
    last = result["buyers"][-1]
    assert last["es_resto"] and last["moneda"] == "UYU" and last["cantidad"] == result["buyers_total"] - 20
    assert sum(b["publicaciones"] for b in result["buyers"]) == result["awards_total"]
    assert sum(b["total_sin_impuestos"] for b in result["buyers"]) == pytest.approx(sum(t["total_sin_impuestos"] for t in result["totals_all_years"]))
    assert "le vendió" in result["sentido"]
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "limit": 1})
    [rest] = buyer["top_suppliers_resto"]
    assert rest["proveedor"] == "otro proveedor" and rest["cantidad"] == 1
    people = sum(p["total_sin_impuestos"] for p in buyer["natural_persons"])
    assert sum(t["total_sin_impuestos"] for t in buyer["top_suppliers_by_currency"]) + rest["total_sin_impuestos"] + people == pytest.approx(sum(t["total_sin_impuestos"] for t in buyer["totals_all_years"]))


def test_income_of_the_state_says_so(state):
    outcome(state, "820", "2026-02-25", amount=-500.0)
    outcome(state, "821", "2026-02-25", amount=500.0)
    state.commit()
    sale = call_tool("rupe_get_publication", {"publicacion_id": "820"})
    assert sale["es_venta"] and "ingresos" in sale["es_venta_nota"] and "es_venta" not in call_tool("rupe_get_publication", {"publicacion_id": "821"})
    total = json.dumps(call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"}))
    assert "-500" not in total


def test_the_last_hours_of_the_year_are_still_of_it(state):
    _, year = coverage_with(state, read="2027-01-01T01:00:00Z", llamados=[("2026-01-01", "2026-12-30")])
    assert year["estado"] == "en curso" and core.local_day("2027-01-01T03:00:00Z") == "2027-01-01"


def test_an_agency_whose_outcomes_have_no_date(state):
    outcome(state, "783", "2025-06-01", buyer="Intendencia de Ensayo")
    state.execute("update compras set fecha = null where id = '783'")
    state.commit()
    each = call_tool("rupe_buyer_awards", {"buyer": "intendencia"})["coverage"]["ultimo_resultado_por_comprador"]
    assert {"inciso": "Intendencia de Ensayo", "ultimo_resultado": None, "en_periodo_completo": False} in each
