"""What the thirteenth graded run got wrong: ties after the limit, the Junta beside the Intendencia, places, and rankings over every line. Invented data."""
import json
import re
import sqlite3
from pathlib import Path

import pytest

from rupe.jobs import mayores
from rupe.jobs.publish import publish
from rupe.tools import call_tool, core

from test_tools import _many, sql

CASES = {c["id"][:2]: c for c in json.loads((Path(__file__).resolve().parents[2] / "docs/catalog/cases.json").read_text(encoding="utf-8"))["cases"]}
RANKING = "select publicacion_id, moneda, round(sum(monto_sin_impuestos)) as total from v_adjudicaciones where anio = 2025 and es_venta = 0 group by publicacion_id, moneda order by total desc"


def _price(database, price, *ids):
    database.executemany("update adjudicaciones set precio_unitario = ? where publicacion_id = ?", [(price, pid) for pid in ids])
    database.commit()


def _supplier(database, name):
    return database.execute("select id from proveedores where nombre = ?", (name,)).fetchone()[0]


def _unit(database, unit, *ids, inciso="INTENDENCIA DE MONTEVIDEO"):
    database.executemany("update compras set inciso = ?, inciso_norm = ?, unidad_ejecutora = ?, unidad_norm = ? where id = ?", [(inciso, inciso, unit, unit, pid) for pid in ids])
    database.commit()


# ---------------------------------------------------------------- 1. the largest of each year

def test_the_largest_of_each_year_are_in_a_table(database):
    _many(database, 14)
    _price(database, 5e9, "800003")                                            # implausible: no place
    _price(database, 900000, "800004")
    _price(database, 899990, *(f"8000{n:02}" for n in (10, 11, 12, 13)))       # the tenth is equal to some after it
    database.execute("update compras set tipo_procedimiento = 'Venta/Arrendamiento por Remate' where id = '800005'")
    database.commit()
    mayores.build(database)
    database.commit()
    rows = sql("select puesto, publicacion_id, total_sin_impuestos, empates, empate_con, inciso, source_url from mayores_compras where anio = 2025 and moneda = 'UYU' order by puesto")["rows"]
    assert [r[0] for r in rows] == list(range(1, 11)) and [r[1] for r in rows[:3]] == ["800004", "800000", "800002"]
    assert rows[0][3:5] == [1, "800000"] and rows[2][3:5] == [0, None] and rows[0][5] == "Intendencia de Prueba" and rows[0][6]
    assert not {"800003", "800005"} & {r[1] for r in rows}
    last = rows[-1]
    assert last[3] == 3 and {last[1], *last[4].split(",")} == {"800010", "800011", "800012", "800013"}
    before = database.execute("select * from mayores_compras").fetchall()
    mayores.build(database)
    assert [tuple(r) for r in before] == [tuple(r) for r in database.execute("select * from mayores_compras")]


def test_the_table_has_no_supplier_and_the_copy_builds_its_own(database, tmp_path):
    columns = {r[1] for r in database.execute("pragma table_info(mayores_compras)")}
    assert not columns & {"proveedor", "rut", "proveedor_id", "proveedor_rut", "proveedor_nombre"} and "mayores_compras" in core.PUBLIC_TABLES
    database.execute("update compras set objeto = 'Compra a C.I. 1.234.567-8' where id = '900001'")
    database.execute("delete from mayores_compras")
    database.commit()
    from rupe import settings

    result = publish(Path(settings.DB_PATH), tmp_path / "public" / "rupe.db")
    copy = sqlite3.connect(tmp_path / "public" / "rupe.db")
    rows = copy.execute("select publicacion_id, que from mayores_compras").fetchall()
    assert result["mayores_compras"] == len(rows) > 0 and "1.234.567" not in json.dumps(rows) and any("900001" == r[0] for r in rows)


def test_a_total_of_the_state_by_year_brings_its_largest_purchases(database):
    _many(database, 6)
    mayores.build(database)
    database.commit()
    query = "select anio, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where es_venta = 0 {} group by anio, moneda"
    found = sql(query.format(""))["mayores_compras_por_anio"]
    assert [p["publicacion_id"] for p in found if p["anio"] == 2025 and p["moneda"] == "UYU"] == ["800000", "800002", "800003"] and all("cita" in p for p in found)
    assert "mayores_compras_por_anio" not in sql(query.format("and inciso_norm = 'INTENDENCIA DE PRUEBA'"))
    assert "mayores_compras_por_anio" not in sql(query.format("").replace("es_venta = 0", "es_venta = 1"))
    database.execute("drop table mayores_compras")                             # a copy of before
    database.commit()
    assert "error" not in sql(query.format(""))


def test_the_hint_for_a_ranking_without_space_names_the_table(tmp_path):
    for query in ("select publicacion_id, sum(x) from v_adjudicaciones group by 1 order by 2 desc", "select row_number() over (order by x) from v_adjudicaciones"):
        for message, kind in (("database or disk is full", "too_large"), ("interrupted", "timeout")):
            error = core._sql_error(sqlite3.OperationalError(message), 10, query, None)
            assert error.type == kind and "from mayores_compras where puesto <= 3" in error.hint


# ---------------------------------------------------------------- 2. ties

@pytest.mark.parametrize("query", [
    RANKING + " limit 1", RANKING + " limit 2;", f"with t as ({RANKING.split(' order by')[0]}) select * from t order by total desc limit 2",
    "with t as (select publicacion_id, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where anio = 2025 group by publicacion_id, moneda), "
    "n as (select *, row_number() over (partition by moneda order by total desc) as puesto from t) select * from n where puesto <= 2 order by moneda desc, total desc",
    RANKING + " limit 2 -- the first"])
def test_ties_are_looked_for_beyond_the_limit(database, query):
    _many(database, 9)
    _price(database, 900000, "800004", "800007")
    result = sql(query)
    tie = next(t for t in result["empates"] if t["total"] == 900000)
    assert sorted(tie["publicaciones"]) == ["800000", "800004", "800007"] and "aviso_empates" not in result
    shown = {row[result["columns"].index("publicacion_id")] for row in result["rows"]}
    assert set(tie["publicaciones"]) - shown <= set(result["enlaces"])


def test_ties_beyond_max_rows_and_with_parameters(database):
    _many(database, 9)
    _price(database, 900000, "800004", "800007")
    query = RANKING.replace("anio = 2025", "anio = {}")
    for result in (sql(RANKING, max_rows=1), sql(query.format("?") + " limit 1", params=[2025]), sql(query.format(":a") + " limit 1", params={"a": 2025})):
        assert sorted(result["empates"][0]["publicaciones"]) == ["800000", "800004", "800007"]


@pytest.mark.parametrize("query", [
    RANKING + " limit ?", f"select * from ({RANKING} limit 2) order by total desc",
    "with n as (select publicacion_id, moneda, sum(monto_sin_impuestos) as total, rank() over (partition by moneda order by sum(monto_sin_impuestos) desc) as r from v_adjudicaciones where anio = 2025 group by publicacion_id, moneda) "
    "select * from n where r < 2 and moneda = 'UYU' order by total desc limit 2"])
def test_a_shape_that_cannot_be_asked_again_says_that_there_may_be_more(database, query):
    _many(database, 9)
    _price(database, 900000, "800004", "800007")
    result = sql(query, **({"params": [2]} if "?" in query else {}))
    assert "empates" not in result and result["aviso_empates"].startswith("Puede haber otras compras con el mismo monto") and "se ven al menos" in result["aviso_empates"]


def test_no_time_left_for_the_ties(database, monkeypatch):
    _many(database, 4)
    _price(database, 900000, "800002")

    def late(*args, **kw):
        raise sqlite3.OperationalError("interrupted")

    monkeypatch.setattr(core, "_over_every_row", late)
    result = sql(RANKING + " limit 2")
    assert "empates" not in result and "800000, 800002" in result["aviso_empates"]


def test_many_equal_purchases_say_how_many(database):
    _many(database, 40)
    _price(database, 900000, *(f"8000{n:02}" for n in range(40) if n != 1))
    tie = sql(RANKING + " limit 3")["empates"][0]
    assert len(tie["publicaciones"]) == core.TIES and tie["publicaciones_total"] == 39
    first = next(p for p in call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "date_from": "2025-01-01"})["largest"] if p["moneda"] == "UYU")
    assert len(first["empate_con"]) == core.TIES and first["empates_total"] == 38


def test_the_ties_of_the_table_go_past_its_tenth_place(database):
    _many(database, 14)
    _price(database, 1e6, *(f"8000{n:02}" for n in range(14) if n != 1))
    mayores.build(database)
    database.commit()
    result = sql("select publicacion_id, moneda, total_sin_impuestos from mayores_compras where anio = 2025 and moneda = 'UYU' order by total_sin_impuestos desc limit 2")
    assert len(result["empates"][0]["publicaciones"]) == 13


# ---------------------------------------------------------------- 3. buyers

def test_the_intendencia_is_alone_in_every_figure(database):
    _many(database, 6)
    _unit(database, "INTENDENCIA DE MONTEVIDEO", "800000", "800001", "800002", "900001", "i900003", "900002")
    _unit(database, "JUNTA DEPARTAMENTAL DE MONTEVIDEO", "800003", "800004", "800005")
    for name in ("IMM", "Intendencia de Montevideo", "im montevideo"):
        buyer = call_tool("rupe_buyer_awards", {"buyer": name, "date_from": "2025-01-01", "date_to": "2025-12-31"})
        assert buyer["publicaciones_distintas"]["total"] == 3 == sum(t["publicaciones"] for t in buyer["totals"]) and [m["publicaciones"] for m in buyer["buyer_matches"]] == [6]
        assert buyer["buyer_read_as"] == "INTENDENCIA DE MONTEVIDEO" and "No incluyen a JUNTA DEPARTAMENTAL DE MONTEVIDEO" in buyer["buyer_scope"]
        assert [(o["unidad_ejecutora"], o["moneda"], o["publicaciones"]) for o in buyer["buyer_otras_unidades"]] == [("JUNTA DEPARTAMENTAL DE MONTEVIDEO", "UYU", 3)]
        supplier = call_tool("rupe_supplier_awards", {"rut": "219999990016", "buyer": name, "date_from": "2025-01-01"})
        assert supplier["publicaciones_distintas"]["por_anio"][-1]["publicaciones"] == 3 and supplier["buyer_otras_unidades"][0]["publicaciones"] == 3
        search = call_tool("rupe_search_publications", {"buyer": name})
        assert search["total"] == 6 and search["buyer_otras_unidades"][0]["publicaciones"] == 3
    junta = call_tool("rupe_buyer_awards", {"buyer": "Junta Departamental de Montevideo"})
    assert junta["publicaciones_distintas"]["total"] == 3 and "buyer_otras_unidades" not in junta
    assert "Junta Departamental too" in sql("select count(*) from compras where inciso_norm = 'INTENDENCIA DE MONTEVIDEO'")["note"]
    assert "Junta Departamental too" not in sql("select count(*) from compras where inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and unidad_norm = 'INTENDENCIA DE MONTEVIDEO'")["note"]


def test_a_unit_whose_name_begins_that_of_another(database):
    _many(database, 5)
    _unit(database, "FACULTAD INVENTADA", "800000", "800002", inciso="UNIVERSIDAD DE PRUEBA")
    _unit(database, "FACULTAD INVENTADA DE LETRAS", "800003", "800004", inciso="UNIVERSIDAD DE PRUEBA")
    _unit(database, "UNIVERSIDAD DE PRUEBA", "800001", inciso="UNIVERSIDAD DE PRUEBA")
    exact = call_tool("rupe_buyer_awards", {"buyer": "facultad inventada"})
    assert exact["publicaciones_distintas"]["total"] == 2 and exact["buyer_read_as"] == "FACULTAD INVENTADA" and exact["buyer_otras_unidades"][0]["publicaciones"] == 2
    words = call_tool("rupe_buyer_awards", {"buyer": "inventada"})
    assert words["publicaciones_distintas"]["total"] == 4 and "buyer_read_as" not in words and "juntas" in words["buyer_scope"]
    whole = call_tool("rupe_buyer_awards", {"buyer": "universidad de prueba"})       # the units of any other agency are part of it
    assert whole["publicaciones_distintas"]["total"] == 5 and "buyer_otras_unidades" not in whole
    assert "buyer_scope" not in call_tool("rupe_search_publications", {}) and "buyer_scope" not in call_tool("rupe_supplier_awards", {"rut": "219999990016"})


# ---------------------------------------------------------------- 4. the largest of a search

def test_a_search_gives_the_largest_over_every_match(database):
    _many(database, 30)
    _price(database, 900000, "800002")
    search = call_tool("rupe_search_publications", {"buyer": "intendencia de prueba", "date_from": "2025-01-01", "limit": 3})
    pesos = [p for p in search["largest"] if p["moneda"] == "UYU"]
    assert [p["publicacion_id"] for p in pesos][2:] == ["800003", "800004", "800005"] and [p["puesto"] for p in pesos] == [1, 2, 3, 4, 5]
    assert {p["publicacion_id"]: p.get("empate_con") for p in pesos[:2]} == {"800000": ["800002"], "800002": ["800000"]} and all("cita" in p for p in pesos)
    assert "800000" not in {p["publicacion_id"] for p in search["publications"]} and "over every match" in search["note"]
    assert [p["publicacion_id"] for p in call_tool("rupe_search_publications", {"query": "tornillo"})["largest"]] and call_tool("rupe_search_publications", {"clase": "llamado"})["largest"] == []


def test_too_many_matches_to_rank_are_not_none(database, monkeypatch):
    monkeypatch.setattr(core, "SEARCH_LARGEST", 0)
    search = call_tool("rupe_search_publications", {"query": "tornillo"})
    assert search["largest"] == [] and "not because there is none" in search["note"] and search["publications"]


# ---------------------------------------------------------------- 5. places

def _with_people(database):
    _many(database, 6)
    person = database.execute("select id from proveedores where posible_persona_fisica = 1").fetchone()[0]
    database.execute("update adjudicaciones set proveedor_id = ? where publicacion_id in ('800000', '800002')", (person,))
    database.execute("update adjudicaciones set proveedor_id = ? where publicacion_id = '800003'", (_supplier(database, "FAKE IMPORTS INC"),))
    database.commit()


def test_natural_persons_take_no_place(database):
    _with_people(database)
    result = sql("select case when posible_persona_fisica = 1 then '(personas físicas)' else proveedor end as quien, sum(monto_sin_impuestos) as total from v_adjudicaciones "
                 "where anio = 2025 and moneda = 'UYU' group by case when posible_persona_fisica = 1 then 0 else proveedor_id end order by total desc")
    assert norm_people(result["personas_fisicas"][0]["quien"]) and [p["puesto"] for p in result["puestos"]] == list(range(1, len(result["rows"]))) and not any(norm_people(p["quien"]) for p in result["puestos"])
    assert "have no place" in result["note"]
    assert "puestos" not in sql("select '(personas físicas)' as quien, 1 as total")          # nobody to number


def norm_people(name):
    return name == "(personas físicas)"


def test_example_1_numbers_only_companies(database):
    _with_people(database)
    _unit(database, "INTENDENCIA DE MONTEVIDEO", *(f"80000{n}" for n in range(6)))
    text = (Path(__file__).resolve().parents[2] / "docs/bot-instructions.md").read_text(encoding="utf-8")
    example = re.findall(r"```sql\n(.*?)```", text, re.S)[0]
    for query in (example, CASES["01"]["recipe"]["sql"]):
        result = sql(query)
        assert result["rows"][0][:2] == [None, "(personas físicas)"] and [r[0] for r in result["rows"][1:]] == list(range(1, len(result["rows"]))) and len(result["rows"]) > 1


@pytest.mark.parametrize("answer, wrong", [("1. CIEMSA: 2.223\n2. Stiler: 1.242\n3. Personas físicas (864 proveedores, sin posición)", True), ("| 1 | (personas físicas) | 642 |", True),
                                           ("1. CIEMSA\n2. Stiler\n3. RIAL\n\nAparte, 864 personas físicas por $ 1.221 millones", False)])
def test_a_number_for_natural_persons_fails(answer, wrong):
    for number in ("01", "06"):
        assert any(re.search(p, answer, re.I) for p in CASES[number]["must_not_contain"]) == wrong


# ---------------------------------------------------------------- 6. totals of each purchase

def test_rows_by_supplier_bring_the_total_of_each_purchase(database):
    """An auction with several winners was the largest, and no row said so."""
    _many(database, 5)
    database.execute("update compras set tipo_procedimiento = 'Venta/Arrendamiento por Remate' where anio = 2025")
    _price(database, -500, *(f"80000{n}" for n in range(5)))
    _price(database, -900, "800003")
    other = _supplier(database, "FAKE IMPORTS INC")
    database.executemany("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, proveedor_id) values ('800002', ?, 1, ?, 'UYU', ?)", [(2, -450, other), (3, -7, other)])
    database.commit()
    query = ("select publicacion_id, proveedor, moneda, round(sum(monto_sin_impuestos)) as total from v_adjudicaciones where anio = 2025 and es_venta = 1 and monto_dudoso = 0 "
             "group by publicacion_id, moneda, proveedor_id order by total")
    for tail in ("", " limit 5"):
        result = sql(query + tail)
        first, second = result["totales_por_publicacion"][:2] if result["totales_por_publicacion"][0]["moneda"] == "UYU" else result["totales_por_publicacion"][1:3]
        assert (first["puesto"], first["publicacion_id"], first["total_sin_impuestos"], first["proveedores"], first["ingreso_del_estado"]) == (1, "800002", -957, 2, True) and "cita" in first
        assert (second["puesto"], second["publicacion_id"]) == (2, "800003") and result["totales_por_publicacion_total"] == 5 and "empates" not in result
    # a part of the lines is not the total of the purchase
    assert "totales_por_publicacion" not in sql(query.replace("es_venta = 1", "es_venta = 1 and abs(monto_sin_impuestos) <> 7"))
    assert "totales_por_publicacion" not in sql(RANKING)


# ---------------------------------------------------------------- 7. hints and patterns

def test_the_hint_for_a_description_in_compras(database):
    for query in ("select descripcion from compras", "select i.descripcion from compras c", "select c.id, (select group_concat(i.descripcion) from compras_fts f where f.rowid = c.pid) from compras c"):
        hint = sql(query)["error"]["hint"]
        assert "articulos" in hint and "v_adjudicaciones" in hint


@pytest.mark.parametrize("answer, wrong", [("líneas dudosas (entre 1 y 5 por año)", False), ("entre una y cinco por año", False), ("entre 1 y 3 por año", True), ("dos o tres por año", True)])
def test_the_range_of_flagged_lines_that_is_true_is_accepted(answer, wrong):
    assert any(re.search(p, answer, re.I) for p in CASES["03"]["must_not_contain"]) == wrong


@pytest.mark.parametrize("answer", ["Estas listas no son completas.", "Las listas de compras no están completas", "Los listados son parciales", "Ambas listas están cortadas"])
def test_the_plural_says_that_a_list_is_cut(answer):
    for number in ("26", "27"):
        assert re.search(CASES[number]["must_contain"][0], answer, re.I)


# ---------------------------------------------------------------- found by the review

def test_ties_through_renamed_places_and_numbers_by_purchase(database):
    _many(database, 9)
    _price(database, 900000, "800004", "800007")
    ranked = "select publicacion_id, moneda, sum(monto_sin_impuestos) as total, row_number() over (partition by moneda order by sum(monto_sin_impuestos) desc) as r from v_adjudicaciones where anio = 2025 group by 1, 2"
    for query in (f"with ranked as ({ranked}), top as (select publicacion_id, moneda, total, r as pos from ranked) select publicacion_id, moneda, total from top where moneda = 'UYU' and pos <= 2 order by total desc",
                  "with t as (select publicacion_id, moneda, monto_sin_impuestos as total, row_number() over (partition by publicacion_id order by monto_sin_impuestos desc) as rn from v_adjudicaciones where anio = 2025) "
                  "select publicacion_id, moneda, total from t where rn < 2 order by total desc limit 2"):
        assert "aviso_empates" in sql(query) and "empates" not in sql(query)


@pytest.mark.parametrize("query", [
    "with t as (select 2 as o, '800000' as publicacion_id, 'UYU' as moneda, 100 as total union all select 1, '800001', 'UYU', '100') select publicacion_id, moneda, total from t order by o desc limit 1",
    "with t as (select '800000' as publicacion_id, 'UYU' as moneda, 9e999 as total union all select '800001', 'UYU', 9e999) select * from t order by total desc limit 2",
    "select null as publicacion_id, null as moneda, null as total order by total desc limit 1"])
def test_odd_values_do_not_break_a_result(database, query):
    assert "error" not in sql(query)


def test_every_currency_keeps_its_ties(database):
    with_ = "with t(publicacion_id, moneda, total) as (values " + ", ".join(f"('{c}{n:02}', '{c}', {base - n})" for c, base in (("AAA", 90000), ("BBB", 8000), ("CCC", 700)) for n in range(10)) + ", ('DDD01', 'DDD', 5), ('DDD02', 'DDD', 5)) "
    result = sql(with_ + "select * from t order by total desc limit 31")
    assert result["empates"] == [{"moneda": "DDD", "total": 5, "publicaciones": ["DDD01", "DDD02"]}]


def test_ties_in_the_table_of_the_largest(database):
    _many(database, 30)
    _price(database, 1e6, *(f"8000{n:02}" for n in range(30) if n != 1))
    database.execute("update compras set anio = 2024 where id = '800002'")
    database.commit()
    mayores.build(database)
    database.commit()
    query = "select publicacion_id, moneda, total_sin_impuestos from mayores_compras where moneda = 'UYU' {} order by total_sin_impuestos desc limit 1"
    [tie] = sql(query.format(""))["empates"]
    assert tie["publicaciones_total"] >= 28 and len(tie["publicaciones"]) == core.TIES
    [tie] = sql(query.format("and inciso_norm = 'INTENDENCIA DE PRUEBA'"))["empates"]          # only what the query may see
    assert len(tie["publicaciones"]) == 11


@pytest.mark.parametrize("condition, there", [
    ("es_venta = 0 and monto_dudoso = 0 and anio between 2024 and 2026", True), ("es_venta = 0 and fecha >= '2025-06-01'", False), ("es_venta = 0 and monto_dudoso = 1", False), ("not (es_venta = 0)", False),
    ("anio = 2025", False)])
def test_the_largest_of_the_years_only_beside_whole_years(database, condition, there):
    _many(database, 3)
    database.execute("update compras set anio = 2026, fecha = '2026-01-02' where id = '900001'")
    database.commit()
    mayores.build(database)
    database.commit()
    assert ("mayores_compras_por_anio" in sql(f"select anio, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where {condition} group by anio, moneda")) == there


def test_a_page_of_a_ranking_is_not_numbered_from_one(database):
    query = "with t(quien, total) as (values ('A', 100), ('B', 90), ('C', 80), ('(personas físicas)', 70), ('D', 60)) select * from t order by total desc limit 5"
    assert [p["puesto"] for p in sql(query)["puestos"]] == [1, 2, 3, 4]
    assert "puestos" not in sql(query + " offset 2") and "puestos" not in sql(query.replace("limit 5", "limit 2, 5"))


def test_the_totals_of_each_purchase_keep_every_currency_and_their_ties(database):
    _many(database, 16)
    other = _supplier(database, "FAKE IMPORTS INC")
    _price(database, 500, *(f"8000{n:02}" for n in range(16)))
    database.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, proveedor_id) values ('800001', 2, 1, 7, 'USD', ?)", (other,))
    database.commit()
    query = "select publicacion_id, proveedor, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones where anio = 2025 group by publicacion_id, moneda, proveedor_id order by total desc limit 3"
    result = sql(query)["totales_por_publicacion"]
    assert [p["publicacion_id"] for p in result if p["moneda"] == "USD"] == ["800001"]
    first = next(p for p in result if p["moneda"] == "UYU")
    assert len(first["empate_con"]) == 14 == len(first["enlaces_empate"]) and "empates" not in sql(query)
    one = ("select publicacion_id, proveedor, sum(case when moneda = 'EUR' then 0 else monto_sin_impuestos end) as total from v_adjudicaciones where moneda = 'USD' and anio = 2025 group by publicacion_id, proveedor_id order by total desc")
    assert [(p["moneda"], p["total_sin_impuestos"]) for p in sql(one)["totales_por_publicacion"]] == [("USD", 507)]


def test_no_time_for_the_units_left_out_keeps_the_search(database, monkeypatch):
    _many(database, 3)
    _unit(database, "INTENDENCIA DE MONTEVIDEO", "800000", "800001")
    _unit(database, "JUNTA DEPARTAMENTAL DE MONTEVIDEO", "800002")
    rows = core._rows

    def slow(conn, query, params=()):
        if "count(*) as publicaciones from compras p" in query:
            raise core.ToolError("timeout", "x")
        return rows(conn, query, params)

    monkeypatch.setattr(core, "_rows", slow)
    search = call_tool("rupe_search_publications", {"buyer": "IMM"})
    assert search["total"] == 2 and search["buyer_otras_unidades"] is None
