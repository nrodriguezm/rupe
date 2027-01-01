"""Buyers by acronym, initials of suppliers, names of the amounts and hints. The buyers are public bodies; the purchases are invented."""
import sqlite3

import pytest

from rupe.jobs import suppliers
from rupe.tools import buyers, call_tool, core
from rupe.transforms.documentos import posible_persona_fisica
from rupe.transforms.normalize import unir_iniciales

ROWS = [*((name, name) for name in sorted({v for k, v in buyers.ALIASES.values() if k == "inciso_norm"})),
        ("PRESIDENCIA DE LA REPUBLICA", "OFICINA DE PLANEAMIENTO Y PRESUPUESTO"), ("MINISTERIO DE ECONOMIA Y FINANZAS", "DIRECCION GENERAL IMPOSITIVA"),
        ("PRESIDENCIA DE LA REPUBLICA", "AGEN.P/DES.DEL GOB.DE GEST.ELECTR.Y SOC.INFORM.Y DEL CONOC."), ("UCC - ASSE", "UCC - ASSE"),
        ("UCC - ASSE", "UNIDAD 1 - SUR"), ("INTENDENCIA DE SAN JOSE", "INTENDENCIA DE SAN JOSE"), ("INTENDENCIA DE CANELONES", "INTENDENCIA DE CANELONES"),
        ("MINISTERIO DEL INTERIOR", "JEFATURA DE POLICIA DE SAN JOSE"), ("ADMINISTRACION DE SERVICIOS DE SALUD DEL ESTADO", "HOSPITAL MACIEL")]


@pytest.fixture
def state(database):
    for n, (inciso, unidad) in enumerate(ROWS):
        database.execute("insert into compras (id, clase, fuente, inciso, unidad_ejecutora, inciso_norm, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                         "values (?, 'resultado', 'archivo', ?, ?, ?, ?, ?, 2026, 'adjudicada', 0, 0, 'https://example.org')",
                         (f"b{n}", inciso, unidad, inciso, unidad, f"2026-01-{n % 28 + 1:02}"))
    database.commit()
    return database


def found(buyer):
    result = call_tool("rupe_search_publications", {"buyer": buyer, "limit": 100})
    assert "error" not in result, result
    return {(p["inciso"], p["unidad_ejecutora"]) for p in result["publications"]}, result


@pytest.mark.parametrize("acronym", sorted(buyers.ALIASES))
def test_every_acronym_means_one_buyer(state, acronym):
    column, name = buyers.ALIASES[acronym]
    for text in (acronym, acronym.lower(), ".".join(acronym) + "."):
        rows, result = found(text)
        assert rows == {r for r in ROWS if r[column == "unidad_norm"] == name} and result["buyer_read_as"] == name


def test_the_acronyms_that_were_asked_for():
    asked = "UTE OSE ANCAP ANTEL ASSE BPS BROU BSE IMM IM MTOP MSP MEF MEC MI MIDES UDELAR ANEP INAU"
    assert set(asked.split()) <= set(buyers.ALIASES)


@pytest.mark.parametrize("text, name", [("IM Canelones", "CANELONES"), ("imm de montevideo", "MONTEVIDEO"), ("Intendencia San José", "SAN JOSE"),
                                        ("la Intendencia Municipal de Canelones", "CANELONES")])
def test_intendencias(state, text, name):
    assert {r[0] for r in found(text)[0]} == {f"INTENDENCIA DE {name}"}


@pytest.mark.parametrize("text", ["UNIDAD 1 - SUR", "unidad 1/sur", "UCC A.S.S.E. unidad", "ucc-asse unidad"])
def test_punctuation_in_a_buyer(state, text):
    assert found(text)[0] == {("UCC - ASSE", "UNIDAD 1 - SUR")}


def test_a_word_of_many_units_is_one_parameter(state):
    """The names go as one JSON value: hundreds of them pass the limit of variables of a query."""
    state.executemany("insert into compras (id, clase, fuente, inciso, unidad_ejecutora, inciso_norm, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                      "values (?, 'llamado', 'archivo', 'X', 'X', 'ENTE INVENTADO', ?, '2026-01-01', 2026, 'llamado', 0, 0, 'https://example.org')",
                      [(f"m{n}", f"OFICINA INVENTADA {n}") for n in range(700)])
    state.commit()
    assert call_tool("rupe_search_publications", {"buyer": "oficina inventada"})["total"] == 700


def test_a_buyer_with_calls_only(state):
    state.execute("update compras set clase = 'llamado', estado = 'llamado' where inciso_norm = 'INTENDENCIA DE CANELONES'")
    state.commit()
    coverage = found("IM Canelones")[1]["coverage"]
    assert coverage["ultimo_resultado_del_comprador"] is None and "None" not in coverage["aviso"] and "this buyer has none" in coverage["aviso"]


def test_a_short_word_is_a_whole_word(state):
    assert not any("JOSE" in " ".join(r) for r in found("OSE")[0])
    assert {r[1] for r in found("san jose")[0]} == {"INTENDENCIA DE SAN JOSE", "JEFATURA DE POLICIA DE SAN JOSE"}
    assert found("hospital maciel")[0] == found("hospital maciel, ASSE")[0] == {ROWS[-1]}
    assert call_tool("rupe_search_publications", {"buyer": "ose san jose"})["error"]["type"] == "not_found"


@pytest.mark.parametrize("tool, arguments", [("rupe_search_publications", {}), ("rupe_buyer_awards", {}), ("rupe_supplier_awards", {"rut": "219999990016"})])
def test_an_unknown_buyer_is_an_error_everywhere(state, tool, arguments):
    error = call_tool(tool, arguments | {"buyer": "intendencia de canelone5"})["error"]
    assert error["type"] == "not_found" and "INTENDENCIA DE CANELONES" in error["hint"] and "INTENDENCIA DE CANELONES" in error["buyer_suggestions"]
    assert any(s.startswith("UTE ") for s in call_tool(tool, arguments | {"buyer": "UTT"})["error"]["buyer_suggestions"])
    assert call_tool(tool, arguments | {"buyer": "..."})["error"]["type"] in ("invalid_arguments", "not_found")
    assert call_tool(tool, arguments | {"buyer": "a " * 40})["error"]["type"] == "invalid_arguments"


def test_the_notice_has_the_last_outcome_of_the_buyer(state):
    for tool, arguments in (("rupe_search_publications", {}), ("rupe_buyer_awards", {}), ("rupe_supplier_awards", {"rut": "219999990016"})):
        coverage = call_tool(tool, arguments | {"buyer": "UTE"})["coverage"]
        day = state.execute("select fecha from compras where inciso_norm like '%USINAS%'").fetchone()[0]
        assert coverage["ultimo_resultado_del_comprador"] == day and f"of this buyer is of {day}" in coverage["aviso"]
    assert "ultimo_resultado" in call_tool("rupe_search_publications", {})["coverage"]


def test_a_supplier_by_its_initials(database):
    database.execute("update adjudicaciones set proveedor_nombre = 'F I C T I S A CONSTRUCCIONES INVENTADAS' where proveedor_rut = '219999990016'")
    database.execute("delete from rupe_registro")
    database.execute("delete from participantes")
    suppliers.build(database)
    for text in ("fictisa", "F.I.C.T.I.S.A.", "f i c t i s a", "Fictisa construcciones"):
        assert [s["rut"] for s in call_tool("rupe_find_supplier", {"text": text})["suppliers"]] == ["219999990016"], text
    nothing = call_tool("rupe_find_supplier", {"text": "marca de fantasia"})
    assert nothing["count"] == 0 and "rupe_registro" in nothing["hint"]
    assert unir_iniciales("C.I.E.M.S.A. y Cía") == "CIEMSA Y CIA" and unir_iniciales("Y.P.F. S.A.") == "YPFSA"


def test_amounts_say_their_basis(database):
    database.execute("insert into relaciones (publicacion_id, tipo, relacionada_id, monto, moneda) values ('900001', 'ampliacion', 'x', 122, 'UYU')")
    database.commit()
    pub = call_tool("rupe_get_publication", {"publicacion_id": "900001"})
    assert pub["monto_total_con_impuestos"] == pub["monto_total"] == 1830.0 and "With taxes" in pub["note"]
    assert [(r["monto"], r["monto_con_impuestos"]) for r in pub["related"] if r["relacionada_id"] == "x"] == [(122.0, 122.0)]
    assert sum(t["total_sin_impuestos"] for t in pub["totals"]) == sum(a["monto_sin_impuestos"] for a in pub["awards"])
    assert "minimum" not in pub["note"] and "implausible" not in pub["note"]
    database.execute("update compras set lineas_faltantes = 1 where id = '900001'")
    database.execute("update adjudicaciones set precio_unitario = 9e9 where publicacion_id = '900001' and orden = 1")
    database.commit()
    note = call_tool("rupe_get_publication", {"publicacion_id": "900001", "max_items": 1})["note"]
    assert "totals is a minimum" in note and "implausible" in note
    database.execute("update compras set estado = 'sin_efecto' where id = '900001'")
    database.commit()
    assert "not an award" in call_tool("rupe_get_publication", {"publicacion_id": "900001"})["note"]
    columns = [r[1] for r in database.execute("pragma table_info(compras)")]
    assert columns[-1] == "monto_total_con_impuestos"
    assert database.execute("select count(*) from compras where monto_total is not monto_total_con_impuestos").fetchone()[0] == 0
    found_ = call_tool("rupe_search_publications", {})
    assert "WITH taxes" in found_["note"] and all(p["monto_total"] == p["monto_total_con_impuestos"] for p in found_["publications"])


@pytest.mark.parametrize("sql, hint", [
    ("select id from compras where objeto ILIKE '%x%'", "ILIKE"), ("(select 1) union (select 2)", "subquery"), ("select 1 union all (select 2 limit 1)", "subquery")])
def test_hints_for_other_dialects(database, sql, hint):
    assert hint in call_tool("rupe_sql_query", {"sql": sql})["error"]["hint"]


@pytest.mark.parametrize("tipo, nombre, persona", [
    ("GENERICO", "CONSORCIO IMAGINARIO AD1", 0), ("GENERICO", "FICTICIA S.A.", 0), ("GENERICO", "PEREZ INEXISTENTE JUANA", 1), ("OTRO", "PEREZ INEXISTENTE JUANA", 1),
    ("CI", "CONSORCIO IMAGINARIO", 1), ("RUT", "JEFATURA DE POLICIA DE PRUEBA", 0), ("RUT", "INVENTADA S A I C", 0), ("RUT", "PEREZ INEXISTENTE JUANA", 1)])
def test_consortia_are_not_persons(tipo, nombre, persona):
    assert posible_persona_fisica(tipo, nombre) == persona


@pytest.mark.parametrize("message, kind", [("database or disk is full", "too_large"), ("interrupted", "timeout")])
def test_a_query_that_builds_the_whole_view_gets_the_way_out(message, kind):
    for sql, joined in (("select 1 from v_adjudicaciones", True), ("SELECT 1 FROM V_LINEAS", True), ("select 1 from compras", False), ("", False)):
        error = core._sql_error(sqlite3.OperationalError(message), 10, sql, None)
        assert error.type == kind and "filter" in error.hint and ("publicacion_id in (select id from h)" in error.hint) == joined


def test_the_lines_of_some_purchases_are_found_by_index(database):
    """The form of docs/bot-instructions.md: calls without award stay, and no table of lines is read whole."""
    sql = ("with c as materialized (select id from compras where anio = 2026) select c.id, sum(x.monto_sin_impuestos) from c "
           "left join (select * from v_adjudicaciones where publicacion_id in (select id from c)) x on x.publicacion_id = c.id group by c.id")
    result = dict(database.execute(sql).fetchall())
    assert set(result) == {r[0] for r in database.execute("select id from compras where anio = 2026")}
    assert None in result.values() and any(result.values())
    plan = [r[3] for r in database.execute("explain query plan " + sql)]
    assert any("adjudicaciones_pub" in step for step in plan) and "SCAN a" not in plan
