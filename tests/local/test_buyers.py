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
    assert coverage["ultimo_resultado_del_comprador"] is None and "None" not in coverage["aviso"] and "This buyer has no outcome here" in coverage["aviso"]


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


@pytest.mark.parametrize("text", ["xqzw", "qwrtzx plmkjh", "xyzzyx", "comprador inexistente wxyz"])
def test_nonsense_gets_no_suggestions(state, text):
    error = call_tool("rupe_buyer_awards", {"buyer": text})["error"]
    assert error["type"] == "not_found" and error["buyer_suggestions"] == []
    assert "did you mean" not in error["hint"] and "select distinct inciso_norm, unidad_norm from compras" in error["hint"]


def test_most_letters_alike_without_a_shared_word(state):
    """No word of the text is a word of a name, nor nearly one: the whole does it."""
    assert "UCC - ASSE" in call_tool("rupe_buyer_awards", {"buyer": "ucc asses"})["error"]["buyer_suggestions"]


def test_a_misspelled_word_is_still_suggested(state):
    assert "MINISTERIO DE TURISMO" in call_tool("rupe_buyer_awards", {"buyer": "ministerio de turrismo"})["error"]["buyer_suggestions"]
    assert "BANCO DE PREVISION SOCIAL" in call_tool("rupe_buyer_awards", {"buyer": "banco de previson socal"})["error"]["buyer_suggestions"]


def test_the_notice_has_the_last_outcome_of_the_buyer(state):
    for tool, arguments in (("rupe_search_publications", {}), ("rupe_buyer_awards", {}), ("rupe_supplier_awards", {"rut": "219999990016"})):
        coverage = call_tool(tool, arguments | {"buyer": "UTE"})["coverage"]
        day = state.execute("select fecha from compras where inciso_norm like '%USINAS%'").fetchone()[0]
        assert coverage["ultimo_resultado_del_comprador"] == day and f"ultimo_resultado_del_comprador ({day}) is the latest outcome loaded" in coverage["aviso"]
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
    assert columns[-2:] == ["monto_total_con_impuestos", "publicacion_id"]
    assert database.execute("select count(*) from compras where publicacion_id is not id").fetchone()[0] == 0
    assert database.execute("select count(*) from compras where monto_total is not monto_total_con_impuestos").fetchone()[0] == 0
    found_ = call_tool("rupe_search_publications", {})
    assert "WITH taxes" in found_["note"] and all(p["monto_total"] == p["monto_total_con_impuestos"] for p in found_["publications"])


def test_extensions_are_counted_and_added(database):
    for n, (tipo, amount, currency) in enumerate([("ampliacion", 122, "UYU"), ("ampliacion", 61.5, "UYU"), ("ampliacion", 10, "USD"), ("ajuste", None, None)]):
        database.execute("insert into relaciones (publicacion_id, tipo, relacionada_id, monto, moneda) values ('900001', ?, ?, ?, ?)", (tipo, f"x{n}", amount, currency))
    database.execute("delete from relaciones where publicacion_id = '900001' and relacionada_id not like 'x%'")
    database.execute("update compras set original_id = '900001' where id = 'i900003'")
    database.commit()
    pub = call_tool("rupe_get_publication", {"publicacion_id": "900001"})
    assert pub["related_totals"] == [{"tipo": "ajuste", "moneda": None, "cantidad": 1, "total_con_impuestos": None},
                                     {"tipo": "ampliacion", "moneda": "USD", "cantidad": 1, "total_con_impuestos": 10.0},
                                     {"tipo": "ampliacion", "moneda": "UYU", "cantidad": 2, "total_con_impuestos": 183.5}]
    lines = database.execute("select round(sum(monto_sin_impuestos), 2) from v_adjudicaciones where publicacion_id = 'i900003'").fetchone()[0]
    assert [(t["moneda"], t["publicaciones"], t["total_sin_impuestos"]) for t in pub["extensions_totals"]] == [("UYU", 1, lines)] and lines
    assert [e["publicacion_id"] for e in pub["extensions"]] == ["i900003"] and "never add the two" in pub["note"]
    assert "final" in pub["note"] and "final" in core.TOOLS_BY_NAME["rupe_get_publication"].description
    database.execute("update relaciones set monto = null where relacionada_id = 'x1'")
    database.commit()
    totals = call_tool("rupe_get_publication", {"publicacion_id": "900001"})["related_totals"]
    assert totals[-1] == {"tipo": "ampliacion", "moneda": "UYU", "cantidad": 2, "total_con_impuestos": None}      # not a sum of some of them
    call = call_tool("rupe_get_publication", {"publicacion_id": "900002"})
    assert call["related_totals"] == [] and "extensions_totals" not in call and "related_totals" not in call["note"]


def test_a_purchase_in_two_currencies_counts_once(database):
    database.execute("update adjudicaciones set moneda = 'USD' where publicacion_id = '900001' and orden = 1")
    database.execute("update adjudicaciones set proveedor_id = (select id from proveedores where rut = '219999990016'), proveedor_rut = '219999990016' where publicacion_id = '900001'")
    database.commit()
    for tool, arguments in (("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), ("rupe_supplier_awards", {"rut": "219999990016"})):
        result = call_tool(tool, arguments)
        assert sum(t["publicaciones"] for t in result["totals"]) == 3, result["totals"]
        assert result["publicaciones_distintas"] == {"total": 2, "por_anio": [{"anio": 2026, "publicaciones": 1}, {"anio": 2024, "publicaciones": 1}]}
        assert "publicaciones_distintas" in result["note"]
        one = call_tool(tool, arguments | {"date_from": "2026-01-01"})
        assert one["publicaciones_distintas"]["total"] == 1


def test_no_time_for_the_last_count_keeps_the_answer(database, monkeypatch):
    real = core._rows

    def rows(conn, sql, params=()):
        if sql.startswith("select anio, count(distinct publicacion_id) as publicaciones"):
            raise core.ToolError("timeout", "query stopped after 10 s")
        return real(conn, sql, params)

    monkeypatch.setattr(core, "_rows", rows)
    result = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})
    assert result["publicaciones_distintas"] is None and result["totals"] and result["coverage"]


def register(database, *rows):
    database.executemany("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, estado) "
                         "values ('URUGUAY', 'RUT', ?, ?, ?, ?, ?, 'ACTIVO')", [(rut, rut, name, name.upper(), person) for rut, name, person in rows])
    database.commit()


def test_registered_without_awards(database):
    register(database, ("019999990013", "Otra Inventada SRL", 0), ("219999990024", "Zeta Uno SA", 0), ("219999990057", "Zeta Dos SA", 0), ("219999990032", "Irreal Inexistente Ana", 1))
    for arguments in ({"rut": "019999990013"}, {"rut": "01.999999.0013"}, {"name": "otra inventada"}, {"name": "01.999999.0013"}, {"name": "Otra Inventada SRL", "buyer": "intendencia de prueba"}):
        result = call_tool("rupe_supplier_awards", arguments)
        assert "error" not in result, result
        assert (result["supplier"]["rut"], result["supplier"]["rupe_estado"], result["supplier"]["en_rupe"], result["supplier"]["n_adjudicaciones"]) == ("019999990013", "ACTIVO", 1, 0)
        assert result["totals"] == result["buyers"] == result["awards"] == [] and result["publicaciones_distintas"] == {"total": 0, "por_anio": []}
        assert "RUPE register (estado: ACTIVO)" in result["sin_adjudicaciones"] and result["coverage"]["fecha_max"]
    known = call_tool("rupe_supplier_awards", {"rut": "219999990016"})
    assert "sin_adjudicaciones" not in known and set(known["supplier"]) == set(result["supplier"])
    # two of the register are candidates; an individual is not found by name, nor is a RUT that the register lacks
    several = call_tool("rupe_supplier_awards", {"name": "zeta"})["error"]
    assert several["type"] == "ambiguous" and [c["rut"] for c in several["candidates"]] == ["219999990057", "219999990024"]
    for arguments in ({"name": "irreal inexistente"}, {"name": "..."}, {"name": "  "}, {"rut": "219999990040"}):
        assert call_tool("rupe_supplier_awards", arguments)["error"]["type"] == "not_found", arguments
    person = call_tool("rupe_supplier_awards", {"rut": "219999990032"})["supplier"]      # found in the whole database, and its RUT is not repeated
    assert person["posible_persona_fisica"] == 1 and person["rut"] is None and person["rut_valido"] is None and result["supplier"]["rut_valido"] == 1
    assert "register has none" in call_tool("rupe_supplier_awards", {"rut": "219999990040"})["error"]["message"]
    assert call_tool("rupe_supplier_awards", {"proveedor_id": 999999})["error"]["type"] == "not_found"


def test_without_awards_is_not_said_of_a_filter(database):
    empty = call_tool("rupe_supplier_awards", {"rut": "219999990016", "date_from": "2026-12-01"})
    assert empty["awards"] == [] and "sin_adjudicaciones" not in empty and empty["publicaciones_distintas"]["total"] == 0
    took_part = database.execute("select id from proveedores where n_adjudicaciones = 0 and n_participaciones > 0 limit 1").fetchone()[0]
    assert "took part" in call_tool("rupe_supplier_awards", {"proveedor_id": took_part})["sin_adjudicaciones"]
    assert call_tool("rupe_supplier_awards", {"rut": "219999990040"})["error"]["message"] == "no supplier matches"       # no register loaded


def test_the_hint_for_a_client_without_describe_schema(database):
    for sql in ("select * from nada", "select nada"):
        hint = call_tool("rupe_sql_query", {"sql": sql})["error"]["hint"]
        assert all(name in hint for name in ("compras (", "v_adjudicaciones", "compras_fts", "rupe_registro", "proveedores", "participantes", "relaciones", "pragma table_info(compras)"))
        assert "only if you have that tool" in hint
    for sql in ("select * from cobertura", "SELECT frase FROM coverage", "select cobertura from compras"):
        hint = call_tool("rupe_sql_query", {"sql": sql})["error"]["hint"]
        assert "no table" in hint and "`cobertura` of the result" in hint and "describe_schema" not in hint
    assert "describe_schema" not in core._SQL_HINT
    assert "error" not in call_tool("rupe_sql_query", {"sql": "pragma table_info(compras)"})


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
