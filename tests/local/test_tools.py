import json
import re

import anyio
import pytest

from rupe.jobs import suppliers
from rupe.tools import TOOLS, call_tool, core, mcp_server, privacy, tool_specs

SISTER = {"describe_schema", "sql_query", "search_resoluciones", "count_resoluciones", "get_resolucion", "find_entities", "entity_resolutions",
          "related_entities", "related_resolutions", "list_topics"}


def sql(text, **kw):
    return call_tool("rupe_sql_query", {"sql": text, **kw})


def test_names_cannot_collide_with_the_sister_project():
    names = {t.name for t in TOOLS}
    assert len(names) == len(TOOLS) and all(n.startswith("rupe_") for n in names) and not names & SISTER
    for style in ("anthropic", "openai", "mcp"):
        assert len(tool_specs(style)) == len(TOOLS)


def test_sql_query(database):
    result = sql("select rut, moneda, total_con_impuestos from v_proveedor_anual where anio = ? and rut is not null", params=[2026])
    assert result["rows"] == [["219999990016", "UYU", 1220.0]]
    assert sql("select 1 union select 2", max_rows=1)["truncated"] is True


@pytest.mark.parametrize("statement", [
    "delete from publicaciones", "drop table publicaciones", "attach 'x.db' as x", "pragma query_only = off", "select load_extension('x')",
    "select numero from documentos_personales", "select (select max(numero) from documentos_personales)", "vacuum into 'x.db'", "select 1; select 2"])
def test_sql_query_refuses(database, statement):
    assert sql(statement)["error"]["type"] in ("not_allowed", "multiple_statements", "sqlite_error")
    assert database.execute("select count(*) from publicaciones").fetchone()[0] == 3


def test_sql_hints(database):
    assert "monto_total" in sql("select monto_totl from publicaciones")["error"]["hint"]
    assert sql("select * from nada")["error"]["hint"].startswith("the tables and views are compras")
    assert "FTS5" in sql("select 1 from publicaciones_fts where publicaciones_fts match 'a AND'")["error"]["hint"]
    with pytest.raises(core.ToolError) as error:
        core.sql_query("with recursive c(x) as (select 1 union all select x+1 from c) select sum(x) from c", timeout_s=0.1)
    assert error.value.type == "timeout"


@pytest.mark.parametrize("statement, hint", [
    ("select group_concat(distinct objeto, ' | ') from compras", "one argument with DISTINCT"),
    ("select inciso, count(*) from compras group by 2", "Group by the plain columns"),
    ("select inciso, sum(monto_total) as t from compras group by t", "Group by the plain columns")])
def test_hints_for_aggregates(database, statement, hint):
    assert hint in sql(statement)["error"]["hint"]


def test_a_purchase_without_a_number_says_so(database):
    database.execute("update compras set numero = null where id = '900001'")
    database.commit()
    found = {p["publicacion_id"]: p for p in call_tool("rupe_search_publications", {})["publications"]}
    assert found["900001"]["numero"] is None and found["900001"]["numero_nota"].startswith("sin número") and "numero_nota" not in found["i900003"]
    assert "nearly always HAS an amount" in call_tool("rupe_search_publications", {})["note"]
    for rows in (call_tool("rupe_supplier_awards", {"rut": "219999990016"})["awards"], call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["largest_awards"],
                 [call_tool("rupe_get_publication", {"publicacion_id": i}) for i in ("900001", "i900003")]):
        assert {row["publicacion_id"]: "numero_nota" in row for row in rows} == {"900001": True, "i900003": False}
    assert "sin número" in sql("select id, numero from compras")["note"] and "sin número" not in sql("select id, numero from compras where numero is not null")["note"]
    both = sql("select numero from compras order by numero", max_rows=1)["note"]
    assert "only the first 1 rows" in both and "sin número" in both


def test_bidders_are_unknown_when_the_source_lists_the_winners(database):
    unknown = call_tool("rupe_get_publication", {"publicacion_id": "i900003"})
    assert unknown["oferentes_conocidos"] is False and "un solo oferente" in unknown["oferentes_nota"]
    for known in ("900001", "900002"):
        assert "oferentes_conocidos" not in call_tool("rupe_get_publication", {"publicacion_id": known})


def test_a_gap_is_one_phrase():
    assert core.gap_phrase(2023, [["2023-10-10", "2023-10-31"]]) == "2023: sin resultados del 10 al 31 de octubre"
    assert core.gap_phrase(2022, [["2022-01-05", "2022-01-15"], ["2022-10-31", "2022-12-31"]]) == (
        "2022: sin resultados del 5 al 15 de enero y del 31 de octubre al 31 de diciembre")


def test_describe_schema_hides_private_tables(database):
    result = call_tool("rupe_describe_schema")
    assert "documentos_personales" not in json.dumps(result)
    assert result["coverage"]["fecha_min"] == "2024-07-05" and result["coverage"]["fecha_max"] == "2026-04-10"
    assert result["coverage"]["anios_completos"] == [] and "partial" in result["coverage"]["aviso"]
    assert "adjudicaciones" in result["tables"] and "v_comprador_proveedor" in result["views"]


def test_supplier_tools(database):
    for text in ("21 999999 0016", "ferretería inventada"):
        [found] = call_tool("rupe_find_supplier", {"text": text})["suppliers"]
        assert (found["rut"], found["n_adjudicaciones"]) == ("219999990016", 2)
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016", "date_from": "2026-01-01"})
    assert result["totals"] == [{"anio": 2026, "moneda": "UYU", "publicaciones": 1, "total_sin_impuestos": 1000.0, "total_con_impuestos": 1220.0, "lineas_dudosas": 0}]
    assert result["awards"][0]["publicacion_id"] == "900001"
    assert call_tool("rupe_supplier_awards", {"rut": "123"})["error"]["type"] == "invalid_arguments"
    assert call_tool("rupe_supplier_awards", {"name": "nadie"})["error"]["type"] == "not_found"
    assert call_tool("rupe_supplier_awards", {"name": "e"})["error"]["type"] == "ambiguous"


def test_state_sales_and_implausible_lines(database):
    database.execute("update adjudicaciones set precio_unitario = 1e9, monto_total = 2e10 where publicacion_id = '900001' and proveedor_rut is not null")
    database.execute("update publicaciones set tipo_procedimiento = 'Venta/Arrendamiento por Remate' where id = 'i900003'")
    suppliers.build(database)
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016"})
    assert result["totals"] == [{"anio": 2026, "moneda": "UYU", "publicaciones": 1, "total_sin_impuestos": 1e10, "total_con_impuestos": 2e10, "lineas_dudosas": 1,
                                 "publicaciones_sin_dudosas": 0, "total_sin_impuestos_sin_dudosas": None, "monto_lineas_dudosas": 1e10}]
    assert sql("select anio, lineas_dudosas from v_comprador_anual")["rows"] == [[2026, 1]]


def test_a_total_without_the_implausible_lines_has_its_own_count(database):
    """411 purchases beside a total that covers 408 of them is wrong."""
    database.execute("update adjudicaciones set precio_unitario = 1e9 where publicacion_id = '900001'")
    database.commit()
    sane = dict(zip(("n", "total"), sql("select count(distinct publicacion_id), round(sum(monto_sin_impuestos), 2) from v_adjudicaciones "
                                        "where inciso_norm = 'INTENDENCIA DE PRUEBA' and es_venta = 0 and monto_dudoso = 0 and moneda = 'UYU'")["rows"][0]))
    rows = [t for t in call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["totals"] if t["moneda"] == "UYU"]
    dubious = [t for t in rows if t["lineas_dudosas"]]
    assert dubious and all("publicaciones_sin_dudosas" not in t for t in rows if not t["lineas_dudosas"])
    assert all(t["publicaciones_sin_dudosas"] < t["publicaciones"] for t in dubious)
    assert sum(t.get("publicaciones_sin_dudosas", t["publicaciones"]) for t in rows) == sane["n"]
    assert sum((t["total_sin_impuestos_sin_dudosas"] or 0) if t["lineas_dudosas"] else t["total_sin_impuestos"] for t in rows) == (sane["total"] or 0)


def test_the_sane_part_of_a_row_keeps_its_purchases(database):
    """One purchase with an implausible line and a good one, and another without any, in one year and currency."""
    database.execute("update adjudicaciones set precio_unitario = 1e9 where publicacion_id = '900001' and orden = (select min(orden) from adjudicaciones where publicacion_id = '900001')")
    database.execute("update compras set anio = 2026, fecha = '2026-02-02' where id = 'i900003'")
    database.commit()
    for tool, arguments in (("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), ("rupe_supplier_awards", {"rut": "219999990016"})):
        [row] = [t for t in call_tool(tool, arguments)["totals"] if t["lineas_dudosas"]]
        assert row["publicaciones"] == 2 and 0 < row["publicaciones_sin_dudosas"] <= 2
        assert 0 < row["total_sin_impuestos_sin_dudosas"] < row["total_sin_impuestos"]


def _many(database, n):
    """More purchases of the same supplier, the first one the largest and the oldest."""
    seller = database.execute("select id from proveedores where rut = '219999990016'").fetchone()[0]
    for i in range(n):
        pid = f"80{i:04}"
        database.execute("insert into compras (id, clase, fuente, fuente_lineas, inciso, inciso_norm, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                         "values (?, 'resultado', 'pagina', 'pagina', 'Intendencia de Prueba', 'INTENDENCIA DE PRUEBA', 'X', ?, 2025, 'adjudicada_totalmente', 1, 0, 'x')", (pid, f"2025-01-{i + 1:02}"))
        database.execute("insert into publicaciones (id, clase, estado, n_items, paginas_items, source_url, raw_path, capturado, n_capturas, parser_version) "
                         "values (?, 'resultado', 'x', 1, 1, 'x', 'x', 'x', 1, 'x')", (pid,))
        database.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, proveedor_id) values (?, 1, 1, ?, ?, ?)", (pid, 900000 - i, "USD" if i == 1 else "UYU", seller))
    database.commit()


def test_a_list_that_is_cut_says_so_and_the_largest_are_there(database):
    """30 of 44 purchases, newest first and without a word: the two largest were never seen."""
    _many(database, 25)
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016", "date_from": "2025-01-01", "date_to": "2025-12-31", "limit": 10})
    assert (result["awards_returned"], result["awards_total"], len(result["awards"])) == (10, 25, 10) and "800000" not in {a["publicacion_id"] for a in result["awards"]}
    assert "awards is CUT: 10 of 25" in result["note"] and "filas_en_total" not in json.dumps(result)
    assert [(a["moneda"], a["publicacion_id"]) for a in result["largest"]] == [("USD", "800001"), *(("UYU", f"80000{i}") for i in (0, 2, 3, 4, 5))]
    whole = call_tool("rupe_supplier_awards", {"rut": "219999990016", "limit": 100})
    assert whole["awards_returned"] == whole["awards_total"] == len(whole["awards"]) == 27 and "CUT" not in whole["note"]
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "date_to": "2025-12-31", "date_from": "2025-01-01"})
    assert len(buyer["largest_awards"]) == 10 and buyer["largest_awards_total"] == 25 and "largest_awards is CUT: 10 of 25" in buyer["note"]
    assert buyer["suppliers_total_by_currency"] == {"USD": 1, "UYU": 1} and buyer["largest"] == result["largest"]
    search = call_tool("rupe_search_publications", {"buyer": "intendencia de prueba", "limit": 5})
    assert search["returned"] == 5 and f"publications is CUT: 5 of {search['total']}" in search["note"]
    assert "CUT" not in call_tool("rupe_search_publications", {"query": "ambulancia*"})["note"]


def test_an_implausible_line_is_not_the_largest_purchase(database):
    _many(database, 3)
    database.execute("update adjudicaciones set precio_unitario = 5e9 where publicacion_id = '800002'")
    database.commit()
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016", "date_from": "2025-01-01", "date_to": "2025-12-31"})
    assert [a["publicacion_id"] for a in result["largest"] if a["moneda"] == "UYU"] == ["800000", "800002"]
    assert result["largest"][-1]["monto_lineas_dudosas"] == 5e9


def test_suppliers_found_and_not_listed(database):
    found = call_tool("rupe_find_supplier", {"text": "e", "limit": 1})
    assert found["count"] == 1 and found["total"] > 1 and f"1 of {found['total']}" in found["note"]
    assert "note" not in call_tool("rupe_find_supplier", {"text": "ferretería inventada"})


def test_each_supplier_of_a_purchase_has_its_amount(database):
    """The name of one supplier went with the amount of all."""
    pub = call_tool("rupe_get_publication", {"publicacion_id": "900001"})
    assert sorted((s["proveedor"], s["posible_persona_fisica"], s["rut"], s["total_sin_impuestos"], s["lineas"], s["lineas_dudosas"]) for s in pub["suppliers"]) == [
        ("FERRETERIA INVENTADA S A", 0, "219999990016", 1000.0, 1, 0), ("PEREZ INEXISTENTE JUANA", 1, None, 1000.0, 1, 0)]
    assert pub["suppliers_total"] == 2 and pub["participants_total"] == 3 and pub["totals"][0]["lineas_dudosas"] == 0 and "its own row" in pub["note"] and "CUT" not in pub["note"]
    database.execute("update adjudicaciones set precio_unitario = 1e9 where publicacion_id = '900001' and orden = (select min(orden) from adjudicaciones where publicacion_id = '900001')")
    database.commit()
    [total] = call_tool("rupe_get_publication", {"publicacion_id": "900001"})["totals"]
    assert (total["lineas_dudosas"], total["total_sin_impuestos_sin_dudosas"], total["monto_lineas_dudosas"]) == (1, 1000.0, 1e10)


@pytest.mark.parametrize("statement, several", [
    ("select publicacion_id, max(proveedor) as quien, sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id", True),
    ("select publicacion_id, proveedor, sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id, moneda order by 3", True),
    ("select publicacion_id, proveedor, sum(monto_sin_impuestos) from v_adjudicaciones group by 1", True),
    ("select publicacion_id, case when max(posible_persona_fisica) = 1 then 'x' else proveedor end as quien from v_adjudicaciones group by publicacion_id, moneda", True),
    ("select publicacion_id, proveedor, sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id, proveedor_id", False),
    ("select publicacion_id, count(distinct proveedor), sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id", False),
    ("select publicacion_id, sum(monto_sin_impuestos) from v_adjudicaciones where proveedor like '%A%' group by publicacion_id", False),
    ("select publicacion_id, sum(monto_sin_impuestos) from v_adjudicaciones where proveedor != 'X' group by publicacion_id", False),
    ("select publicacion_id, coalesce(proveedor, '') as quien from v_adjudicaciones group by publicacion_id", True),
    ("select publicacion_id, proveedor from v_adjudicaciones", False)])
def test_one_name_for_several_suppliers(database, statement, several):
    result = sql(statement)
    assert ("proveedores_por_publicacion" in result) == several and "error" not in result
    if several:
        rows = [(r["proveedor"], r["posible_persona_fisica"], r["proveedores"], r["total_sin_impuestos"]) for r in result["proveedores_por_publicacion"] if r["publicacion_id"] == "900001"]
        assert sorted(rows) == [("(personas físicas)", 1, 1, 1000.0), ("FERRETERIA INVENTADA S A", 0, 1, 1000.0)] and "several suppliers" in result["note"]


@pytest.mark.parametrize("statement, silent", [
    ("select count(*), sum(monto_dudoso) as lineas_dudosas from v_adjudicaciones where es_venta = 0 and monto_dudoso = 0", True),
    ("select count(*) from v_adjudicaciones a where a.monto_dudoso=0", True), ("select count(*) from v_adjudicaciones where monto_dudoso != 1", True),
    ("select sum(monto_dudoso), sum(monto_sin_impuestos) filter (where monto_dudoso = 0) from v_adjudicaciones", False),
    ("select sum(case when monto_dudoso = 0 then monto_sin_impuestos end), sum(monto_dudoso) from v_adjudicaciones where es_venta = 0", False),
    ("select sum(case when es_venta = 0 and monto_dudoso = 0 then case when anio > 1 then 1 end end) from v_adjudicaciones", False),
    ("select count(*) from v_adjudicaciones", False)])
def test_a_query_that_leaves_out_the_flagged_lines_says_that_it_cannot_count_them(database, statement, silent):
    assert ("do not say that there are none" in sql(statement).get("note", "")) == silent


def test_a_known_rut_without_rows_is_final(database):
    database.execute("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, estado) "
                     "values ('URUGUAY', 'RUT', '219999990099', '219999990099', 'FIDEICOMISO IMAGINARIO', 'FIDEICOMISO IMAGINARIO', 0, 'ACTIVO')")
    database.commit()
    query = "select rut, count(*) as n from v_adjudicaciones where rut in (select value from json_each(?)) group by rut"
    result = sql(query, params=['["219999990016", "219999990099", "219999990040"]'])
    assert result["ruts_sin_filas"] == [{"rut": "219999990099", "nombre": "FIDEICOMISO IMAGINARIO", "rut_en_registro": True, "adjudicaciones_en_total": 0}]
    assert "final" in result["note"] and "RUT 219999990040: in no table" in result["note"]
    assert result["ruts_de_la_consulta"] == {"pedidos": 3, "con_filas": 1, "sin_filas": 1, "no_encontrados": 1}
    assert "ruts_sin_filas" not in sql(query, params=['["219999990016"]'])
    assert "ruts_sin_filas" not in sql(query + " limit 1", params=['["219999990016", "219999990099"]'])      # the limit may have left it out
    found = call_tool("rupe_find_supplier", {"text": "219999990099"})
    assert found["rut_en_registro"] is True and found["count"] == 0 and "final" in found["hint"]
    assert "rut_en_registro" not in call_tool("rupe_find_supplier", {"text": "219999990040"})
    awards = call_tool("rupe_supplier_awards", {"rut": "219999990099"})
    assert awards["rut_en_registro"] is True and "final" in awards["sin_adjudicaciones"]
    assert "final" in call_tool("rupe_supplier_awards", {"rut": "219999990016", "date_from": "2026-12-01"})["sin_adjudicaciones_con_estos_filtros"]


def test_a_buyer_that_is_several_agencies_gives_the_last_outcome_of_each(database):
    database.execute("insert into compras (id, clase, fuente, fuente_lineas, inciso, inciso_norm, unidad_norm, fecha, anio, estado, n_items, lineas_faltantes, source_url) "
                     "values ('800001', 'resultado', 'pagina', 'pagina', 'Hospital de Prueba', 'HOSPITAL DE PRUEBA', 'X', '2026-04-01', 2026, 'desierta', 0, 0, 'x')")
    database.commit()
    several = call_tool("rupe_search_publications", {"buyer": "prueba"})["coverage"]
    assert several["ultimo_resultado_del_comprador"] == "2026-04-01" and "several agencies" in several["aviso"]
    assert {r["inciso"]: r["ultimo_resultado"] for r in several["ultimo_resultado_por_comprador"]} == {"Intendencia de Prueba": "2026-03-21", "Hospital de Prueba": "2026-04-01"}
    assert "ultimo_resultado_por_comprador" not in call_tool("rupe_search_publications", {"buyer": "intendencia de prueba"})["coverage"]


def test_buyer_awards_groups_individuals(database):
    result = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "date_from": "2026-01-01"})
    assert [t["proveedor"] for t in result["top_suppliers_by_currency"]] == ["FERRETERIA INVENTADA S A"]
    assert result["natural_persons"] == [{"proveedor": "(personas físicas)", "moneda": "UYU", "proveedores": 1, "publicaciones": 1, "total_sin_impuestos": 1000.0,
                                          "total_con_impuestos": 610.0, "lineas_dudosas": 0}]
    assert call_tool("rupe_buyer_awards", {"buyer": "atlantida"})["error"]["type"] == "not_found"


def test_search_and_get(database):
    result = call_tool("rupe_search_publications", {"query": "ambulancia*"})
    assert [p["publicacion_id"] for p in result["publications"]] == ["900002"]
    assert call_tool("rupe_search_publications", {"query": "ferretería C.I."})["total"] == 2       # punctuation is quoted
    assert call_tool("rupe_search_publications", {"clase": "resultado", "buyer": "ensayos"})["total"] == 2
    assert "error" in call_tool("rupe_search_publications", {"query": "a OR"})
    pub = call_tool("rupe_get_publication", {"publicacion_id": 900001})
    assert len(pub["awards"]) == 2 and len(pub["participants"]) == 3 and pub["items_truncated"] is False


def test_and_is_an_operator(database):
    both = call_tool("rupe_search_publications", {"query": "ferretería AND contacto"})
    assert both["total"] == call_tool("rupe_search_publications", {"query": "ferretería contacto"})["total"] == 2


def test_bad_calls_are_reported(database):
    assert call_tool("nope")["error"]["type"] == "unknown_tool"
    assert call_tool("rupe_find_supplier")["error"]["type"] == "invalid_arguments"
    assert call_tool("rupe_find_supplier", {"text": "x", "foo": 1})["error"]["type"] == "invalid_arguments"
    assert call_tool("rupe_search_publications", {"date_from": "ayer"})["error"]["type"] == "invalid_arguments"


def test_masking():
    known = frozenset({"99999999"})
    for text in ("C.I. 1.234.567-8", "cédula de identidad Nº 1234567-8", "CEDULA 12345678", "1.234.567-8", "doc 9.999.999-9 x", "99999999"):
        masked = privacy.mask_text(text, known)
        assert privacy.MASK in masked and "567" not in masked and "999" not in masked
    for text in ("RUT 219999990016", "1331596", "$ 1.234.567,89", "https://x/id/99999999", "2026-04-10"):
        assert privacy.mask_text(text, known) == text


def test_http_results_are_masked_and_capped(database):
    options = mcp_server.Options(mask_ci=True)
    text, is_error = mcp_server.render_result("rupe_search_publications", {"query": "contacto"}, options)
    assert not is_error and "1.234.567" not in text and privacy.MASK in text
    text, is_error = mcp_server.render_result("rupe_describe_schema", {}, mcp_server.Options(max_chars=100))
    assert is_error and json.loads(text)["error"]["type"] == "result_too_large"


def test_http_needs_a_token_beyond_loopback(monkeypatch):
    monkeypatch.delenv("RUPE_MCP_TOKEN", raising=False)
    assert mcp_server.run(http="0.0.0.0:1") == 2
    monkeypatch.setenv("RUPE_MCP_TOKEN", "short")
    assert mcp_server.run(http="0.0.0.0:1") == 2


def test_bearer_auth():
    reached, sent = [], []

    async def app(scope, receive, send):
        reached.append(1)

    async def send(message):
        sent.append(message)

    async def request(headers):
        await mcp_server.BearerAuth(app, "t" * 32)({"type": "http", "headers": headers}, None, send)

    anyio.run(request, [])
    anyio.run(request, [(b"authorization", b"Bearer wrong")])
    assert not reached and [m["status"] for m in sent if "status" in m] == [401, 401]
    anyio.run(request, [(b"authorization", b"Bearer " + b"t" * 32)])
    assert reached == [1]


def _registered_without_awards(database):
    database.execute("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, estado) "
                     "values ('URUGUAY', 'RUT', '219999990099', '219999990099', 'FIDEICOMISO IMAGINARIO', 'FIDEICOMISO IMAGINARIO', 0, 'ACTIVO')")
    database.commit()


@pytest.mark.parametrize("tail, said", [
    ("", True), (" limit 20", True), (" limit 20;", True), (" limit 1", False), (" limit 20 offset 1", False), (" limit 0, 20", False), (" limit ?", False), (" -- limit 1", True)])
def test_a_limit_that_was_not_reached_does_not_hide_the_ruts_without_rows(database, tail, said):
    _registered_without_awards(database)
    query = "select rut, count(*) as n from v_adjudicaciones where rut in ('219999990016', '219999990099') group by rut"
    assert ("ruts_sin_filas" in sql(query + tail, **({"params": [20]} if "?" in tail else {}))) == said


def test_a_limit_inside_a_subquery_may_have_cut(database):
    _registered_without_awards(database)
    assert "ruts_sin_filas" not in sql("select * from (select rut, count(*) as n from v_adjudicaciones where rut in ('219999990016', '219999990099') group by rut limit 1) limit 20")


def test_hints_of_match_and_of_space(database):
    hint = sql("select count(*) from compras c join compras_fts f on f.rowid = c.pid where f match 'ambulancia*'")["error"]["hint"]
    assert "own name, not its alias: where compras_fts match" in hint
    assert "error" not in sql("select count(*) from compras c join compras_fts f on f.rowid = c.pid where compras_fts match 'ambulancia*'")
    assert "compras has:" in sql("select c.nada from compras c join compras_fts f on f.rowid = c.pid")["error"]["hint"]
    hint = sql("select count(*) from compras c join compras_fts on compras_fts.rowid = c.pid where compras_fts match 'a' or compras_fts match 'b'")["error"]["hint"]
    assert "one MATCH, with OR inside" in hint
    ranked = "select * from (select anio, publicacion_id, row_number() over (partition by anio order by sum(monto_sin_impuestos) desc) as p from v_adjudicaciones group by 1, 2) where p < 3"
    error = core._sql_error(Exception("database or disk is full"), 10, ranked, None)
    assert error.type == "too_large" and "ids and sums alone" in error.hint


YEARS = "select anio, moneda, count(distinct publicacion_id) as compras, count(distinct proveedor_id) as proveedores, round(sum(monto_sin_impuestos)) as total from v_adjudicaciones where es_venta = 0"


@pytest.mark.parametrize("query", [
    YEARS + " group by anio, moneda order by anio", YEARS + " group by 1, 2 limit 50", f"with v as (select * from v_adjudicaciones) {YEARS.replace('from v_adjudicaciones', 'from v')} group by anio, moneda"])
def test_a_result_by_year_brings_its_total(database, query):
    _many(database, 25)
    result = sql(query)
    total = {row["moneda"]: row for row in result["totales_de_la_consulta"]}
    by_year = [row for row in result["rows"] if row[1] == "UYU"]
    assert len(by_year) > 1 and total["UYU"]["compras"] == sum(row[2] for row in by_year) and total["UYU"]["total"] == sum(row[4] for row in by_year)
    everyone = sql("select count(distinct proveedor_id) from v_adjudicaciones where es_venta = 0 and moneda = 'UYU'")["rows"][0][0]
    assert total["UYU"]["proveedores"] == everyone < sum(row[3] for row in by_year)        # counted again, not added
    assert "totales_de_la_consulta" in result["note"]


@pytest.mark.parametrize("query", [
    YEARS + " group by anio, moneda limit 2", YEARS + " and anio = 2025 group by anio, moneda", YEARS + " group by anio, moneda having count(*) > 1",
    YEARS.replace("moneda, ", "", 1) + " group by anio", "select anio, proveedor, moneda, sum(monto_sin_impuestos) as total from v_adjudicaciones group by anio, proveedor_id, moneda",
    "select anio, moneda, publicacion_id from v_adjudicaciones", "select anio, moneda, sum(proveedores) as n from v_comprador_anual group by anio, moneda",
    "select anio, moneda, round(sum(monto_sin_impuestos) - lag(sum(monto_sin_impuestos)) over (partition by moneda order by anio), 2) as d from v_adjudicaciones group by anio, moneda",
    "select a.anio, a.moneda, round(sum(a.monto_sin_impuestos) / (select sum(b.monto_sin_impuestos) from v_adjudicaciones b where b.anio = a.anio), 2) as p from v_adjudicaciones a group by a.anio, a.moneda",
    "select anio, moneda as ², count(*) as n from v_adjudicaciones group by anio, ²"])
def test_no_total_where_it_would_mislead(database, query):
    _many(database, 25)
    result = sql(query)
    assert "error" not in result and "totales_de_la_consulta" not in result


def test_the_awards_tools_give_the_total_of_all_years(database):
    _many(database, 25)
    for tool, arguments in (("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), ("rupe_supplier_awards", {"rut": "219999990016"})):
        result = call_tool(tool, arguments)
        for row in result["totals_all_years"]:
            mine = [t for t in result["totals"] if t["moneda"] == row["moneda"]]
            assert row["publicaciones"] == sum(t["publicaciones"] for t in mine) and row["total_sin_impuestos"] == round(sum(t["total_sin_impuestos"] for t in mine), 2)
        assert {row["moneda"] for row in result["totals_all_years"]} == {"USD", "UYU"} and result["totals_all_years"][1]["anios"].endswith("-2026")
        assert ("total_sin_impuestos_sin_dudosas" in result["totals_all_years"][1]) == bool(result["totals_all_years"][1]["lineas_dudosas"])


def test_a_ranking_cut_by_its_limit_says_that_its_sum_is_not_the_total(database):
    _many(database, 25)
    query = "select publicacion_id, sum(monto_sin_impuestos) as total{} from v_adjudicaciones group by publicacion_id order by total desc limit {}"
    assert "their sum is not the total" in sql(query.format("", 3))["note"]
    assert "their sum is not the total" not in sql(query.format("", 100)).get("note", "")
    assert "their sum is not the total" not in sql(query.format("", "?"), params=[3]).get("note", "")       # not known: nothing is said
    assert "their sum is not the total" not in sql("select moneda, sum(monto_sin_impuestos) as [limit] from v_adjudicaciones group by moneda order by [limit] desc").get("note", "")
    assert "their sum is not the total" not in sql(query.format(", sum(sum(monto_sin_impuestos)) over () as de_todos", 3)).get("note", "")


def test_the_parts_of_a_search_add_up(database):
    for arguments in ({}, {"query": "ambulancia*"}, {"clase": "resultado"}, {"query": "nadaquever"}):
        result = call_tool("rupe_search_publications", arguments)
        assert sum(row["n"] for row in result["total_por_estado"]) == result["total"] >= result["total_adjudicadas"]
    assert call_tool("rupe_search_publications", {"clase": "llamado"})["total_adjudicadas"] == 0


def test_an_award_without_a_printed_total_is_not_one_without_an_amount(database):
    database.execute("update compras set monto_total = null, monto_total_con_impuestos = null")
    database.commit()
    assert "nearly always HAS an amount" in sql("select id, estado, monto_total_con_impuestos as monto from compras where clase = 'resultado' and estado like 'adjudicada%'")["note"]
    assert "HAS an amount" not in sql("select id, estado, monto_total as monto from compras where clase = 'llamado'").get("note", "")


_ONE = "from v_adjudicaciones where publicacion_id = '900001' group by publicacion_id"
PERSON, COMPANY, RUT = "PEREZ INEXISTENTE JUANA", "FERRETERIA INVENTADA S A", "219999990016"


@pytest.mark.parametrize("statement", [
    f"select publicacion_id, max(proveedor), max(rut) {_ONE}",
    f"select publicacion_id as p, max(proveedor) as quien, max(rut) as documento {_ONE}",
    f"select max(rut) as a, sum(monto_sin_impuestos) as b, max(proveedor) as c {_ONE}",
    f"select max(upper(trim(coalesce(proveedor, '')))) as c, max(case when posible_persona_fisica = 0 then rut end) as r {_ONE}",
    f"select substr(max(proveedor), 1, 12) as c, max(rut) as r {_ONE}",
    f"select substr(max(proveedor), 1, 4) as c, max(rut) as r {_ONE}",
    f'select max("proveedor") as c, max([rut]) as r {_ONE}',
    f"select max(proveedor) as c, cast(max(rut) as integer) as r {_ONE}",
    f"select max(proveedor) || ' - ' || max(rut) as c {_ONE}",
    f"with t as (select publicacion_id as i, proveedor as n, rut as d from v_adjudicaciones where publicacion_id = '900001') select i, max(n), max(d) from t group by i",
    f"with t(i, n, d) as (select publicacion_id, proveedor, rut from v_adjudicaciones where publicacion_id = '900001') select max(n), max(d) from t group by i",
    "with t(i, n, d) as (select publicacion_id, proveedor, rut from v_adjudicaciones where publicacion_id = '900001') select i, max(n) || ' - ' || max(d) from t group by i",
    "with t as (select publicacion_id i, proveedor n, rut d from v_adjudicaciones where publicacion_id = '900001') select i, substr(max(n), 1, 15), max(d) from t group by i",
    "with t as (select publicacion_id i, coalesce(proveedor, '') n1, rut d from v_adjudicaciones where publicacion_id = '900001'), u as (select i, n1 as n2, d from t) select i, substr(max(n2), 1, 9) as organismo, max(d) from u group by i",
    f"select publicacion_id, max(proveedor) as p, cast(max(rut) as real) as r {_ONE}",
    f"select publicacion_id, max(proveedor) as p, substr(max(rut), 1, 11) || '-' || substr(max(rut), 12) as r {_ONE}",
    f"select publicacion_id, max(proveedor) as p, max(rut) as r, 'FERRETERIA' as item {_ONE}",
    f"select publicacion_id, min(proveedor) as p1, max(proveedor) as p2, max(rut) as r {_ONE}",
    f"select publicacion_id, max(proveedor), 'RUT ' || group_concat(distinct rut) {_ONE}",
    f"select publicacion_id, max((((((proveedor)))))) as p, max((((((rut)))))) as r {_ONE}",
    "select anio, max(proveedor) as c, max(rut) as r from v_adjudicaciones where publicacion_id = '900001' group by anio",
    "select max(proveedor) over () as c, max(rut) over () as r from v_adjudicaciones where publicacion_id = '900001'",
    "select (select proveedor from v_adjudicaciones where publicacion_id = '900001' and posible_persona_fisica = 1) as c, (select max(rut) from v_adjudicaciones where publicacion_id = '900001') as r"])
def test_the_name_of_one_supplier_never_stands_beside_the_rut_of_another(database, statement):
    """max(proveedor), max(rut) put the name of a natural person beside the RUT of a company."""
    result = sql(statement)
    assert "error" not in result and result["rows"] and RUT not in json.dumps(result["rows"]) and not re.search(r"21999999001[.-]?6", json.dumps(result["rows"]))
    assert result["ruts_omitidos"] >= 1 and "another supplier" in result["note"]


def test_the_suppliers_of_a_row_without_its_rut_are_given_apart(database):
    result = sql(f"select publicacion_id, max(proveedor) as quien, max(rut) as documento {_ONE}")
    assert result["rows"] == [["900001", PERSON, None]]
    assert {(r["proveedor"], r["rut"]) for r in result["proveedores_por_publicacion"]} == {("(personas físicas)", None), (COMPANY, RUT)}


@pytest.mark.parametrize("statement", [
    "select proveedor, rut, sum(monto_sin_impuestos) from v_adjudicaciones group by proveedor_id",
    "select rut, max(proveedor) as quien, max(rut) as r2 from v_adjudicaciones where rut is not null group by proveedor_id",
    "select rut, max(case when posible_persona_fisica = 0 then proveedor end) as quien from v_adjudicaciones where rut is not null group by rut",
    "select rut, substr(max(proveedor), 1, 10) as quien from v_adjudicaciones where rut is not null group by rut",
    "select rut, inciso, sum(monto_sin_impuestos) from v_adjudicaciones where proveedor like 'F%' group by rut, inciso",
    "select rut, max(fecha), max(objeto) from v_adjudicaciones where rut is not null group by rut",
    "with s as (select proveedor_id, max(proveedor) as p, max(rut) as r, sum(monto_sin_impuestos) as total from v_adjudicaciones where rut is not null group by proveedor_id) select r, total from s",
    "select rut, max(case when proveedor is not null and rut is not null then monto_sin_impuestos end) as m from v_adjudicaciones where rut is not null group by rut",
    "select proveedor_id, max(proveedor) || ' (RUPE)' as quien, max(rut) as rut from v_adjudicaciones where rut is not null group by proveedor_id",
    "select case when posible_persona_fisica = 1 then '(personas físicas)' else proveedor end as quien, max(case when posible_persona_fisica = 0 then rut end) as rut from v_adjudicaciones "
    "group by case when posible_persona_fisica = 1 then 0 else proveedor_id end"])
def test_a_rut_beside_its_own_name_or_none_stays(database, statement):
    result = sql(statement)
    assert RUT in json.dumps(result["rows"]) and "ruts_omitidos" not in result


def test_a_buyer_that_is_also_a_supplier_does_not_take_the_rut_out(database):
    database.execute("insert into proveedores (tipo_doc, doc, nombre, nombre_norm) values ('TESORERIA', 'x', 'Intendencia de Prueba', 'INTENDENCIA DE PRUEBA')")
    database.commit()
    assert "ruts_omitidos" not in sql("select inciso as organismo, inciso as x, rut from v_adjudicaciones where rut is not null group by rut")


def test_an_amount_is_not_taken_for_a_rut(database):
    assert sql(f"select max(proveedor) as p, max(rut) as r, 30266000000 as total {_ONE}")["rows"] == [[PERSON, None, 30266000000]]


def test_the_total_of_the_years_is_checked_too(database):
    database.execute("update compras set anio = 2025 where id = 'i900003'")
    database.commit()
    result = sql("select anio, max(proveedor) as c, max(rut) as r, count(distinct publicacion_id) as n from v_adjudicaciones where posible_persona_fisica = 1 or rut is not null group by anio")
    assert all(row["c"] == COMPANY or row["r"] is None for row in result["totales_de_la_consulta"])


def _two_items(database):
    """A purchase without objeto whose first item by the alphabet is 3 % of its amount, and without a buyer."""
    _many(database, 1)
    database.execute("update adjudicaciones set descripcion = 'ZAPALLO', precio_unitario = 97 where publicacion_id = '800000'")
    database.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda, proveedor_id, descripcion) select publicacion_id, 2, 1, 3, moneda, proveedor_id, 'ALFAJOR' from adjudicaciones where publicacion_id = '800000'")
    database.execute("update compras set inciso = null, inciso_norm = null, unidad_norm = null, articulos = 'ALFAJOR, ZAPALLO' where id = '800000'")
    database.commit()


def test_a_purchase_is_named_by_its_main_item(database):
    _two_items(database)
    rows = [next(r for r in call_tool("rupe_supplier_awards", {"rut": RUT})[name] if r["publicacion_id"] == "800000") for name in ("awards", "largest")]
    rows.append(next(r for r in call_tool("rupe_search_publications", {})["publications"] if r["publicacion_id"] == "800000"))
    pub = call_tool("rupe_get_publication", {"publicacion_id": "800000"})
    assert all((r["rubro_principal"], r["rubro_principal_pct"]) == ("ZAPALLO", 97.0) for r in [*rows, pub["totals"][0]])
    assert all(r["inciso"] is None and r["comprador_nota"] == "comprador no indicado" for r in [*rows, pub])
    assert "comprador_nota" not in call_tool("rupe_get_publication", {"publicacion_id": "900001"})
    result = sql("select publicacion_id, inciso, coalesce(objeto, group_concat(distinct descripcion)) as que, sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id, moneda")
    assert [(r["publicacion_id"], r["rubro_principal"], r["rubro_principal_pct"]) for r in result["rubro_principal_por_publicacion"]] == [("800000", "ZAPALLO", 97.0)]
    assert result["sin_comprador"] == ["800000"] and "comprador no indicado" in result["note"]
    plain = sql("select publicacion_id, descripcion, sum(monto_sin_impuestos) from v_adjudicaciones group by publicacion_id, descripcion")
    assert "rubro_principal_por_publicacion" not in plain and "sin_comprador" not in plain


def test_a_search_counts_each_buyer_over_every_match(database):
    """One agency's purchases were counted on a list of 30 of 38: 1, and they were 3."""
    _many(database, 20)
    database.execute("update compras set inciso = 'Ministerio Inventado', inciso_norm = 'MINISTERIO INVENTADO', unidad_ejecutora = 'Jefatura', unidad_norm = 'JEFATURA' where id in ('800001', '800002', '800003')")
    database.commit()
    result = call_tool("rupe_search_publications", {"limit": 1})
    count = {b["inciso"]: b["n"] for b in result["total_por_comprador"]}
    assert count["Ministerio Inventado"] == 3 and sum(count.values()) == result["total"] > result["returned"] and result["compradores_total"] == len(count)
    assert next(b for b in result["total_por_comprador"] if b["inciso"] == "Ministerio Inventado")["unidades"] == [{"unidad_ejecutora": "Jefatura", "n": 3}]


@pytest.mark.parametrize("statement", [
    "select publicacion_id, sum(monto_sin_impuestos) as t from v_adjudicaciones where anio = 2025 and moneda = 'UYU' and es_venta = 0 group by publicacion_id order by t desc limit 4",
    "select sum(a.monto_sin_impuestos) from v_adjudicaciones a where a.moneda='UYU' and a.anio = 2025",
    "select sum(monto_sin_impuestos) from v_adjudicaciones where anio = 2025 and moneda = 'UYU' and inciso_norm = 'INTENDENCIA DE PRUEBA'",
    "select sum(monto_sin_impuestos) from v_adjudicaciones where anio = 2025 and inciso_norm = 'INTENDENCIA DE PRUEBA' and moneda = 'UYU';",
    "with h as (select id from compras where anio = 2025) select publicacion_id, sum(monto_sin_impuestos) as t from v_adjudicaciones where publicacion_id in (select id from h) and moneda = 'UYU' group by 1"])
def test_a_query_of_one_currency_tells_of_the_others(database, statement):
    """'The largest of the year' left out a purchase of 11.9 million dollars."""
    _many(database, 4)
    result = sql(statement)
    assert result["otras_monedas"] == [{"moneda": "USD", "publicaciones": 1, "total_sin_impuestos": 899999.0, "mayor": {"publicacion_id": "800001", "cita": "publicación 800001, 02/01/2025 (x)", "fecha": "2025-01-02", "total_sin_impuestos": 899999.0, "source_url": "x"}}]
    assert "the largest" in result["note"]


@pytest.mark.parametrize("statement, noted", [
    ("with t as (select publicacion_id, sum(monto_sin_impuestos) as t from v_adjudicaciones where moneda = 'UYU' group by 1) select * from t", True),
    ("with h as (select publicacion_id from v_adjudicaciones where moneda = 'UYU') select sum(monto_sin_impuestos) from v_adjudicaciones where publicacion_id in (select publicacion_id from h) and moneda = 'UYU'", True),
    ("select sum(monto_sin_impuestos) from v_adjudicaciones where anio = 2025 and not moneda = 'UYU'", False),
    ("select moneda, sum(monto_sin_impuestos) from v_adjudicaciones group by moneda", False),
    ("select sum(monto_sin_impuestos) from v_adjudicaciones where moneda in ('UYU', 'USD')", False),
    ("select sum(case when moneda = 'UYU' then monto_sin_impuestos end) from v_adjudicaciones", False),
    ("select sum(monto_sin_impuestos) from v_adjudicaciones where moneda = 'UYU' or moneda = 'USD'", False)])
def test_a_query_of_one_currency_that_cannot_be_asked_again_says_it(database, statement, noted):
    _many(database, 4)
    result = sql(statement)
    assert ("keeps one currency" in result.get("note", "")) == noted and "otras_monedas" not in result


def test_the_largest_can_be_cited_without_another_call(database):
    _many(database, 7)
    for tool, arguments in (("rupe_supplier_awards", {"rut": RUT, "limit": 1}), ("rupe_buyer_awards", {"buyer": "intendencia de prueba", "limit": 1})):
        result = call_tool(tool, arguments)
        assert result["largest"] and all(row["publicacion_id"] and row["source_url"] for row in result["largest"])
        assert result["awards_returned"] == len(result.get("largest_awards", result["awards"] if "awards" in result else [])) <= result["awards_total"] and result["totals_all_years"]


def test_partial_years_say_how_far_the_collector_got(database):
    def phrase(**read):
        database.execute("delete from recoleccion")
        database.executemany("insert into recoleccion values (?,?,?,'2026-07-01T00:00:00Z')", [(k, *v) for k, v in read.items()])
        database.commit()
        found = core.call_tool("rupe_sql_query", {"sql": "select count(*) from compras where anio = 2026"})
        tool = core.call_tool("rupe_buyer_awards", {"buyer": "prueba"})["coverage"]
        if read:
            assert tool["anios_parciales"][0]["frase"] in tool["aviso"] and found["anios_parciales"] == [tool["anios_parciales"][0]["frase"]]
        return found.get("anios_parciales")

    assert phrase() is None
    assert phrase(llamados=("2026-04-01", "2026-06-10")) == ["2026 es parcial: solo compras con llamado publicado, hasta el 10 de junio"]
    assert phrase(llamados=("2026-04-01", "2026-06-10"), resultados=("2026-01-01", "2026-02-03")) == [
        "2026 es parcial: todos los resultados hasta el 3 de febrero (sin ampliaciones); después, solo compras con llamado publicado, hasta el 10 de junio"]
    assert phrase(llamados=("2026-04-01", "2027-01-01"), resultados=("2026-01-01", "2027-01-01")) == ["2026 es parcial: resultados publicados hasta el 31 de diciembre, faltan las ampliaciones"]
    assert "anios_parciales" not in core.call_tool("rupe_sql_query", {"sql": "select count(*) from compras where anio = 2024"})
    assert "anios_parciales" in core.call_tool("rupe_sql_query", {"sql": "select anio, count(*) from compras group by 1"})


def test_a_ranking_is_numbered_and_equal_purchases_name_each_other(database):
    """The fifth supplier was skipped, and one of two equally large purchases was given as the largest."""
    _many(database, 8)
    database.execute("update adjudicaciones set precio_unitario = 900000 where publicacion_id = '800002'")
    database.execute("update adjudicaciones set precio_unitario = 899994 where publicacion_id = '800007'")            # the fifth in pesos is 800006, this one is the next
    database.commit()
    for tool, arguments in (("rupe_supplier_awards", {"rut": RUT}), ("rupe_buyer_awards", {"buyer": "intendencia de prueba"})):
        result = call_tool(tool, arguments)
        pesos = [p for p in result["largest"] if p["moneda"] == "UYU"]
        assert [p["puesto"] for p in pesos] == [1, 2, 3, 4, 5] and {p["publicacion_id"]: p.get("empate_con") for p in pesos} == {
            "800000": ["800002"], "800002": ["800000"], "800003": None, "800004": None, "800005": None}
        assert "puesto" in result["note"] and "puesto" not in result.get("awards", [{}])[0]
    assert all(p["puesto"] for p in result["largest_awards"])
    places: dict = {}
    for row in result["top_suppliers_by_currency"]:
        places.setdefault(row["moneda"], []).append(row["puesto"])
    assert all(p == list(range(1, len(p) + 1)) for p in places.values())
    database.execute("update adjudicaciones set precio_unitario = 899995 where publicacion_id = '800006'")             # equal to the last one listed, and not in the list
    database.commit()
    last = [p for p in call_tool("rupe_supplier_awards", {"rut": RUT})["largest"] if p["moneda"] == "UYU"][-1]
    assert {last["publicacion_id"], *last["empate_con"]} == {"800005", "800006"}


def test_equal_purchases_of_a_query(database):
    _many(database, 4)
    database.execute("update adjudicaciones set precio_unitario = 900000 where publicacion_id = '800002'")
    database.commit()
    query = "select publicacion_id, moneda, round(sum(monto_sin_impuestos)) as total from v_adjudicaciones where anio = 2025 group by publicacion_id, moneda"
    result = sql(query + " order by total desc")
    assert result["empates"] == [{"moneda": "UYU", "total": 900000.0, "publicaciones": ["800000", "800002"]}] and "cites them all" in result["note"]
    assert "empates" not in sql(query)


def test_a_cut_list_has_a_sentence_to_copy(database):
    _many(database, 25)
    supplier = call_tool("rupe_supplier_awards", {"rut": RUT, "limit": 3, "date_from": "2025-01-01", "date_to": "2025-12-31"})
    assert supplier["aviso_lista"] == "Hay 25 compras en total (24 en pesos, 1 en dólares); esta lista no es completa."
    assert {t["moneda"]: t.get("aviso_lista") for t in supplier["totals_all_years"]} == {"USD": None, "UYU": "Hay 24 compras en pesos (UYU); esta lista no es completa."}
    assert supplier["awards_total"] == 25 and supplier["awards_total_por_moneda"] == {"USD": 1, "UYU": 24} and "no es la cantidad de ninguna moneda" in supplier["awards_total_nota"]
    assert "aviso_lista" not in call_tool("rupe_supplier_awards", {"rut": RUT, "limit": 100})
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "limit": 1})
    assert buyer["aviso_lista"].startswith("Hay 2") and "aviso_proveedores" not in buyer
    seller = database.execute("select id from proveedores where nombre = 'FAKE IMPORTS INC'").fetchone()[0]
    database.execute("update adjudicaciones set proveedor_id = ? where publicacion_id = '800003'", (seller,))
    database.execute("update adjudicaciones set precio_unitario = 5e9 where publicacion_id = '800002'")
    database.commit()
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "limit": 1})
    assert buyer["aviso_proveedores"].startswith("En pesos (UYU), 2 empresas y organismos por ") and buyer["aviso_proveedores"].endswith(", sin impuestos y sin las líneas dudosas; esta lista no es completa.")
    search = call_tool("rupe_search_publications", {"buyer": "intendencia de prueba", "limit": 5})
    assert search["aviso_lista"] == f"Hay {search['total']} publicaciones en total; esta lista no es completa."
    assert core._partial_list(8742) == "Hay 8.742 compras; esta lista no es completa."


def test_companies_and_natural_persons_are_apart_in_one_sentence(database):
    """The total of both was given as that of the 1.409 companies."""
    _many(database, 5)
    seller = database.execute("select id from proveedores where nombre = 'FAKE IMPORTS INC'").fetchone()[0]
    database.execute("update adjudicaciones set proveedor_id = ? where publicacion_id = '800003'", (seller,))
    database.execute("update proveedores set posible_persona_fisica = 1 where id = ?", (seller,))
    database.commit()
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "date_from": "2025-01-01", "date_to": "2025-12-31"})
    pesos = next(p for p in buyer["proveedores_por_moneda"] if p["moneda"] == "UYU")
    assert (pesos["empresas"], pesos["total_empresas"], pesos["personas_fisicas"], pesos["total_personas_fisicas"]) == (1, 2699994.0, 1, 899997.0)
    assert pesos["frase"] == "En pesos (UYU), 1 empresa u organismo por 2.699.994 y 1 persona física por 899.997: 3.599.991 en total, sin impuestos." and pesos["lista_completa"]
    assert [(p["moneda"], p["proveedores"], p["total_sin_impuestos"]) for p in buyer["natural_persons"]] == [("UYU", 1, 899997.0)]
    assert "aviso_proveedores" not in buyer


def test_every_publication_comes_with_its_link(database):
    _many(database, 7)
    database.execute("update adjudicaciones set precio_unitario = 900000 where publicacion_id = '800002'")
    database.commit()
    supplier, buyer = call_tool("rupe_supplier_awards", {"rut": RUT}), call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})
    search = call_tool("rupe_search_publications", {"buyer": "intendencia de prueba", "clase": "resultado"})
    for row in (*supplier["awards"], *supplier["largest"], *buyer["largest"], *buyer["largest_awards"], *search["publications"]):
        day = "/".join(reversed(row["fecha"].split("-")))
        assert row["cita"] == f"publicación {row['publicacion_id']}, {day} ({row['source_url']})"
    assert next(p for p in supplier["largest"] if p["publicacion_id"] == "800000")["enlaces_empate"] == {"800002": "x"}
    assert next(p for p in search["publications"] if p["publicacion_id"] == "800001")["total_sin_impuestos_por_moneda"] == {"USD": 899999.0}
    assert call_tool("rupe_get_publication", {"publicacion_id": "800001"})["cita"] == "publicación 800001, 02/01/2025 (x)"
    named = sql("select moneda, sum(case when publicacion_id <> '800001' then monto_sin_impuestos end) as sin_800001 from v_adjudicaciones group by moneda")
    assert named["enlaces"] == {"800001": "x"} and "enlaces: " in named["note"]
    assert sql("select count(*) from v_adjudicaciones where publicacion_id = ?", params=["800001"])["enlaces"] == {"800001": "x"}
    assert sql("select group_concat(publicacion_id) as publicaciones from v_adjudicaciones where publicacion_id in ('800001', '800002')")["enlaces"] == {"800001": "x", "800002": "x"}
    assert sql("select id, '800002' as original_id, source_url from compras where id = '800001'")["enlaces"] == {"800002": "x"}
    assert sql("select id, null as source_url from compras where id = '800003' and anio = 2025")["enlaces"] == {"800003": "x"}
    assert "enlaces" not in sql("select publicacion_id, source_url from v_adjudicaciones where publicacion_id = '800001'")
    assert "enlaces" not in sql("select count(*) from v_adjudicaciones where anio = 2025")


def test_the_flagged_lines_of_each_year_are_counted_over_the_currencies(database):
    _many(database, 4)
    database.execute("update adjudicaciones set precio_unitario = 5e9 where publicacion_id in ('800001', '800002')")
    database.commit()
    flagged = {"anio": 2025, "lineas_dudosas": 2, "monto_sin_impuestos_por_moneda": {"USD": 5e9, "UYU": 5e9}}
    for result in (call_tool("rupe_supplier_awards", {"rut": RUT}), call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), sql(YEARS + " group by anio, moneda")):
        years = {y["anio"]: y for y in result["lineas_dudosas_por_anio"]}
        assert years[2025] == flagged and years[2026]["lineas_dudosas"] == 0
    assert "lineas_dudosas_por_anio" not in sql(YEARS + " and monto_dudoso = 0 group by anio, moneda")


def test_the_purchase_with_repeated_lines_says_so_in_every_list(database):
    _many(database, 2)
    database.execute("pragma foreign_keys = off")
    for table, column in (("compras", "id"), ("publicaciones", "id"), ("adjudicaciones", "publicacion_id")):
        database.execute(f"update {table} set {column} = 'i410825' where {column} = '800000'")
    database.commit()
    supplier, buyer = call_tool("rupe_supplier_awards", {"rut": RUT}), call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})
    for rows in (supplier["awards"], supplier["largest"], buyer["largest"], buyer["largest_awards"], call_tool("rupe_search_publications", {})["publications"]):
        assert [r["publicacion_id"] for r in rows if "aviso_lineas_repetidas" in r] == ["i410825"]
    assert "aviso_lineas_repetidas" in call_tool("rupe_get_publication", {"publicacion_id": "i410825"})
    assert list(sql("select publicacion_id from v_adjudicaciones")["avisos_por_publicacion"]) == ["i410825"]


@pytest.mark.parametrize("statement, hint", [
    ("select rut, proveedor_id from proveedores", "proveedor_id is the column id"), ("select p.proveedor_id from proveedores p", "proveedor_id is the column id"),
    ("select coalesce(objeto, rubro_principal) from compras", "rubro_principal_por_publicacion"), ("select rubro_principal from v_adjudicaciones", "descripcion"),
    ("select id, row_number() over (order by fecha) as puesto from compras where puesto <= 2", "outer query or CTE")])
def test_hints_for_columns_that_are_elsewhere(database, statement, hint):
    assert hint in sql(statement)["error"]["hint"]


def test_the_coverage_is_one_sentence_with_its_gap(database):
    """'2022-2025 completos' was written beside the gap of 2023."""
    database.execute("delete from recoleccion")
    database.execute("insert into recoleccion values ('llamados', '2026-04-01', '2026-06-10', '2026-07-01T00:00:00Z')")
    columns = [r[1] for r in database.execute("pragma table_info(ocds_archivos)")]
    required = [r[1] for r in database.execute("pragma table_info(ocds_archivos)") if r[3] and r[4] is None and r[1] not in ("anio", "tipo", "huecos")]
    assert "huecos" in columns
    for year, gaps in ((2022, None), (2023, '[["2023-10-10", "2023-10-31"]]'), (2024, "[]"), (2025, None)):
        database.execute(f"insert into ocds_archivos (anio, tipo, huecos{''.join(', ' + c for c in required)}) values (?, 'zip', ?{', ?' * len(required)})", (year, gaps, *[f"{c}{year}" for c in required]))
    database.commit()
    gap, partial = "2023: sin resultados del 10 al 31 de octubre (sus totales son un mínimo)", "2026 es parcial: solo compras con llamado publicado, hasta el 10 de junio"
    whole = f"Cobertura: 2022, 2024 y 2025 completos; {gap}; {partial}."
    assert call_tool("rupe_buyer_awards", {"buyer": "prueba"})["coverage"]["frase"] == whole
    assert call_tool("rupe_buyer_awards", {"buyer": "prueba", "date_from": "2023-01-01", "date_to": "2024-05-01"})["coverage"]["frase"] == f"Cobertura: 2024 completo; {gap}."
    count = "select count(*) from compras where "
    for where, sentence in (("fecha is not null", whole), ("anio = 2025", "Cobertura: 2025 completo."), ("anio = 2021", whole), ("anio >= 2025", f"Cobertura: 2025 completo; {partial}."), ("anio <> 2025", whole),
                            ("fecha between '2022-01-01' and '2024-12-31'", f"Cobertura: 2022 y 2024 completos; {gap}."), ("anio in (2023)", f"Cobertura: {gap}."), ("anio < 2024", f"Cobertura: 2022 completo; {gap}."),
                            ("fecha >= '2024-01-01' and fecha < '2025-01-01'", "Cobertura: 2024 completo."), ("fecha >= '2023-01-01' and fecha < '2024-06-01'", f"Cobertura: 2024 completo; {gap}."), ("anio > 2023 and anio <= 2025", "Cobertura: 2024 y 2025 completos.")):
        result = sql(count + where)
        assert result["cobertura"] == sentence, where
    assert sql("select count(*) from compras where anio >= 2024")["anios_parciales"] == [partial]
    assert sql(count + "fecha >= ?", params=["2025-06-01"])["cobertura"] == f"Cobertura: 2025 completo; {partial}."
    assert sql("select rut, sum(monto_sin_impuestos) from v_adjudicaciones group by rut")["cobertura"] == whole          # a total that names no year
    assert "cobertura" not in sql("select count(*) from proveedores") and "cobertura" not in sql("select publicacion_id from v_adjudicaciones")


@pytest.mark.parametrize("condition, params, years", [
    ("fecha >= '2026-01-01' and fecha < '2026-03-01'", None, {2026}), ("proveedor_id = 2024", None, {2023, 2024, 2025, 2026}), ("anio = 2024 and fecha >= '2024-07-01'", None, {2024}),
    ("not anio = 2024", None, {2023, 2024, 2025, 2026}), ("anio not in (2024)", None, {2023, 2024, 2025, 2026}), ("descripcion like '%2024%'", None, {2023, 2024, 2025, 2026}),
    ("rut = ? and anio = ?", ["219999990016", 2025], {2025}), ("anio = :y", {"y": 2025}, {2025}), ("fecha between ? and ?", ["2024-02-01", "2025-02-01"], {2024, 2025}),
    ("substr(fecha, 1, 4) = '2026'", None, {2026}), ("fecha like '2025%'", None, {2025}), ("numero = '1/2025'", None, {2023, 2024, 2025, 2026}), ("anio in (2024, 2025) group by rut having count(distinct anio) > 1", None, {2024, 2025}),
    ("1 = 1 and sum(case when anio = 2024 then 1 end) > 0", None, {2023, 2024, 2025, 2026})])
def test_the_years_that_a_query_takes_in(condition, params, years):
    asked = core._in_query(f"select count(*) from v_adjudicaciones where {condition}", params)
    assert {y for y in range(2023, 2027) if asked(y)} == years


def test_no_tie_where_the_rows_are_no_ranking(database):
    _many(database, 4)
    database.execute("update adjudicaciones set precio_unitario = 900000 where publicacion_id = '800003'")
    database.commit()
    query = "select publicacion_id, moneda, count(*) as total_lineas, {0} as total from v_adjudicaciones where anio = 2025 group by publicacion_id, moneda order by {1} desc"
    amount = "round(sum(monto_sin_impuestos), 2)"
    assert sql(query.format(amount, amount))["empates"][0]["publicaciones"] == ["800000", "800003"]
    assert "empates" not in sql(query.format(amount, "fecha"))


@pytest.mark.parametrize("tail", ["and monto_dudoso = ?", "and not monto_dudoso and 0 = ?"])
def test_flagged_lines_are_not_counted_where_a_filter_takes_them_out(database, tail):
    _many(database, 2)
    assert "lineas_dudosas_por_anio" not in sql(f"{YEARS} {tail} group by anio, moneda", params=[0])
    assert "lineas_dudosas_por_anio" not in sql("select anio, moneda, sum(case when inciso_norm = 'X' then monto_sin_impuestos end) as t from v_adjudicaciones group by anio, moneda")
    assert "lineas_dudosas_por_anio" in sql("select anio, moneda, sum(case when monto_dudoso = 0 then monto_sin_impuestos end) as t from v_adjudicaciones group by anio, moneda")


def test_the_largest_awards_are_in_the_order_of_their_place(database):
    _many(database, 4)
    database.execute("update adjudicaciones set precio_unitario = 5e9 where publicacion_id = '800003'")
    database.commit()
    awards = [a for a in call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["largest_awards"] if a["moneda"] == "UYU"]
    assert awards[0]["publicacion_id"] == "800003" and "puesto" not in awards[0]          # first by the flagged amount, which gives no place
    places = [a["puesto"] for a in awards[1:]]
    assert places == sorted(places)
