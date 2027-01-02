import json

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
    assert sql("select * from nada")["error"]["hint"].startswith("call rupe_describe_schema")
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
    assert "does not mean" in call_tool("rupe_search_publications", {})["note"]
    for rows in (call_tool("rupe_supplier_awards", {"rut": "219999990016"})["awards"], call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["largest_awards"],
                 [call_tool("rupe_get_publication", {"publicacion_id": i}) for i in ("900001", "i900003")]):
        assert {row["publicacion_id"]: "numero_nota" in row for row in rows} == {"900001": True, "i900003": False}
    assert "sin número" in sql("select id, numero from compras")["note"] and "note" not in sql("select id, numero from compras where numero is not null")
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
                                 "publicaciones_sin_dudosas": 0, "total_sin_impuestos_sin_dudosas": None}]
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
