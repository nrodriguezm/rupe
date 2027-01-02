"""RUPE_MASK: on by default; with 0, nothing is withheld in the copy nor in the tools. Invented data."""
import json
import os
import subprocess
import sys

import pytest

from rupe import settings
from rupe.jobs import publish, suppliers
from rupe.tools import call_tool, core, mcp_server, privacy
from tests.local.test_security import CI_TEXT, COMPANY_RUT, PERSON_RUT, _every_tool, fresh_caches, request, sole_proprietor, sql  # noqa: F401

NAME, REGISTERED, REGISTERED_RUT = "GOMEZ INEXISTENTE PEDRO", "LOPEZ IRREAL ANA", "219999990057"
WITHHELD = ("hidden", "never given", "not given", "may be a natural", "possible natural person", "do not list them by name", "natural persons apart", privacy.MASK)
CALL = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "rupe_sql_query", "arguments": {"sql": f"select rut, 'C.I. {CI_TEXT}' as x from proveedores where rut = '{PERSON_RUT}'"}}}


@pytest.fixture(params=["full", "copy"])
def unmasked(request, database, sole_proprietor, tmp_path, monkeypatch):  # noqa: F811
    """The masking off, over the whole database and over the copy made with it off."""
    database.execute("update rupe_registro set localidad = 'VILLA FICTICIA' where rut = ?", (PERSON_RUT,))
    database.commit()
    monkeypatch.setattr(settings, "MASK", False)
    if request.param == "copy":
        report = publish.publish(settings.DB_PATH, tmp_path / "public" / "rupe.db")
        assert (report["masking"], report["masked_values"], report["hidden_ruts"], report["hidden_rut_rows"]) == (False, 0, 0, {})
        monkeypatch.setattr(settings, "DB_PATH", tmp_path / "public" / "rupe.db")
    return sole_proprietor


@pytest.mark.parametrize("value, masked", [(None, True), ("1", True), ("", True), ("false", True), ("00", True), ("0", False), (" 0 ", False)])
def test_only_zero_turns_it_off(value, masked):
    env = {k: v for k, v in os.environ.items() if k != "RUPE_MASK"} | ({} if value is None else {"RUPE_MASK": value})
    out = subprocess.run([sys.executable, "-c", "from rupe import settings; from rupe.tools import core, mcp_server as m; print(settings.MASK, m.http_options().mask_ci, 'individuals are grouped' in str(core.tool_specs()))"],
                         env=env, capture_output=True, text=True, check=True).stdout.split()
    assert out == [str(masked)] * 3


def test_the_copy_is_as_the_full_database(database, sole_proprietor, tmp_path, monkeypatch):  # noqa: F811
    database.execute("update adjudicaciones set caracteristicas = ? where orden = 1", (f"cédula {CI_TEXT}",))
    database.execute("update rupe_registro set localidad = 'VILLA FICTICIA'")
    database.commit()
    monkeypatch.setattr(settings, "MASK", False)
    full, target = settings.DB_PATH, tmp_path / "public" / "rupe.db"
    tables = ("proveedores", "proveedor_nombres", "rupe_registro", "adjudicaciones", "ocds_adjudicaciones", "participantes", "adjuntos", "compras", "items_llamado")

    def contents():             # apart from the documents, which only the copy has: test_personal_documents.py
        results = {t: sql(f"select * from {t}") for t in tables}
        return {t: [[v for c, v in zip(r["columns"], row) if not c.startswith("documento_")] for row in r["rows"]] for t, r in results.items()}

    before = contents()
    publish.publish(full, target)
    monkeypatch.setattr(settings, "DB_PATH", target)
    assert contents() == before
    assert core.is_public_copy() and core.is_unmasked_copy() and not core.masking()
    for table in core.PUBLIC_FTS:
        assert sql(f"select count(*) from {table} where {table} match 'ferreteria'")["rows"] != [[0]]
    for table in core.INTERNAL_TABLES:           # not a question of masking
        assert "error" in sql(f"select * from {table}")
    assert b"documentos_personales" not in target.read_bytes()


def test_the_tools_withhold_nothing(unmasked):
    results = _every_tool(unmasked)
    schema, found, by_id, by_name, _, buyer, _, publication, _ = results
    assert found["suppliers"][0]["rut"] == by_id["supplier"]["rut"] == by_name["supplier"]["rut"] == PERSON_RUT and found["suppliers"][0]["rut_valido"] is not None
    assert found["suppliers"][0]["posible_persona_fisica"] == 1                                    # the flag stays
    for rows, name in ((publication["awards"], "proveedor"), (publication["suppliers"], "proveedor"), (publication["participants"], "nombre")):
        assert PERSON_RUT in [r["rut"] for r in rows if r[name] == NAME], name
    top = [r for r in buyer["top_suppliers_by_currency"] if r["proveedor"] == NAME]
    assert top and all(r["rut"] == PERSON_RUT and r["posible_persona_fisica"] == 1 and r["puesto"] for r in top)
    assert buyer["natural_persons"] and sum(buyer["suppliers_total_by_currency"].values()) == sum(p["empresas"] + p["personas_fisicas"] for p in buyer["proveedores_por_moneda"])
    assert all(p["lista_completa"] for p in buyer["proveedores_por_moneda"])
    few = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "limit": 1})
    assert not all(p["lista_completa"] for p in few["proveedores_por_moneda"]) and "natural persons among them" in few["note"] and "do not add it again" in buyer["note"]
    assert len(schema["notes"]) == len(core._NOTES) and "names and RUTs are given" in " ".join(schema["notes"])
    for result in [*results, few]:
        text = json.dumps(result, ensure_ascii=False)
        assert [w for w in WITHHELD if w in text and not (w == "may be a natural" and "whether it may be a natural person" in text)] == []


def test_the_register_and_the_queries(unmasked):
    found = call_tool("rupe_find_supplier", {"text": REGISTERED_RUT})
    assert found["rut_en_registro"] is True and found["registro"]["rut"] == REGISTERED_RUT
    assert call_tool("rupe_supplier_awards", {"name": "lopez irreal"})["supplier"]["rut"] == REGISTERED_RUT
    assert call_tool("rupe_supplier_awards", {"rut": PERSON_RUT})["supplier"]["nombre"] == NAME
    assert sql(f"select localidad from rupe_registro where rut = '{PERSON_RUT}'")["rows"] == [["VILLA FICTICIA"]]
    without = sql(f"select 1 from v_adjudicaciones where rut = '{PERSON_RUT}' and anio = 1999")
    assert [r["nombre"] for r in without["ruts_sin_filas"]] == [NAME]
    assert "hidden" not in without["note"]
    unknown = "219999990099"
    messages = [sql(f"select 1 from proveedores where rut = '{unknown}'")["note"], call_tool("rupe_find_supplier", {"text": unknown})["hint"]]
    assert all("nothing is hidden" in m and "may be hidden" not in m and "natural person" not in m for m in messages)
    error = call_tool("rupe_supplier_awards", {"rut": unknown})["error"]
    assert error["type"] == "not_found" and "hidden" not in json.dumps(error)
    each = sql("select publicacion_id, max(proveedor) as proveedor, sum(monto_sin_impuestos) as t from v_adjudicaciones group by publicacion_id")["proveedores_por_publicacion"]
    assert PERSON_RUT in [r["rut"] for r in each if r["proveedor"] == NAME] and "(personas físicas)" not in [r["proveedor"] for r in each]


def test_a_masked_copy_says_so_whatever_the_setting(database, sole_proprietor, tmp_path, monkeypatch):  # noqa: F811
    """A server with the masking off, before the next publish."""
    publish.publish(settings.DB_PATH, tmp_path / "public" / "rupe.db")
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "public" / "rupe.db")
    monkeypatch.setattr(settings, "MASK", False)
    assert core.masking() and "never given" in call_tool("rupe_supplier_awards", {"proveedor_id": sole_proprietor})["note"]
    conn = core.sqlite3.connect(settings.DB_PATH)                     # a copy made before the setting existed
    conn.execute("alter table copia_publica drop column enmascarada")
    conn.commit()
    conn.close()
    assert core.masking() and not core.is_unmasked_copy()


def test_the_server(database, sole_proprietor, tmp_path, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setattr(settings, "MASK", False)
    assert "not_published" in request(mcp_server.http_app("127.0.0.1"), body=CALL)[1]           # never the full database
    publish.publish(settings.DB_PATH, tmp_path / "public.db")
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "public.db")
    text = request(mcp_server.http_app("127.0.0.1"), body=CALL)[1]
    assert PERSON_RUT in text and CI_TEXT in text
    assert request(mcp_server.http_app("127.0.0.1", token="t" * 32), body=CALL)[0] == 401
    monkeypatch.setenv("RUPE_MASK_CI", "1")
    assert not mcp_server.stdio_options().mask_ci
    # the default server refuses such a copy
    monkeypatch.setattr(settings, "MASK", True)
    text = request(mcp_server.http_app("127.0.0.1"), body=CALL)[1]
    assert "not_published" in text and PERSON_RUT not in text
    assert mcp_server.run(http="127.0.0.1:1") == 2 and "RUPE_MASK=0" in capsys.readouterr().err
    with pytest.raises(core.ToolError, match="masking off"):
        privacy.known_ci_digits()


def test_masking_again_after_it_was_off(database, sole_proprietor, tmp_path, monkeypatch):  # noqa: F811
    target = tmp_path / "public" / "rupe.db"
    monkeypatch.setattr(settings, "MASK", False)
    publish.publish(settings.DB_PATH, target)
    assert PERSON_RUT.encode() in target.read_bytes()
    monkeypatch.setattr(settings, "MASK", True)
    assert publish.publish(settings.DB_PATH, target)["masking"] is True
    assert PERSON_RUT.encode() not in target.read_bytes()
