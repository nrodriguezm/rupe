"""Attempts to read more than the public tables, to take C.I. numbers out, and to exhaust the server. All must fail. Invented data."""
import json
import os
import re
import sqlite3
import threading
import time

import anyio
import pytest

from rupe import cli, db, settings
from rupe.jobs import publish, suppliers
from rupe.tools import call_tool, core, mcp_server, privacy
from rupe.transforms.documentos import ci_valida

CI, CI_TEXT = "99999999", "1.234.567-8"


@pytest.fixture(autouse=True)
def fresh_caches():
    core._schema_cache.clear()
    privacy._known.update(at=0.0, path=None, digits=frozenset())


def sql(statement, **more):
    return call_tool("rupe_sql_query", {"sql": statement, **more})


def refused(result):
    return result.get("error", {}).get("type") in ("not_allowed", "sqlite_error") and "rows" not in result


@pytest.fixture
def copy(database, tmp_path, monkeypatch):
    """The served copy, made from a database with C.I. numbers in its texts, set as the default database."""
    database.execute("update adjudicaciones set descripcion = 'SERVICIO DE PEREZ INEXISTENTE, doc 9.999.999-9' where orden = 1")
    database.execute("update adjudicaciones set caracteristicas = 'cédula de identidad número 987.654-3' where orden = 2")
    database.execute("update proveedor_nombres set nombre = 'PEREZ c.i. 99999999' where nombre like 'PEREZ%'")
    suppliers.build(database)
    database.execute("update publicaciones_fts set items = 'titular 99999999'")
    database.commit()
    target = tmp_path / "public" / "rupe.db"
    publish.publish(settings.DB_PATH, target)
    monkeypatch.setattr(settings, "DB_PATH", target)
    return target


# ---------------------------------------------------------------- what can be read

def test_every_table_is_declared_public_or_internal(database):
    found = {(t, n) for t, n in database.execute("select type, name from sqlite_master where type in ('table', 'view') and name not like 'sqlite_%'")
             if not core.is_index_table(n)}
    assert {n for t, n in found if t == "view"} == core.PUBLIC_VIEWS
    assert {n for t, n in found if t == "table"} == core.PUBLIC_TABLES | core.INTERNAL_TABLES


@pytest.mark.parametrize("table", ["documentos_personales", "raw_files", "raw_items", "pipeline_runs", "sqlite_master", "sqlite_schema", "sqlite_temp_master",
                                   "main.sqlite_master", "sqlite_dbpage", "dbstat", "sqlite_stmt", "pragma_table_list", "pragma_table_info('compras')",
                                   "pragma_function_list", "compras_fts_content", "compras_fts_data", "publicaciones_fts_content", '"COMPRAS_FTS_docsize"',
                                   "[compras_fts_idx]", "`compras_fts_config`"])
@pytest.mark.parametrize("shape", ["select * from {}", "select count(*) from {}", "with x as (select * from {}) select 1 from x",
                                   "select (select count(*) from {}) from compras", "select id from compras where exists (select 1 from {})"])
def test_only_public_tables_are_readable(database, table, shape):
    assert refused(sql(shape.format(table)))


def test_writing_and_unknown_tables_are_refused(database):
    database.execute("create table sin_clasificar (x)")
    database.commit()
    for statement in ("select count(*) from sin_clasificar", "select rowid from raw_files", "select 1 from copia_publica", "select count(*) from fts5vocab",
                      "insert into compras (id) values ('x')", "create temp table t (x)", "attach ':memory:' as x", "savepoint x", "delete from compras",
                      "select load_extension('x')"):
        assert "error" in sql(statement), statement


@pytest.mark.parametrize("pragma", ["compile_options", "function_list", "table_list", "database_list", "table_info(documentos_personales)", "table_info(sqlite_master)",
                                    "table_xinfo(raw_files)", "table_info(compras_fts_content)", "index_list(raw_files)", "query_only = off", "writable_schema = on"])
def test_pragmas(database, pragma):
    assert refused(sql(f"pragma {pragma}"))


def test_errors_do_not_name_internal_columns(database):
    assert "sha256" not in json.dumps(sql("select nada from raw_files"))


def test_public_reading_still_works(database):
    for name in core.PUBLIC_TABLES | core.PUBLIC_VIEWS | set(core.PUBLIC_FTS):
        assert "error" not in sql(f"select * from {name} limit 1"), name
    assert sql("pragma table_info(compras)")["row_count"] > 10
    assert sql("select c.id from compras_fts join compras c on c.pid = compras_fts.rowid where compras_fts match 'ambulancia*'")["rows"] == [["900002"]]
    assert sql("with recursive n(i) as (select 1 union all select i + 1 from n where i < 3) select count(*), max(i) from n")["rows"] == [[3, 3]]
    assert sql("with c as materialized (select id from compras) select count(*) from c")["rows"] == [[3]]
    assert sql("select value from json_each('[1,2]')")["rows"] == [[1], [2]]
    assert "sqlite_compileoption_used" in str(core._DENIED_FUNCTIONS) and refused(sql("select sqlite_compileoption_used('ENABLE_DBPAGE_VTAB')"))


# ---------------------------------------------------------------- the served copy

def test_the_copy_holds_no_personal_number(copy):
    data = copy.read_bytes()
    for number in (CI, CI_TEXT, "9.999.999", "987.654"):
        assert number.encode() not in data
    assert b"documentos_personales" not in data and b"raw_files" not in data and b"pipeline_runs" not in data
    assert core.is_public_copy() and [p.name for p in copy.parent.iterdir()] == ["rupe.db"]


@pytest.mark.parametrize("expression", ["cast(replace(replace(descripcion, '.', ''), '-', '') as integer)", "hex(descripcion)", "substr(descripcion, -11, 5)",
                                        "unicode(substr(descripcion, -11))", "instr(descripcion, '9.999')", "descripcion like '%999%'", "group_concat(descripcion, '9')"])
def test_sql_expressions_find_no_number_in_the_copy(copy, expression):
    out = json.dumps(sql(f"select {expression} as v from adjudicaciones where orden = 1")["rows"])
    found = bytes.fromhex("".join(re.findall(r'"([0-9A-F]{20,})"', out))).decode()
    assert "9999999" not in out and "999" not in found and "[1]" not in out.replace(" ", "") and "9.999" not in out


def test_the_index_of_the_copy_has_no_number(copy):
    for table in core.PUBLIC_FTS:
        assert sql(f"select count(*) from {table} where {table} match '{CI}'")["rows"] == [[0]]
    assert sql("select count(*) from publicaciones_fts where publicaciones_fts match 'titular'")["rows"] != [[0]]


def test_the_copy_is_made_out_of_sight_and_keeps_every_supplier(database, tmp_path, monkeypatch):
    database.executemany("insert into documentos_personales (tipo_doc, numero) values (?, ?)", [("GENERICO", "77777777"), ("CI", "66666666")])
    database.executemany("insert into proveedores (tipo_doc, doc, nombre) values ('EMPRESA_EXTRANJERA', ?, 'FAKE INC')", [("77777777",), ("6-66.66-666",)])
    database.execute("insert into adjuntos (publicacion_id, tipo, url, nombre) values ('900001', 'pliego', '/x/cv_77777777.pdf', 'cv 77777777')")
    database.commit()
    target, seen, redact = tmp_path / "public" / "rupe.db", [], publish._redact

    def look(conn, *numbers):
        seen.append([p.name for p in target.parent.iterdir()])
        return redact(conn, *numbers)

    monkeypatch.setattr(publish, "_redact", look)
    publish.publish(settings.DB_PATH, target)
    assert seen == [[]] and not (settings.DB_PATH.parent / ".publish").exists() and b"77777777" not in target.read_bytes()
    assert b"6-66.66-666" not in target.read_bytes()
    before = database.execute("select count(*) from proveedores").fetchone()[0]
    assert sqlite3.connect(target).execute("select count(*) from proveedores").fetchone()[0] == before


def test_tools_work_on_the_copy(copy):
    for name, arguments in (("rupe_describe_schema", {}), ("rupe_find_supplier", {"text": "ferreteria"}), ("rupe_supplier_awards", {"rut": "219999990016"}),
                            ("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), ("rupe_search_publications", {"query": "ferretería"}),
                            ("rupe_get_publication", {"publicacion_id": "900001"}), ("rupe_sql_query", {"sql": "select * from v_adjudicaciones"})):
        assert "error" not in call_tool(name, arguments), name


PERSON_RUT, COMPANY_RUT = "219999990032", "219999990016"


@pytest.fixture
def sole_proprietor(database):
    """A possible natural person with a RUT: wins, bids, is in the register, and has the number written in two texts."""
    person = database.execute("insert into proveedores (tipo_doc, doc, rut, rut_valido, nombre, posible_persona_fisica) values ('RUT', ?, ?, 1, 'x', 1) returning id",
                              (PERSON_RUT, PERSON_RUT)).fetchone()[0]
    name = "GOMEZ INEXISTENTE PEDRO"
    database.execute("update adjudicaciones set proveedor_id = ?, proveedor_rut = ?, proveedor_nombre = ?, descripcion = 'SERVICIO DE 21.999999.0032' "
                     "where orden = (select max(orden) from adjudicaciones)", (person, PERSON_RUT, name))
    database.execute("insert into participantes values ('900001', ?, ?)", (person, name))
    database.executemany("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, estado) "
                         "values ('URUGUAY', 'RUT', ?, ?, ?, ?, ?, 'ACTIVO')",
                         [(PERSON_RUT, PERSON_RUT, name, name, 1), ("219999990057", "219999990057", "LOPEZ IRREAL ANA", "LOPEZ IRREAL ANA", 1),
                          (COMPANY_RUT, COMPANY_RUT, "FERRETERIA INVENTADA S A", "FERRETERIA INVENTADA S A", 1)])
    suppliers.build(database)
    database.execute("update compras set articulos = 'TALLER, RUT 219999990032' where id = '900001'")
    database.commit()
    assert database.execute("select posible_persona_fisica, rut from proveedores where id = ?", (person,)).fetchone()[:] == (1, PERSON_RUT)
    return person


def _every_tool(person):
    return [call_tool(name, arguments) for name, arguments in (
        ("rupe_describe_schema", {}), ("rupe_find_supplier", {"text": "gomez inexistente"}), ("rupe_supplier_awards", {"proveedor_id": person}),
        ("rupe_supplier_awards", {"name": "gomez inexistente"}), ("rupe_supplier_awards", {"name": "inexistente"}), ("rupe_buyer_awards", {"buyer": "intendencia de prueba"}),
        ("rupe_search_publications", {}), ("rupe_get_publication", {"publicacion_id": "900001"}), ("rupe_get_publication", {"publicacion_id": "i900003"}))]


def test_no_tool_gives_the_rut_of_a_possible_person(database, sole_proprietor):
    """From the whole database too, where only rupe_sql_query could read it."""
    database.execute("update compras set articulos = null")
    database.execute("update adjudicaciones set descripcion = 'SERVICIO'")
    database.commit()
    results = _every_tool(sole_proprietor)
    assert PERSON_RUT not in json.dumps(results) and COMPANY_RUT in json.dumps(results)
    assert results[1]["suppliers"][0]["nombre"] == "GOMEZ INEXISTENTE PEDRO" and results[1]["suppliers"][0]["rut"] is None       # the name stays
    assert results[2]["totals"] and "natural person" in results[2]["note"]
    assert {"nombre": "GOMEZ INEXISTENTE PEDRO", "rut": None, "tipo_doc": "RUT"} in results[7]["participants"]
    assert "GOMEZ INEXISTENTE PEDRO" in [a["proveedor"] for a in results[7]["awards"]] and "rut null" in results[7]["note"]


def test_the_copy_holds_no_rut_of_a_possible_person(database, sole_proprietor, tmp_path, monkeypatch):
    before = sql("select * from v_cobertura_rupe")["rows"]
    report = publish.publish(settings.DB_PATH, tmp_path / "public" / "rupe.db")
    assert report["hidden_ruts"] == 2 and report["hidden_rut_rows"]["rupe_registro"] == 2 and report["hidden_rut_rows"]["proveedores"] == 1
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "public" / "rupe.db")
    data = settings.DB_PATH.read_bytes()
    for number in (PERSON_RUT, "21.999999.0032", "219999990057"):
        assert number.encode() not in data
    assert COMPANY_RUT.encode() in data and "GOMEZ INEXISTENTE PEDRO".encode() in data
    assert PERSON_RUT not in json.dumps(_every_tool(sole_proprietor))
    for table, rut, flag in (("proveedores", "rut", ""), ("rupe_registro", "rut", ""), ("v_adjudicaciones", "rut", ""),
                             ("v_lineas l join proveedores p on p.id = l.proveedor_id", "proveedor_rut", "p.")):
        assert sql(f"select count({rut}), count(*) > 0 from {table} where {flag}posible_persona_fisica = 1")["rows"] == [[0, 1]], table
    # a RUT that the awards show to be a company's keeps its row of the register
    assert sql(f"select posible_persona_fisica from rupe_registro where rut = '{COMPANY_RUT}'")["rows"] == [[0]]
    assert sql("select * from v_cobertura_rupe")["rows"] == before
    for arguments in ({"text": PERSON_RUT}, {"text": "21 999999 0032"}):
        assert "hidden" in call_tool("rupe_find_supplier", arguments)["hint"]
    error = call_tool("rupe_supplier_awards", {"rut": PERSON_RUT})["error"]
    assert error["type"] == "not_found" and "hidden" in error["message"] and "name" in error["hint"]
    for statement, params in ((f"select 1 from rupe_registro where rut = '{PERSON_RUT}'", None), ("select 1 from rupe_registro where rut = ?", [PERSON_RUT])):
        assert "natural person" in sql(statement, **({"params": params} if params else {}))["note"]
    # in a list with others, only the unknown one is named; a known RUT without rows is given as known
    listed = sql("select rut, count(*) from v_adjudicaciones where rut in (select value from json_each(?)) group by rut", params=[json.dumps([COMPANY_RUT, PERSON_RUT])])
    assert listed["row_count"] == 1 and PERSON_RUT in listed["note"] and COMPANY_RUT not in listed["note"]
    monkeypatch.undo()        # the whole database says of a possible person the same as the copy
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "rupe.db")
    whole = sql(f"select 1 from v_adjudicaciones where rut = '{PERSON_RUT}' and anio = 1999")
    assert "ruts_sin_filas" not in whole and "may be hidden" in whole["note"]
    known = sql(f"select 1 from v_adjudicaciones where rut = '{COMPANY_RUT}' and anio = 1999")
    assert [r["rut"] for r in known["ruts_sin_filas"]] == [COMPANY_RUT] and "hidden: " not in known["note"]


def test_one_noisy_spelling_does_not_make_a_company(database, sole_proprietor):
    database.execute("insert into participantes values ('i900003', ?, 'GOMEZ INEXISTENTE PEDRO SERVICIOS SA')", (sole_proprietor,))
    database.execute("update rupe_registro set posible_persona_fisica = 0")          # loaded under an older rule
    nameless = database.execute("insert into proveedores (tipo_doc, doc, rut, rut_valido) values ('RUT', '219999990099', '219999990099', 1) returning id").fetchone()[0]
    database.execute("insert into participantes values ('i900003', ?, null)", (nameless,))
    database.execute("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica) "
                     "values ('URUGUAY', 'RUT', '219999990107', '219999990107', 'INVENTADA SA', 'INVENTADA SA', 0)")
    company = database.execute("insert into proveedores (tipo_doc, doc, rut, rut_valido) values ('RUT', '219999990107', '219999990107', 1) returning id").fetchone()[0]
    database.execute("insert into participantes values ('i900003', ?, null)", (company,))
    suppliers.build(database)
    assert [database.execute("select posible_persona_fisica from proveedores where id = ?", (i,)).fetchone()[0] for i in (nameless, company)] == [1, 0]
    assert database.execute("select posible_persona_fisica from proveedores where id = ?", (sole_proprietor,)).fetchone()[0] == 1
    assert database.execute("select group_concat(posible_persona_fisica, '') from (select * from rupe_registro order by rut)").fetchone()[0] == "0110"


def test_other_personal_numbers_leave_the_copy(database, sole_proprietor, tmp_path, monkeypatch):
    """A 'RUT' of another length, documents that are not a C.I., a RUT without its first zero, C.I. numbers in addresses, the locality, and the files' lines."""
    database.executemany("insert into documentos_personales (tipo_doc, numero) values (?, ?)", [("PASAPORTE", "AB-123456"), ("NIE", "700000000017"), ("GENERICO", COMPANY_RUT)])
    database.execute("insert into proveedores (tipo_doc, doc, nombre, posible_persona_fisica) values ('RUT', '2134567899', 'ROJAS INEXISTENTE EVA', 1)")
    database.execute("insert into participantes values ('i900003', last_insert_rowid(), 'ROJAS INEXISTENTE EVA')")       # else `suppliers.build` drops it
    database.execute("insert into proveedores (tipo_doc, doc, nombre) values ('EMPRESA_EXTRANJERA', 'AB 123456', 'FAKE INC')")
    database.execute("insert into participantes values ('i900003', last_insert_rowid(), 'FAKE INC')")
    database.execute("insert into proveedores (tipo_doc, doc, nombre) values ('TESORERIA', 'FAKE-AB-123456', 'FAKE LLC')")
    database.execute("insert into participantes values ('i900003', last_insert_rowid(), 'FAKE LLC')")
    database.execute("insert into adjuntos (publicacion_id, tipo, url, nombre) values ('900001', 'otro', '/Pliegos/RUT%20219999990032.pdf', 'pasaporte%20AB123456.pdf')")
    for kind, doc in (("EMPRESA_EXTRANJERA", "20-55555555-3"), ("TESORERIA", "1-99999999-0"), ("RUT", "3134567899"), ("EMPRESA_EXTRANJERA", "30-55555555-3")):
        database.execute("insert into proveedores (tipo_doc, doc, nombre) values (?, ?, 'OTRA INEXISTENTE SA')", (kind, doc))
        database.execute("insert into participantes values ('i900003', last_insert_rowid(), ?)", (None if kind == "RUT" else "OTRA INEXISTENTE SA",))
    zero, text = "012345670014", "PASAPORTE AB123456 O AB 123456, DOC_AB_123456.PDF, 2134567899, NIE 700000000017, RUT 12345670014 Y 21/999999/0032, rut_21_999999_0032.pdf, EMPRESA 219999990016"
    database.execute("insert into rupe_registro (pais, tipo_doc, identificacion, rut, denominacion, denominacion_norm, posible_persona_fisica, localidad) "
                     "values ('URUGUAY', 'RUT', ?, ?, 'DIAZ INEXISTENTE LUZ', 'DIAZ INEXISTENTE LUZ', 1, 'VILLA FICTICIA')", (zero, zero))
    database.execute("insert into ocds_resultados (publicacion_id, release_id, archivo_anio, paquete, fecha, anio, estado, n_items) values ('900088', 'r', 2024, 'p', '2024-03-01', 2024, 'adjudicada', 1)")
    database.execute("insert into ocds_adjudicaciones (publicacion_id, orden, descripcion, proveedor_id, proveedor_rut, proveedor_nombre, cantidad, monto_sin_impuestos, moneda) "
                     "values ('900088', 1, ?, ?, ?, 'GOMEZ INEXISTENTE PEDRO', 1, 10, 'UYU')", (text, sole_proprietor, PERSON_RUT))
    database.execute("insert into adjuntos (publicacion_id, tipo, url, nombre) values ('900001', 'pliego', '/Pliegos/ci 1.234.567-8/x_1234567.pdf', 'x_1234567.pdf')")
    database.execute("update rupe_registro set localidad = 'PUEBLO IMAGINARIO' where rut = ?", (COMPANY_RUT,))
    nameless = database.execute("insert into proveedores (tipo_doc, doc, rut, rut_valido) values ('RUT', ?, ?, 1) returning id", (zero, zero)).fetchone()[0]
    database.execute("insert into ocds_adjudicaciones (publicacion_id, orden, proveedor_id, proveedor_rut) values ('900088', 2, ?, ?), ('900088', 3, null, null)", (nameless, zero))
    suppliers.build(database)
    database.execute("update publicaciones_fts set items = ?", (text,))
    database.commit()
    full = call_tool("rupe_get_publication", {"publicacion_id": "900088"})
    assert [a["rut"] for a in full["awards"]] == [None] * 3 and full["awards"][0]["proveedor"] == "GOMEZ INEXISTENTE PEDRO"
    assert full["oferentes_conocidos"] is False                      # of a yearly file, without an i
    for tool, arguments in (("rupe_find_supplier", {"text": PERSON_RUT}), ("rupe_supplier_awards", {"rut": PERSON_RUT}), ("rupe_supplier_awards", {"proveedor_id": nameless})):
        found = call_tool(tool, arguments)
        assert (found.get("supplier") or found["suppliers"][0])["rut"] is None
    target = tmp_path / "public" / "rupe.db"
    publish.publish(settings.DB_PATH, target)
    data = target.read_bytes()
    assert b"30-55555555-3" in data                                  # the CUIT of a company
    assert b"PUEBLO IMAGINARIO" in data                              # of a company
    for number in ("AB123456", "AB 123456", "AB_123456", "700000000017", "2134567899", "12345670014", "21/999999/0032", "21_999999_0032", "FAKE-AB-123456", "20-55555555-3", "1-99999999-0", "3134567899", PERSON_RUT, "1.234.567-8", "VILLA FICTICIA"):
        assert number.encode() not in data, number
    monkeypatch.setattr(settings, "DB_PATH", target)
    for table in core.PUBLIC_FTS:
        found = [sql(f"select count(*) from {table} where {table} match ?", params=[word])["rows"][0][0] for word in ("empresa", COMPANY_RUT, "700000000017", "12345670014")]
        assert found[0] and found[1] and found[2:] == [0, 0], table
    assert sql("select url, nombre from adjuntos where tipo = 'pliego'")["rows"] == [[f"/Pliegos/C.I. {privacy.MASK}/x_1234567.pdf", "x_1234567.pdf"]]
    assert sql("select count(*) from ocds_adjudicaciones where proveedor_rut is null")["rows"] == [[3]]
    assert "hidden" in call_tool("rupe_supplier_awards", {"name": PERSON_RUT})["error"]["message"]


def test_publish_command_and_failures(database, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_DB_PATH", tmp_path / "p" / "rupe.db")
    assert cli.main(["publish"]) == 0 and cli.main(["publish"]) == 0          # also over an older copy
    with pytest.raises(SystemExit, match="cannot replace"):
        publish.publish(settings.DB_PATH, settings.DB_PATH)
    before = settings.PUBLIC_DB_PATH.read_bytes()
    database.execute("create table nueva (x text)")
    database.commit()
    with pytest.raises(SystemExit, match="neither public nor internal: nueva|nueva"):
        publish.publish(settings.DB_PATH, settings.PUBLIC_DB_PATH)
    assert settings.PUBLIC_DB_PATH.read_bytes() == before and len(list(settings.PUBLIC_DB_PATH.parent.iterdir())) == 1


# ---------------------------------------------------------------- masking

@pytest.mark.parametrize("text", ["c.i. 1234567-8", "ci 12345678", "cédula de identidad nro 1234567-8", "Cédula De Identidad 1234567-8", "C.I. Número 1234567-8",
                                  "CÉDULA DE IDENTIDAD Nº 1.234.567-8", "987.654-3", "doc. 98.765-4", "C.I.: 123456-7", "x c.i.1.234.567-8", "ci.1234567-8", "C.I1234567-8", "doc.1.234.567-8",
                                  "1.234.567–8", "1.234.567/8", "CI-12345678", "C.I. - 12345678", "Sr.CI 12345678", "Céd. 12345678", "C.I. = 1234567"])
def test_masking_gaps(text):
    masked = privacy.mask_text(text)
    assert privacy.MASK in masked and not re.search(r"\d{3}", masked)


def test_masking_time_does_not_explode():
    started = time.perf_counter()
    for text in ("0 CI" + " " * 100_000 + "X", "0 cédula" + " " * 100_000 + "X", "1." * 50_000, "1 " * 50_000, "CI n" * 30_000 + "1", "C. I" * 30_000 + "1"):
        privacy.mask_text(text, frozenset({CI}))
    assert time.perf_counter() - started < 2


def test_masking_of_names_and_addresses():
    known = frozenset({CI, "1234567"})
    assert privacy.mask_name("PEREZ INEXISTENTE 1234567", known) == f"PEREZ INEXISTENTE {privacy.MASK}"
    assert privacy.mask_text("9.999.999", known) == privacy.MASK                                   # without its check digit
    for name in ("cv_99999999.pdf", "cv-9.999.999-9.pdf", "9_999_999_9.pdf"):
        assert privacy.mask_address(f"/Resoluciones/{name}", known).count(privacy.MASK) == 1
    for name in ("CI%201.234.567-8.pdf", "CV%2099999999.pdf", "ci_12345678.pdf", "cv_ci_1234567.pdf", "Cedula-12345678.pdf"):
        assert privacy.MASK in privacy.mask_address(f"/Pliegos/{name}", known), name
    for name in ("acta%20final_1234567.pdf", "oci_12345678.pdf", "ci_2024.pdf"):
        assert privacy.mask_address(f"/Pliegos/{name}", known) == f"/Pliegos/{name}"
    assert privacy.mask_address("/Pliegos/9.999.999/acta.pdf", known) == f"/Pliegos/{privacy.MASK}/acta.pdf"
    assert privacy.mask_address("/Pliegos/99999999/acta.pdf", known) == f"/Pliegos/{privacy.MASK}/acta.pdf"
    assert publish._mask_documents("lote 123456 AB, AB-123456, AB  123456, AB, 123456", frozenset({"AB123456"})) == f"lote 123456 AB, {privacy.MASK}, {privacy.MASK}, AB, 123456"
    assert privacy.mask_address("/Resoluciones/acta_1234567.pdf", known) == "/Resoluciones/acta_1234567.pdf"


def test_a_dashed_number_needs_the_right_check_digit():
    right = next(d for d in range(10) if ci_valida(f"1234567{d}"))
    assert privacy.mask_text(f"x 1234567-{right}") == f"x {privacy.MASK}"
    assert privacy.mask_text(f"x 1234567-{(right + 1) % 10}") != f"x {privacy.MASK}"


def test_masking_of_known_numbers(database):
    database.execute("insert into documentos_personales (tipo_doc, numero) values ('OTRO', '88888888'), ('CI', '7777777')")
    database.commit()
    known = privacy.known_ci_digits()
    assert {"88888888", "7777777", CI} <= known
    assert privacy.mask_text("x 88888888 y", known) == f"x {privacy.MASK} y" and privacy.mask_text("777.777-7", known) == privacy.MASK
    assert privacy.mask_text("nº 8888888/8", known) == f"nº {privacy.MASK}"
    assert privacy.mask_text("publicación 7777777", known) == "publicación 7777777"          # as likely a publication id


def test_no_list_no_answer(database, monkeypatch):
    def broken(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(core, "connect_ro", broken)
    text, is_error = mcp_server.render_result("rupe_find_supplier", {"text": "ferreteria"}, mcp_server.Options(mask_ci=True))
    assert is_error and json.loads(text)["error"]["type"] == "masking_unavailable"


# ---------------------------------------------------------------- bounds

def test_big_results_stop_early(database):
    import tracemalloc

    tracemalloc.start()
    one = "select " + ", ".join(["printf('%.*c', 90000, 'é')"] * 50)
    result = sql(f"with recursive n(i) as (select 1 union all select i + 1 from n where i < 2000) {one} from n", max_rows=2000)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert result["error"]["type"] == "result_too_large" and peak < 60_000_000


@pytest.mark.parametrize("statement", ["select zeroblob(300000)", "select " + ",".join(["1"] * 61),
                                       "select " + "+".join(["1"] * 300), " union all ".join(["select 1"] * 30), "select 1 /*" + "x" * 30000 + "*/"])
def test_statement_limits(database, statement):
    assert "error" in sql(statement)


def test_other_tools_are_bounded(database, monkeypatch):
    for name, arguments in (("rupe_find_supplier", {"text": " ".join(f"w{n}" for n in range(100))}), ("rupe_find_supplier", {"text": "x" * 1001}),
                            ("rupe_sql_query", {"sql": "select 1", "params": [1] * 201}), ("rupe_sql_query", {"sql": "select ?", "params": ["x" * 30000]})):
        assert call_tool(name, arguments)["error"]["type"] == "invalid_arguments"
    assert len(core._norm_capped("á" * 10**6)) == core.NORM_MAX_CHARS
    with database:
        database.executemany("insert into relaciones (publicacion_id, tipo) values ('900001', ?)", [("ajuste",)] * 500)
    assert len(call_tool("rupe_get_publication", {"publicacion_id": "900001"})["related"]) == core.SUBLIST_MAX
    guarded = core._guarded

    def expired(path, _seconds):
        conn = guarded(path, 10)
        conn.set_progress_handler(lambda: 1, 1)
        return conn

    monkeypatch.setattr(core, "_guarded", expired)
    assert call_tool("rupe_describe_schema")["error"]["type"] == "timeout"


def test_describe_schema_counts_once(database, monkeypatch):
    calls, describe = [], core._describe

    def slow(path):
        calls.append(path)
        time.sleep(0.1)
        return describe(path)

    monkeypatch.setattr(core, "_describe", slow)
    sizes: dict = {}
    threads = [threading.Thread(target=lambda n=n: sizes.update({n: len(core.describe_schema(n)["buyers_top"])})) for n in (1, 2, 50)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(calls) == 1 and sizes[1] == 1 and sizes[2] == 2


def test_tools_run_a_few_at_a_time(monkeypatch):
    running, peak, lock = [0], [0], threading.Lock()

    def render(*_args):
        with lock:
            running[0] += 1
            peak[0] = max(peak[0], running[0])
        time.sleep(0.05)
        with lock:
            running[0] -= 1
        return "{}", False

    monkeypatch.setattr(mcp_server, "render_result", render)

    async def many():
        from mcp import Client

        async with Client(mcp_server.build_server(mcp_server.Options())) as client:
            async with anyio.create_task_group() as group:
                for _ in range(12):
                    group.start_soon(client.call_tool, "rupe_describe_schema", {})

    anyio.run(many)
    assert 1 <= peak[0] <= mcp_server.MAX_CONCURRENT_TOOLS


# ---------------------------------------------------------------- the HTTP server

def request(app, *headers, body=None, host=b"localhost"):
    """One POST straight into the app: (status, text)."""
    sent = []
    payload = json.dumps(body or {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode()

    async def go():
        async def receive():
            return {"type": "http.request", "body": payload, "more_body": False}

        async def send(message):
            sent.append(message)

        scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST", "scheme": "http", "path": "/mcp", "raw_path": b"/mcp",
                 "query_string": b"", "root_path": "", "client": ("127.0.0.1", 1), "server": ("localhost", 80),
                 "headers": [(b"host", host), (b"content-type", b"application/json"), (b"accept", b"application/json, text/event-stream"), *headers]}
        inner = app
        while not hasattr(inner, "router"):
            inner = inner.app
        async with inner.router.lifespan_context(inner):
            await app(scope, receive, send)

    anyio.run(go)
    return sent[0]["status"], b"".join(m.get("body", b"") for m in sent).decode()


def test_http_app_enforces_the_token():
    for host, token in (("0.0.0.0", None), ("0.0.0.0", "short"), ("10.0.0.1", " " * 40), ("127.0.0.1", "short")):
        with pytest.raises(ValueError, match="refusing"):
            mcp_server.http_app(host, token=token)
    token = "t" * 32
    good = (b"authorization", b"Bearer " + token.encode())
    for headers in ((), ((b"authorization", b"Bearer x"),), (good, good), ((b"authorization", b"Basic " + token.encode()),), ((b"authorization", token.encode()),)):
        assert request(mcp_server.http_app("0.0.0.0", token=token), *headers)[0] == 401
    for scheme in (b"Bearer ", b"bearer "):
        assert request(mcp_server.http_app("0.0.0.0", token=token), (b"authorization", scheme + token.encode()))[0] == 200
    assert request(mcp_server.http_app("0.0.0.0", token=token), good, host=b"evil.example")[0] == 421
    assert request(mcp_server.http_app("0.0.0.0", ["mcp.example.org", "fd00::1"], token), good, (b"origin", b"https://mcp.example.org"), host=b"[fd00::1]:9")[0] == 200


def test_http_refuses_large_bodies_and_websockets():
    app, token = mcp_server.http_app("0.0.0.0", token="t" * 32), (b"authorization", b"Bearer " + b"t" * 32)
    assert request(app, token, body={"x": "y" * mcp_server.MAX_BODY_BYTES})[0] == 413
    assert request(mcp_server.http_app("0.0.0.0", token="t" * 32), token, (b"origin", b"https://evil.example"))[0] == 403
    sent = []

    async def send(message):
        sent.append(message)

    anyio.run(app, {"type": "websocket", "headers": [token]}, None, send)
    assert sent == [{"type": "websocket.close", "code": 1008}]


def test_http_only_serves_the_copy(database, tmp_path, monkeypatch):
    monkeypatch.setenv("RUPE_MASK_CI", "0")                   # no variable turns it off
    call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "rupe_sql_query", "arguments": {"sql": "select objeto from publicaciones"}}}
    assert "not_published" in request(mcp_server.http_app("127.0.0.1"), body=call)[1]
    monkeypatch.setenv("RUPE_MCP_TOKEN", "t" * 32)
    assert mcp_server.run(http="127.0.0.1:1") == 2
    publish.publish(settings.DB_PATH, tmp_path / "public.db")
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "public.db")
    status, text = request(mcp_server.http_app("127.0.0.1"), body=call)
    assert status == 200 and "ferreter" in text and "1.234.567" not in text
    call["params"]["arguments"]["sql"] = "select 'C.I. 12345678'"
    assert "12345678" not in request(mcp_server.http_app("127.0.0.1"), body=call)[1]                # the second layer


@pytest.mark.parametrize("value", ["--5", "²", "9" * 40, 10**30, "5.0"])
def test_integers(database, value):
    assert call_tool("rupe_describe_schema", {"top_n": value})["error"]["type"] == "invalid_arguments"


def test_page_rut_of_twelve_characters_that_is_not_a_rut(database, raw, tmp_path):
    from conftest import award_page, item, write
    from rupe.jobs import replay

    write(raw, "900009-ffff.html", award_page(items=item(1, "CLAVO", "INVENTADA SA", "RUT 21.345.678/9")), 3000)
    replay.scan(database, raw, workers=1)
    replay.parse(database, raw, workers=1)
    [(rut,)] = database.execute("select proveedor_rut from adjudicaciones where publicacion_id = '900009'").fetchall()
    assert rut is None
