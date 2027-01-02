"""With RUPE_MASK=0 the copy has the document of each supplier without a RUT, in columns of its own. With the masking on, nothing of it. Invented data."""
import json

import pytest

from rupe import settings
from rupe.jobs import publish, suppliers
from rupe.tools import call_tool, core
from tests.local.test_security import fresh_caches, sql  # noqa: F401

PERSON, CI, ONLY_REGISTERED, PASSPORT, ODD_RUT = "PEREZ INEXISTENTE JUANA", "99999999", "88888888", "ZZ-765 432", "2134567899"
PAIR = ("documento_tipo", "documento_numero")


@pytest.fixture
def copy(database, tmp_path, monkeypatch):
    """Publishes with the masking on or off, and points the tools at the copy."""
    database.executemany("insert into documentos_personales (tipo_doc, numero) values (?, ?)", [("CI", ONLY_REGISTERED), ("PASAPORTE", PASSPORT)])
    ids = {numero: f"P-{n}" for n, numero in database.execute("select id, numero from documentos_personales")}
    database.executemany("insert into proveedores (tipo_doc, doc, nombre, posible_persona_fisica) values (?, ?, ?, 1)",
                         [("PASAPORTE", ids[PASSPORT], "x"), ("RUT", ODD_RUT, "x"), ("PASAPORTE", "P-9999", "x")])
    for doc, name in ((ids[PASSPORT], "SMITH IMAGINARY JOHN"), (ODD_RUT, "ROJAS INEXISTENTE EVA"), ("P-9999", "NADIE INEXISTENTE ANA")):
        database.execute("insert into participantes select '900001', id, ? from proveedores where doc = ?", (name, doc))
    database.executemany("insert into rupe_registro (pais, tipo_doc, identificacion, denominacion, denominacion_norm, posible_persona_fisica, estado) "
                         "values ('URUGUAY', 'CI', ?, ?, ?, 1, 'ACTIVO')", [(ids[CI], PERSON, PERSON), (ids[ONLY_REGISTERED], "LOPEZ IRREAL ANA", "LOPEZ IRREAL ANA")])
    suppliers.build(database)
    database.commit()

    def make(mask):
        target = tmp_path / "public" / "rupe.db"
        monkeypatch.setattr(settings, "MASK", mask)
        report = publish.publish(tmp_path / "rupe.db", target)
        monkeypatch.setattr(settings, "DB_PATH", target)
        return report, target
    return make


def test_the_copy_has_them(copy):
    report, _ = copy(False)
    rows = {name: tuple(rest) for name, *rest in sql("select nombre, rut, documento_tipo, documento_numero from proveedores")["rows"]}
    assert rows[PERSON] == (None, "CI", CI) and rows["SMITH IMAGINARY JOHN"] == (None, "PASAPORTE", PASSPORT)
    assert rows["ROJAS INEXISTENTE EVA"] == (None, "RUT", ODD_RUT) and rows["FAKE IMPORTS INC"][1:] == ("EMPRESA_EXTRANJERA", "XX-12 34")
    assert rows["NADIE INEXISTENTE ANA"] == (None, None, None)                                # its number is nowhere: no opaque reference in its place
    assert rows["FERRETERIA INVENTADA S A"] == ("219999990016", None, None)
    assert report["documents_given"] == 4
    assert sql("select count(*) from proveedores where rut is not null and documento_numero is not null")["rows"] == [[0]]
    for view in ("v_adjudicaciones", "v_proveedor_anual", "v_comprador_proveedor"):
        assert ["CI", CI, None] in sql(f"select documento_tipo, documento_numero, rut from {view} where proveedor = '{PERSON}'")["rows"], view


def test_the_register_only_for_who_is_a_supplier(copy):
    _, target = copy(False)
    assert sql("select denominacion, rut, documento_tipo, documento_numero from rupe_registro order by 1")["rows"] == [
        ["LOPEZ IRREAL ANA", None, None, None], [PERSON, None, "CI", CI]]
    assert ONLY_REGISTERED.encode() not in target.read_bytes() and b"documentos_personales" not in target.read_bytes()


def test_the_tools_give_them(copy):
    copy(False)
    found = call_tool("rupe_find_supplier", {"text": "perez inexistente"})["suppliers"][0]
    publication = call_tool("rupe_get_publication", {"publicacion_id": "900001"})
    top = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"})["top_suppliers_by_currency"]
    each = sql("select publicacion_id, max(proveedor) as proveedor, sum(monto_sin_impuestos) as t from v_adjudicaciones group by publicacion_id")["proveedores_por_publicacion"]
    rows = [found, call_tool("rupe_supplier_awards", {"proveedor_id": found["proveedor_id"]})["supplier"]]
    for several, name in ((publication["awards"], "proveedor"), (publication["suppliers"], "proveedor"), (publication["participants"], "nombre"), (top, "proveedor"), (each, "proveedor")):
        rows.append(next(r for r in several if r[name] == PERSON))
        assert all(r["documento_numero"] is None for r in several if r["rut"])
    assert all((r["rut"], r["documento_tipo"], r["documento_numero"]) == (None, "CI", CI) for r in rows)
    assert "documento_numero" in publication["note"]
    notes = call_tool("rupe_describe_schema", {})["notes"]
    assert len(notes) == len(core._NOTES) and "documento_tipo and documento_numero have it" in notes[0]


@pytest.mark.parametrize("text, name", [(CI, PERSON), ("9.999.999-9", PERSON), ("C.I. 9.999.999-9", PERSON), ("cédula 99999999", PERSON), ("zz765432", "SMITH IMAGINARY JOHN"),
                                        ("pasaporte ZZ 765432", "SMITH IMAGINARY JOHN"), ("99999998", None), (ONLY_REGISTERED, None), ("9999", None)])
def test_search_by_number(copy, text, name):
    copy(False)
    assert [s["nombre"] for s in call_tool("rupe_find_supplier", {"text": text}).get("suppliers", [])] == ([name] if name else [])


def test_with_the_masking_on_nothing_of_it(copy, database):
    database.execute("update proveedores set documento_tipo = 'CI', documento_numero = ?", (CI,))             # even if something filled them
    database.execute("update rupe_registro set documento_tipo = 'CI', documento_numero = ?", (CI,))
    database.commit()
    report, target = copy(True)
    assert report["documents_given"] == 0
    data = target.read_bytes()
    assert not any(n.encode() in data for n in (CI, ONLY_REGISTERED, PASSPORT, ODD_RUT))
    for table in ("proveedores", "rupe_registro"):
        assert sql(f"select count(documento_tipo), count(documento_numero) from {table}")["rows"] == [[0, 0]]
    results = [call_tool("rupe_find_supplier", {"text": "perez inexistente"}), call_tool("rupe_get_publication", {"publicacion_id": "900001"}),
               call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba"}), call_tool("rupe_supplier_awards", {"name": "perez inexistente"})]
    assert results[0]["count"] == 1 and not any(column in json.dumps(results) for column in PAIR)
    assert call_tool("rupe_find_supplier", {"text": CI})["count"] == 0
