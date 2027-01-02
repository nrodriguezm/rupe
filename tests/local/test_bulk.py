"""The yearly OCDS files and the union of both sources. Every name and number is invented."""
import json
import sqlite3
import zipfile
from datetime import date, timedelta

import pytest

from rupe import cli, db, settings
from rupe.jobs import bulk, replay, suppliers, unify
from rupe.tools import call_tool
from rupe.transforms.documentos import documento_ocds

FERRETERIA = ("R/219999990016", "FERRETERIA INVENTADA S A")
PERSONA = ("C/99999999", "PEREZ INEXISTENTE JUANA")


def line(n, desc, qty, price, currency="UYU", code="77", scheme="x_catalogo_arce"):
    return {"id": n, "quantity": qty, "classification": {"id": code, "description": desc, "scheme": scheme},
            "unit": {"id": "22", "name": "UNIDAD", "value": {"amount": price, "currency": currency}}}


def award(pid, *suppliers_lines, date="2024-07-05T09:00:00Z", buyer=("98-1", "Dirección de Ensayos"), **extra):
    return {"ocid": f"ocds-yfs5dr-{pid}", "id": f"adjudicacion-{pid}", "tag": ["award"], "date": date, "initiationType": "tender",
            "buyer": {"id": buyer[0], "name": buyer[1]} if buyer else None,
            "parties": [{"id": s[0], "name": s[1], "roles": ["supplier"]} for s, _ in suppliers_lines]
            + [{"id": "98-1", "roles": ["buyer"], "contactPoint": {"name": "Contacto Inventado", "email": "nadie@example.org"}}],
            "awards": [{"id": s[0], "title": s[0], "date": "2024-07-01T00:00:00Z", "status": "active", "suppliers": [{"id": s[0], "name": s[1]}], "items": lines,
                        "documents": [{"id": f"resol-{pid}", "documentType": "awardNotice", "url": f"https://example.org/acta_{pid}.pdf"}]}
                       for s, lines in suppliers_lines], **extra}


def tender(pid, title="Licitación Pública 9/2024", status="active"):
    return {"id": pid, "title": title, "procurementMethodDetails": "Licitación Pública", "description": "Ambulancias de utilería", "status": status,
            "tenderPeriod": {"startDate": "2024-02-01T08:00:00Z", "endDate": "2024-03-01T11:00:00Z"},
            "items": [{"id": "1", "description": "AMBULANCIA", "quantity": 3.0, "unit": {"id": "22", "name": "UNIDAD"},
                       "classification": {"id": "", "description": "AMBULANCIA", "scheme": "x_ODG"}}]}


def call(pid, date="2024-02-01T08:00:00Z", **kw):
    return {"ocid": f"ocds-yfs5dr-{pid}", "id": f"llamado-{pid}", "tag": ["tender"], "date": date, "buyer": {"id": "98-7", "name": "Unidad Nueva"},
            "tender": tender(pid, **kw)}


def cancelled(pid, date="2024-05-02T10:00:00Z"):
    return {"ocid": f"ocds-yfs5dr-{pid}", "id": f"cancelacion_adjudicacion-{pid}", "tag": ["awardCancellation"], "date": date,
            "buyer": {"id": "98-7", "name": "Unidad Nueva"}, "awards": [{"id": pid, "status": "unsuccessful", "items": []}]}


def make_zip(path, awards, calls=(), year=2024, generated="2025-02-26T11:44:00Z", folder=""):
    with zipfile.ZipFile(path, "w") as z:
        for kind, releases in (("a", awards), ("l", calls)):
            z.writestr(f"{folder}{kind}-03-{year}.json", json.dumps({"publishedDate": generated, "releases": list(releases)}))
    return path


@pytest.fixture
def awards():
    return [
        # also on a page (i900003), which is newer
        award("i900003", (FERRETERIA, [line(1, "TORNILLO FICTICIO", 10.0, 100.0)]), (PERSONA, [line(1, "TUERCA FICTICIA", 10.0, 100.0)])),
        # only here
        award("800001", (FERRETERIA, [line(1, "MARTILLO IMAGINARIO", 2.0, 50.5), line(2, "CLAVO IMAGINARIO", 3.0, 1.0, currency=None)]),
              (PERSONA, [line(1, "MARTILLO IMAGINARIO", 1.0, 40.0)]), date="2024-04-01T09:00:00Z"),
        award("800002", ((("X/ARG20-1"), "FAKE IMPORTS INC"), [line(1, "GRUA", 1.0, 2e8, currency="USD")]), date="2024-04-02T09:00:00Z"),
        award("800003", (FERRETERIA, [line(1, "TERRENO", 1.0, -500.0)]), date="2024-04-03T09:00:00Z"),
        cancelled("800004"),
        {"ocid": "ocds-yfs5dr-i800005", "id": "llamado-i800005", "tag": ["tender"], "date": "2024-04-05T09:00:00Z", "buyer": {"id": "98-1", "name": "Dirección de Ensayos"},
         "tender": {"id": "i800005", "title": "Licitación Pública K1/2024", "procurementMethodDetails": "Licitación Pública", "description": "Fibra"},
         "awards": [{"id": "i800005", "status": "active", "date": "2024-04-05T09:00:00Z", "value": {"amount": 1220.0, "currency": "UYU"}, "items": []}]},
    ]


@pytest.fixture
def both(database, tmp_path, awards, monkeypatch):
    monkeypatch.setattr(unify, "HUECO_DIAS", 400)        # the files of these tests have a handful of days
    path = make_zip(tmp_path / "ocds-2024.zip", awards, [call("800004"), call("800006"), call("800007", status="cancelled")])
    assert cli.main(["bulk", "--zip", str(path), "--source-url", "https://example.org/z.zip", "--downloaded", "2027-01-01"]) == 0
    return database


def rows(conn, sql, *params):
    return [tuple(r) for r in conn.execute(sql, params)]


SOURCES = ("publicaciones", "adjudicaciones", "participantes", "items_llamado", "relaciones", "raw_files")


def dump(conn, tables):
    return {t: rows(conn, f"select * from {t} order by 1, 2") for t in tables}


def test_supplier_ids():
    assert documento_ocds("R/ 219999990016") == ("RUT", "219999990016") and documento_ocds("R/19999990013") == ("RUT", "019999990013")
    assert documento_ocds("C/9.999.999-9") == ("CI", "99999999") and documento_ocds("X/ARG20-1") == ("EMPRESA_EXTRANJERA", "ARG20-1")
    assert documento_ocds("Z/123") == ("OTRO", "123") and documento_ocds("123") == ("OTRO", "123")


def test_load(both):
    assert rows(both, "select publicacion_id, estado, n_items, monto_total, moneda, objeto, documento_url from ocds_resultados order by 1") == [
        ("800001", "adjudicada", 3, None, None, None, "https://example.org/acta_800001.pdf"), ("800002", "adjudicada", 1, None, None, None, "https://example.org/acta_800002.pdf"),
        ("800003", "adjudicada", 1, None, None, None, "https://example.org/acta_800003.pdf"), ("800004", "sin_adjudicacion", 0, None, None, None, None),
        ("i800005", "adjudicada", 0, 1220.0, "UYU", "Fibra", None), ("i900003", "adjudicada", 2, None, None, None, "https://example.org/acta_i900003.pdf")]
    assert rows(both, "select orden, item_nro, cod_articulo, cantidad, precio_unitario, monto_sin_impuestos, moneda, proveedor_rut from ocds_adjudicaciones "
                      "where publicacion_id = '800001' order by orden") == [
        (1, 1, "77", 2.0, 50.5, 101.0, "UYU", "219999990016"), (2, 2, "77", 3.0, 1.0, 3.0, None, "219999990016"), (3, 1, "77", 1.0, 40.0, 40.0, "UYU", None)]
    assert rows(both, "select numero, anio_compra, tipo_procedimiento, fecha, hora, recepcion_ofertas, n_items from ocds_llamados where publicacion_id = '800004'") == [
        ("9/2024", 2024, "Licitación Pública", "2024-02-01", "08:00", "2024-03-01 11:00", 1)]
    assert rows(both, "select cod_articulo from ocds_items_llamado limit 1") == [(None,)]
    assert rows(both, "select archivo, tipo, anio, source_url, descargado, length(sha256), generado, releases from ocds_archivos") == [
        ("ocds-2024.zip", "zip", 2024, "https://example.org/z.zip", "2027-01-01", 64, "2025-02-26T11:44:00Z", 9)]
    assert rows(both, "select job_name, status from pipeline_runs order by id desc limit 1") == [("bulk", "ok")]


def test_personal_documents_and_contacts_are_kept_apart(both):
    names = [r[0] for r in both.execute("select name from sqlite_master where type = 'table' and name <> 'documentos_personales'")]
    text = "".join(str(tuple(r)) for n in names for r in both.execute(f'select * from "{n}"'))
    assert "99999999" not in text.replace("219999990016", "") and "nadie@example.org" not in text and "Contacto Inventado" not in text
    assert rows(both, "select count(*) from proveedores where tipo_doc = 'CI'") == [(1,)]       # one person, the same in both sources


def test_source_tables_stay_and_reloading_changes_nothing(database, tmp_path, awards):
    before = dump(database, SOURCES)
    path = make_zip(tmp_path / "ocds-2024.zip", awards, [call("800006")], folder="2024/")
    assert cli.main(["bulk", "--zip", str(path), "--source-url", "https://example.org/z.zip"]) == 0
    assert dump(database, SOURCES) == before
    tables = ("compras", "ocds_resultados", "ocds_llamados", "ocds_compradores", "proveedores", "proveedor_nombres", "v_adjudicaciones")
    drop_id = "select fuente, publicacion_id, item_nro, proveedor_id, monto_sin_impuestos from v_adjudicaciones order by 1, 2, 3, 4"
    first, lines = dump(database, tables[:-1]), rows(database, drop_id)
    assert cli.main(["bulk", "--zip", str(path)]) == 0
    assert dump(database, tables[:-1]) == first and rows(database, drop_id) == lines
    assert rows(database, "select count(*), max(source_url) from ocds_archivos") == [(1, "https://example.org/z.zip")]
    assert rows(database, "select count(*) from compras_fts") == rows(database, "select count(*) from compras")


def test_a_failed_load_leaves_the_year_as_it_was(both, tmp_path, awards):
    before = dump(both, ("ocds_resultados", "compras"))
    bad = award("800009", (FERRETERIA, [line(1, "X", 1.0, 1.0)]))
    bad["awards"][0]["suppliers"].append({"id": "R/219999990016", "name": "OTRA"})
    with pytest.raises(ValueError, match="2 suppliers"):
        cli.main(["bulk", "--zip", str(make_zip(tmp_path / "ocds-2024.zip", [*awards[:1], bad]))])
    assert dump(both, ("ocds_resultados", "compras")) == before
    assert rows(both, "select status from pipeline_runs order by id desc limit 1") == [("error",)]
    with pytest.raises(SystemExit, match="one year"):
        cli.main(["bulk", "--zip", str(make_zip(tmp_path / "x.zip", [], year=24))])


def test_a_publication_in_two_yearly_files_comes_from_the_last(database, tmp_path, awards):
    old = make_zip(tmp_path / "ocds-2024.zip", awards, [call("800006")])
    new = make_zip(tmp_path / "ocds-2025.zip", [], [call("800006", title="Licitación Pública 10/2024")], year=2025, generated="2026-01-19T00:00:00Z")
    for order in ((old, new), (new, old)):
        for path in order:
            bulk.load(database, path)
        database.commit()
        assert rows(database, "select numero, archivo_anio from ocds_llamados") == [("10/2024", 2025)]
        assert rows(database, "select count(*) from ocds_items_llamado") == [(1,)]


def test_union_counts_each_publication_once(both):
    assert rows(both, "select id, clase, fuente, fuente_lineas, estado from compras order by id") == [
        ("800001", "resultado", "archivo", "archivo", "adjudicada"), ("800002", "resultado", "archivo", "archivo", "adjudicada"),
        ("800003", "resultado", "archivo", "archivo", "adjudicada"), ("800004", "resultado", "archivo", "archivo", "sin_adjudicacion"),
        ("800006", "llamado", "archivo", None, "llamado"), ("800007", "llamado", "archivo", None, "llamado_cancelado"),
        ("900001", "resultado", "pagina", "pagina", "adjudicada_totalmente"), ("900002", "llamado", "pagina", None, "llamado"),
        ("i800005", "resultado", "archivo", "archivo", "adjudicada"), ("i900003", "resultado", "pagina", "pagina", "adjudicada_totalmente")]
    assert rows(both, "select fuente, count(*) from v_adjudicaciones where publicacion_id = 'i900003' group by 1") == [("pagina", 2)]
    # the outcome takes the texts of its call, and the buyer the inciso that the pages give to the same code
    assert rows(both, "select objeto, numero, inciso, unidad_ejecutora from compras where id = '800004'") == [
        ("Ambulancias de utilería", "9/2024", "Intendencia de Prueba", "Unidad Nueva")]
    assert rows(both, "select objeto, articulos, inciso_norm, unidad_norm from compras where id = '800001'") == [
        (None, "MARTILLO IMAGINARIO; CLAVO IMAGINARIO", "INTENDENCIA DE PRUEBA", "DIRECCION DE ENSAYOS")]


def test_money_of_both_sources(both):
    assert rows(both, "select moneda, moneda_inferida, monto_sin_impuestos, monto_con_impuestos, es_venta, monto_dudoso from v_adjudicaciones "
                      "where fuente = 'archivo' order by publicacion_id, linea_id") == [
        ("UYU", 0, 101.0, None, 0, 0), ("USD", 1, 3.0, None, 0, 0), ("UYU", 0, 40.0, None, 0, 0), ("USD", 0, 2e8, None, 0, 1), ("UYU", 0, -500.0, None, 1, 0)]
    assert rows(both, "select publicaciones, total_sin_impuestos, total_con_impuestos from v_proveedor_anual where rut is not null and anio = 2024 and moneda = 'UYU'") == [
        (2, 1101.0, None)]
    assert rows(both, "select publicaciones, total_sin_impuestos, total_con_impuestos from v_proveedor_anual where rut is not null and anio = 2026") == [(1, 1000.0, 1220.0)]
    assert rows(both, "select n_adjudicaciones from proveedores where rut = '219999990016'") == [(4,)]


def set_page(conn, pid, **values):
    conn.execute(f"update publicaciones set {', '.join(k + ' = ?' for k in values)} where id = ?", (*values.values(), pid))


def test_the_file_wins_when_the_page_is_incomplete_older_or_still_a_call(both, tmp_path, awards):
    source = "select fuente, fuente_lineas, clase, estado, objeto is not null, lineas_faltantes from compras where id = ?"
    awards.append(award("900002", (FERRETERIA, [line(1, "AMBULANCIA", 3.0, 7.0)]), date="2026-05-01T10:00:00Z"))
    awards[0] = award("i900003", (FERRETERIA, [line(1, "TORNILLO FICTICIO", 10.0, 100.0), line(2, "TORNILLO FICTICIO", 1.0, 1.0)]),
                      (PERSONA, [line(1, "TUERCA FICTICIA", 10.0, 100.0)]))
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", awards))
    set_page(both, "i900003", capturado="2026-04-01T00:00:00Z")
    suppliers.build(both)
    assert rows(both, source, "i900003") == [("pagina", "pagina", "resultado", "adjudicada_totalmente", 1, 0)]      # complete and newer
    assert rows(both, source, "900002") == [("pagina", "archivo", "resultado", "adjudicada", 1, 0)]                 # a call, here with its outcome
    assert rows(both, "select fecha, anio from compras where id = '900002'") == [("2026-05-01", 2026)]
    set_page(both, "i900003", paginas_items=2)
    suppliers.build(both)
    assert rows(both, source, "i900003") == [("pagina", "archivo", "resultado", "adjudicada_totalmente", 1, 0)]
    assert rows(both, "select count(*) from v_adjudicaciones where publicacion_id = 'i900003'") == [(3,)]
    set_page(both, "i900003", paginas_items=1, capturado="2024-08-01T00:00:00Z")
    suppliers.build(both)
    assert rows(both, source, "i900003")[0][1] == "archivo"
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [cancelled("i900003")]))
    suppliers.build(both)
    assert rows(both, source, "i900003") == [("pagina", "archivo", "resultado", "sin_adjudicacion", 1, 0)]


def test_extensions_point_to_their_purchase(both):
    both.execute("insert into relaciones (publicacion_id, tipo, relacionada_id, monto, moneda) values ('900001', 'ampliacion', '800001', 200, 'UYU')")
    suppliers.build(both)
    assert rows(both, "select id from compras where original_id = '900001'") == [("800001",)]
    assert [e["publicacion_id"] for e in call_tool("rupe_get_publication", {"publicacion_id": "900001"})["extensions"]] == ["800001"]


def test_tools_see_both_sources(both):
    result = call_tool("rupe_supplier_awards", {"rut": "219999990016"})
    assert [(t["anio"], t["moneda"], t["total_sin_impuestos"]) for t in result["totals"]] == [(2026, "UYU", 1000.0), (2024, "USD", 3.0), (2024, "UYU", 1101.0)]
    assert next(a for a in result["awards"] if a["publicacion_id"] == "800001")["articulos"]
    assert result["coverage"]["anios_completos"] == [2024] and "aviso" in result["coverage"]
    found = call_tool("rupe_search_publications", {"query": "martillo"})
    assert [(p["publicacion_id"], p["objeto"], p["articulos"]) for p in found["publications"]] == [("800001", None, "MARTILLO IMAGINARIO; CLAVO IMAGINARIO")]
    assert call_tool("rupe_search_publications", {"query": "ambulancias", "clase": "llamado"})["total"] == 3
    assert call_tool("rupe_search_publications", {"estado": "adjudicada"})["total"] == 4
    pub = call_tool("rupe_get_publication", {"publicacion_id": "800001"})
    assert (len(pub["awards"]), pub["awards"][2]["rut"], pub["attachments"][0]["url"]) == (3, None, "https://example.org/acta_800001.pdf")
    assert pub["source_url"].endswith("/id/800001") and len(call_tool("rupe_get_publication", {"publicacion_id": "800006"})["items"]) == 1
    buyer = call_tool("rupe_buyer_awards", {"buyer": "intendencia de prueba", "date_to": "2024-12-31"})
    assert buyer["largest_awards"][0]["lineas_dudosas"] == 1 and "PEREZ" not in json.dumps(buyer)


def test_old_database_asks_for_the_union(tmp_path, monkeypatch):
    sqlite3.connect(tmp_path / "old.db").executescript("create table publicaciones (id text)")
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "old.db")
    assert call_tool("rupe_describe_schema")["error"]["type"] == "not_ready"


def test_document_is_recorded(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "d.db")
    (tmp_path / "mapa.ods").write_bytes(b"x")
    assert cli.main(["bulk", "--document", str(tmp_path / "mapa.ods"), "--source-url", "https://example.org/mapa.ods"]) == 0
    assert rows(db.connect(), "select archivo, tipo, bytes, source_url from ocds_archivos") == [("mapa.ods", "documento", 1, "https://example.org/mapa.ods")]


def test_replay_after_bulk_keeps_the_suppliers_of_the_files(both, raw):
    replay.parse(both, raw, 1, force=True)
    suppliers.build(both)
    assert rows(both, "select nombre from proveedores where tipo_doc = 'EMPRESA_EXTRANJERA' and doc = 'ARG20-1'") == [("FAKE IMPORTS INC",)]


def test_compare(both, capsys):
    from rupe.jobs import compare
    from rupe.tools import core

    found = {title: (columns, rows) for title, columns, rows in compare.reports(core.connect_ro())}
    columns, [row] = found["Outcomes with lines in both: suppliers and lines"]
    assert dict(zip(columns, row)) == {"anio": 2024, "incompleta": 0, "ajuste_posterior": 0, "n": 1, "mismos_ruts": 1, "mismas_lineas": 1}
    columns, [row] = found["Amounts per publication and currency"]
    assert (row[columns.index("moneda")], row[columns.index("iguales")], row[columns.index("distintos")]) == ("UYU", 1, 0)
    columns, rows_ = found["Doubtful lines"]
    assert [r[0] for r in rows_] == ["800002"]
    assert cli.main(["compare"]) == 0 and "Outcomes by month" in capsys.readouterr().out


def test_a_concession_is_income(both):
    both.execute("update publicaciones set tipo_procedimiento = 'Concesión' where id = '900001'")
    both.execute("update adjudicaciones set precio_unitario = -5 where publicacion_id = '900001' and orden = 1")
    suppliers.build(both)
    assert rows(both, "select es_venta, monto_sin_impuestos from v_adjudicaciones where publicacion_id = '900001' order by item_nro") == [(1, -50.0), (0, 1000.0)]


def test_a_year_from_a_renamed_file_replaces_the_old_one(both, tmp_path, awards):
    from rupe.jobs import compare

    bulk.load(both, make_zip(tmp_path / "ocds-2024-v2.zip", awards))
    both.commit()
    assert rows(both, "select archivo from ocds_archivos where tipo = 'zip'") == [("ocds-2024-v2.zip",)]
    for _ in range(2):                                  # also: it can be asked twice on one connection
        found = {title: r for title, _, r in compare.reports(both)}
    assert found["Outcomes with lines in both: suppliers and lines"][0][3] == 1


def test_cancelled_awards_that_keep_their_lines_are_not_awards(both, tmp_path):
    release = award("800050", (FERRETERIA, [line(1, "CLAVO IMAGINARIO", 1.0, 5.0)]))
    release["awards"][0]["status"] = "cancelled"
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [release]))
    suppliers.build(both)
    assert rows(both, "select estado, n_items from compras where id = '800050'") == [("sin_adjudicacion", 1)]
    assert rows(both, "select count(*) from v_adjudicaciones where publicacion_id = '800050'") == [(0,)]
    assert len(call_tool("rupe_get_publication", {"publicacion_id": "800050"})["awards"]) == 1


def test_only_active_lines_count_when_an_outcome_mixes_them(both, tmp_path):
    release = award("800051", (FERRETERIA, [line(1, "CLAVO IMAGINARIO", 1.0, 5.0)]), (PERSONA, [line(2, "CLAVO IMAGINARIO", 1.0, 9.0)]))
    release["awards"][1]["status"] = "cancelled"
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [release]))
    suppliers.build(both)
    assert rows(both, "select sum(monto_sin_impuestos) from v_adjudicaciones where publicacion_id = '800051'") == [(5.0,)]


def test_an_older_file_does_not_change_the_outcome_of_an_incomplete_page(both, tmp_path):
    lines = [line(k, "TORNILLO FICTICIO", 1.0, 2.0) for k in range(1, 9)]
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [award("i900003", (FERRETERIA, lines))]))
    set_page(both, "i900003", paginas_items=2, estado="sin_efecto", capturado="2026-04-01T00:00:00Z")
    suppliers.build(both)
    assert rows(both, "select estado, fuente_lineas from compras where id = 'i900003'") == [("sin_efecto", "pagina")]


def test_a_newer_file_replaces_the_totals_and_sees_a_change_of_supplier(both, tmp_path):
    set_page(both, "i900003", capturado="2024-08-01T00:00:00Z")
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [cancelled("i900003")]))
    suppliers.build(both)
    assert rows(both, "select estado, monto_total, moneda, fecha_compra from compras where id = 'i900003'") == [("sin_adjudicacion", None, None, None)]
    [(n, total)] = rows(both, "select count(*), sum(cantidad * precio_unitario) from adjudicaciones where publicacion_id = '900001'")
    set_page(both, "900001", capturado="2024-08-01T00:00:00Z")
    lines = [line(k + 1, "AMBULANCIA", 1.0, total if k == 0 else 0.0) for k in range(n)]
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [award("900001", (PERSONA, lines))]))
    suppliers.build(both)
    assert rows(both, "select fuente_lineas from compras where id = '900001'") == [("archivo",)]


def test_supplier_ids_out_of_shape():
    assert documento_ocds("r/219999990016") == ("RUT", "219999990016") and documento_ocds("c/123")[0] == "CI"


def test_a_page_completed_by_the_file(both, tmp_path):
    lines = [line(k, "TORNILLO FICTICIO", 1.0, 2.0) for k in range(1, 4)]
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [award("i900003", (FERRETERIA, lines), (PERSONA, lines), (("C/88888888", "GOMEZ INEXISTENTE JUAN"), lines))]))
    set_page(both, "i900003", paginas_items=2)
    suppliers.build(both)
    pub = call_tool("rupe_get_publication", {"publicacion_id": "i900003"})
    assert (pub["fuente"], pub["fuente_lineas"], pub["suma_items"], len(pub["awards"])) == ("pagina", "archivo", None, 9)
    assert "https://example.org/acta_i900003.pdf" in [a["url"] for a in pub["attachments"]]
    people = call_tool("rupe_buyer_awards", {"buyer": pub["inciso"], "date_to": "2024-12-31"})["natural_persons"]
    assert [(p["proveedores"], p["publicaciones"]) for p in people if p["moneda"] == "UYU"] == [(2, 1)]


def test_a_rut_as_short_as_an_identity_card_is_not_readable():
    assert documento_ocds("R/99999999") == ("OTRO", "99999999") and documento_ocds("R/9999999999")[0] == "RUT"


def daily(year, skip=()):
    """One award per week, except in the months of `skip`."""
    days = (date(year, 1, 1) + timedelta(days=7 * n + 1) for n in range(52))
    return [award(f"7{n:05}", (FERRETERIA, [line(1, "MARTILLO IMAGINARIO", 1.0, 1.0)]), date=f"{d}T09:00:00Z") for n, d in enumerate(days) if d.month not in skip]


def test_a_file_that_lacks_weeks_is_not_a_complete_year(database, tmp_path):
    for year, skip in ((2022, ()), (2023, (10,))):
        bulk.load(database, make_zip(tmp_path / f"ocds-{year}.zip", [a | {"ocid": a["ocid"] + str(year)} for a in daily(year, skip)], year=year))
    suppliers.build(database)
    assert rows(database, "select anio, huecos from ocds_archivos order by 1") == [(2022, None), (2023, '[["2023-09-26", "2023-11-05"]]')]
    coverage = call_tool("rupe_supplier_awards", {"rut": "219999990016"})["coverage"]
    assert coverage["anios_completos"] == [2022]
    assert coverage["anios_con_huecos"] == [{"anio": 2023, "sin_resultados": [["2023-09-26", "2023-11-05"]],
                                             "frase": "2023: sin resultados del 26 de setiembre al 5 de noviembre"}]
    assert coverage["anios_con_huecos"][0]["frase"] in coverage["aviso"] and "2024, 2026: partial" in coverage["aviso"]
    # a file made before the end of its year
    bulk.load(database, make_zip(tmp_path / "ocds-2022.zip", [a | {"ocid": a["ocid"] + "2022"} for a in daily(2022, (11, 12))], year=2022))
    suppliers.build(database)
    assert rows(database, "select huecos from ocds_archivos where anio = 2022") == [('[["2022-10-31", "2022-12-31"]]',)]


def test_old_calls_of_a_file_do_not_widen_the_coverage(both, tmp_path):
    old = call("800070")
    old["date"] = "2012-11-14T09:00:00Z"
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [cancelled("800004")], [old]))
    suppliers.build(both)
    coverage = call_tool("rupe_search_publications", {})["coverage"]
    assert coverage["fecha_min"][:4] == "2024" and "2012" not in coverage["aviso"]


@pytest.mark.parametrize("currency, amount, flagged", [
    ("UYU", 2.9e9, 0), ("UYU", 3e9, 1), ("USD", 1.23e8, 0), ("USD", 1.5e8, 1), (None, 1.5e8, 1), ("EUR", 1.5e8, 1), ("UYI", 2.9e9, 0), ("GBP", 1e12, 0)])
def test_implausible_amounts(both, tmp_path, currency, amount, flagged):
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [award("800060", (FERRETERIA, [line(1, "PETROLEO IMAGINARIO", 2.0, amount / 2, currency=currency)]))]))
    suppliers.build(both)
    assert rows(both, "select monto_dudoso from v_adjudicaciones where publicacion_id = '800060'") == [(flagged,)]
    both.execute("update adjudicaciones set cantidad = 2, precio_unitario = ?, moneda = ? where publicacion_id = '900001' and orden = 1", (amount / 2, currency or "USD"))
    assert rows(both, "select monto_dudoso from v_adjudicaciones where publicacion_id = '900001' order by linea_id limit 1") == [(flagged,)]


def test_repeated_lines_all_count(both, tmp_path):
    """Equal lines are separate lots, places or years (docs/bulk.md): none is left out or marked."""
    lines = [line(n, "LIMPIEZA FICTICIA", 12.0, 100.0) for n in range(1, 4)]
    bulk.load(both, make_zip(tmp_path / "ocds-2024.zip", [award("800061", (FERRETERIA, lines))]))
    suppliers.build(both)
    assert rows(both, "select count(*), sum(monto_sin_impuestos), sum(monto_dudoso) from v_adjudicaciones where publicacion_id = '800061'") == [(3, 3600.0, 0)]
