import pytest
from conftest import award_page, call_page, item, page

from rupe.parsers.detail import NotAPublication, parse_detail
from rupe.transforms.documentos import (ci_valida, documento, documento_registro, normalize_rut, parse_documento, posible_persona_fisica,
                                        rut_valido)
from rupe.transforms.normalize import amount, date_time, quantity


def test_amounts_and_dates():
    assert amount("$ 1.234.567,89") == (1234567.89, "UYU", "$")
    assert amount("U$S B 3,81") == (3.81, "USD", "U$S B")
    assert amount("$ -396.000,00") == (-396000.0, "UYU", "$")
    assert amount("$ 19.672.131,1485")[0] == 19672131.1485
    assert amount("0,00") == (0.0, None, None)
    assert amount("UNIDAD INDEXADA 5,00")[1] == "UI"
    assert amount("UAR 7,00")[1] == "UAR"          # unknown label: kept, not guessed
    assert amount("") == (None, None, None)
    assert quantity("2.000,00 M") == (2000.0, "M")
    assert date_time("21/03/2024 16:01hs") == ("2024-03-21", "16:01")


def test_rut():
    assert rut_valido("219999990016") and not rut_valido("219999990011")
    assert normalize_rut("21 999999 0016") == "219999990016"
    assert normalize_rut("19999990013") == "019999990013"      # lost its leading zero; the check digit agrees
    assert normalize_rut("19999990014") is None
    assert normalize_rut("99999999") is None


def test_a_ci_is_never_a_rut():
    assert documento("Cédula", "9.999.999-9") == ("CI", "99999999")
    assert parse_documento("(Empresa Extranjera XX 12 34)") == ("EMPRESA_EXTRANJERA", "XX 12 34")
    assert parse_documento("(Algo Nuevo 55)")[0] == "OTRO"


def test_register_documents():
    assert ci_valida("99999999") and not ci_valida("99999990") and not ci_valida("219999990016")
    assert documento_registro("URUGUAY", "219999990016") == ("RUT", "219999990016")
    assert documento_registro("URUGUAY", "99999999") == ("CI", "99999999")
    assert documento_registro("URUGUAY", "99999990") == ("OTRO", "99999990")
    assert documento_registro("ARGENTINA", "219999990016")[0] == "EXTRANJERO"       # 12 digits abroad are not a RUT


def test_impossible_dates_and_ids_with_a_query():
    assert date_time("31/04/2026 10:00hs") == (None, None) and date_time("29/02/2024") == ("2024-02-29", None)
    table = '<table><caption>Lista de ampliaciones</caption><tbody><tr><td><a href="/consultas/detalle/id/{}">Ampliación</a></td><td>01/02/2026</td><td>$ 10,00</td></tr></tbody></table>'
    for link, found in (("i900077?x=1", "i900077"), ("900077#top", "900077"), ("900077/", "900077"), ("900077", "900077"), ("nada", None)):
        assert parse_detail(award_page(side=table.format(link)), "900001")["relaciones"][0]["relacionada_id"] == found
    assert parse_detail(award_page("31/04/2026 10:00hs"), "900001")["fecha_publicacion"] is None


def test_possible_natural_person():
    assert posible_persona_fisica("RUT", "PEREZ INEXISTENTE JUANA") == 1
    assert posible_persona_fisica("CI", "CUALQUIERA SA") == 1
    for name in ("FERRETERIA INVENTADA S A", "FERRETERIA INVENTADA S.R.L.", "COOPERATIVA DE PRUEBA", "ACME", "ACCION PROMOCIONAL DE PRUEBA", "COOPERTIVA DE PRUEBA", "COOPERATVIA INVENTADA",
                 "UNION DE PESCA INVENTADA DEL URUGUAY", "ASILO INVENTADO", "INVENTADA SOC. EN COM. POR ACCIONES", "COMITE DE PRUEBA"):
        assert posible_persona_fisica("RUT", name) == 0, name
    # a word that is a surname too, or a digit, proves nothing
    for name in ("CAMARA INEXISTENTE JUANA", "PEREZ IGLESIA JUANA", "BANCO PEREZ JUANA", "PEREZ INEXISTENTE JUAN URUGUAY", "CIA PEREZ JUANA", "SA INEXISTENTE JUANA",
                 "PEREZ INEXISTENTE JUANA 2", "COOPER INEXISTENTE JUANA", "PEREZ RADIO JUANA", "JARDIN PEREZ JUANA", "DAMAS PEREZ JUANA", "PEREZ JUANA DEL URUGUAY", "CAMARA PEREZ JUANA DEL URUGUAY", "PEREZ JUANA ASISTENTE SOCIAL", "GUARDERIA PEREZ JUANA", "PEREZ DEPORTES", "PEREZ FONDO JUANA",
                 "PEREZ INEXISTENTE URUGUAYA", "INEXISTENTE ABOGADOS", "PEREZ INEXISTENTE JUANA Y GOMEZ INEXISTENTE PEDRO", "PEREZ INEXISTENTE JUANA SUCESION DE", "PEREZ INEXISTENTE R0SARI0"):
        assert posible_persona_fisica("RUT", name) == 1, name


def test_award_page():
    d = parse_detail(award_page(), "900001")
    assert (d["clase"], d["estado"], d["tipo_procedimiento"], d["numero"], d["anio_compra"]) == (
        "resultado", "adjudicada_totalmente", "Compra Directa", "D7/2026", 2026)
    assert (d["inciso"], d["unidad_ejecutora"]) == ("Intendencia de Prueba", "Dirección de Ensayos")
    assert (d["fecha_publicacion"], d["hora_publicacion"], d["fecha_compra"]) == ("2026-03-21", "16:01", "2026-03-20")
    assert (d["monto_total"], d["moneda"], d["fondos_rotatorios"], d["numero_resolucion"]) == (1830.0, "UYU", 0, "5/2026")
    first = d["items"][0]
    assert first == {"item_nro": 1, "descripcion": "TORNILLO FICTICIO", "cod_articulo": "77", "caracteristicas": "Color: VERDE",
                     "tipo_doc": "RUT", "doc": "219999990016", "nombre": "FERRETERIA INVENTADA S A", "cantidad": 10.0, "unidad": "UNIDAD",
                     "precio_unitario": 100.0, "moneda": "UYU", "moneda_orig": "$", "monto_total": 1220.0}
    assert d["items"][1]["tipo_doc"] == "CI"
    assert [p["tipo_doc"] for p in d["participantes"]] == ["RUT", "CI", "EMPRESA_EXTRANJERA"]
    assert d["adjuntos"] == [{"tipo": "resolucion", "url": "/Resoluciones/acta_900001.pdf", "nombre": "acta_900001.pdf", "tamano": ".pdf 60 Kb"}]
    assert "nadie@example.org" not in str(d) and "Persona Inventada" not in str(d)


def test_call_page():
    d = parse_detail(call_page(), "900002")
    assert (d["clase"], d["estado"], d["fecha_publicacion"], d["recepcion_ofertas"]) == ("llamado", "llamado", "2026-04-10", "2026-06-09 13:00")
    assert [(i["item_nro"], i["descripcion"], i["cantidad"]) for i in d["items"]] == [(10, "AMBULANCIA", 3.0)]
    assert "doc" not in d["items"][0]


def test_purchase_order_popup_and_extra_lists_do_not_change_the_item():
    popup = '<div class="modal"><h3>Órdenes de compra</h3><h3>Ítem Nº 1 OTRA COSA</h3></div>'
    extra = popup + '<ul class="list-inline"><li>Variación:</li><li><strong>2</strong></li></ul>'
    [row] = parse_detail(award_page(items=item(1, "TORNILLO", "X SA", extra=extra)), "1")["items"]
    assert (row["descripcion"], row["variacion"], row["monto_total"]) == ("TORNILLO", "2", 1220.0)


def test_extensions_adjustments_and_missing_pages():
    side = ('<table><caption>Lista de Ampliaciónes y Renovaciónes de contrato</caption><tr><td><a href="/consultas/detalle/id/900009">Ampliación Nro. 1'
            '</a></td><td>20&sol;05&sol;2026</td><td>$ 7.131,51</td></tr></table><table><caption>Lista de Ajustes de Adjudicación</caption>'
            '<tr><td>Readjudicación</td><td>28&sol;05&sol;2026 14:20hs</td></tr></table>')
    d = parse_detail(award_page(side=side, pagination='1 |<a href="/consultas/items/id/1/page/2">2</a>|<a href="/consultas/items/id/1/page/3">3</a>'), "1")
    assert d["paginas_items"] == 3
    assert [(r["tipo"], r["relacionada_id"], r["fecha"], r["monto"]) for r in d["relaciones"]] == [
        ("ampliacion", "900009", "2026-05-20", 7131.51), ("ajuste", None, "2026-05-28", None)]


def test_encodings_and_error_pages():
    latin = page("Compra Directa 1/2026", "Órgano | Ñandú", "Piñón", "").decode().replace("\ufeff", "").replace('charset="utf-8"', 'charset="latin1"')
    assert parse_detail(latin.encode("latin-1"), "1")["inciso"] == "Órgano"
    for junk in (b"", b"<html><body>Error 500</body></html>"):
        with pytest.raises(NotAPublication):
            parse_detail(junk, "1")


def test_buyer_without_agency():
    d = parse_detail(page("Convenio Marco 6/2026", "UNIDAD CENTRAL", "x", ""), "1")
    assert (d["inciso"], d["unidad_ejecutora"]) == ("UNIDAD CENTRAL", None)
