"""Invented pages in the site's template. No name, number or document here is real."""
import os
from pathlib import Path

import pytest

BOM = "\ufeff"


def item(n, desc, supplier=None, doc="RUT 219999990016", qty="10,00 UNIDAD", price="$ 100,00", total="$ 1.220,00", extra=""):
    provider = (f'<div class="row"><h4 class="provider-name">Proveedor:&nbsp;<strong>{supplier}</strong>&nbsp;<span>({doc})</span></h4></div><hr/>'
                f'{extra}<ul class="list-inline"><li>Cantidad:</li><li><strong>{qty}</strong></li><li>Precio unitario sin impuestos:</li>'
                f'<li><strong>{price}</strong></li><li>Monto total con impuestos:</li><li><strong>{total}</strong></li></ul>') if supplier else (
                f'<ul class="list-inline"><li>Cantidad:</li><li><strong>{qty}</strong></li></ul>')
    return (f'<div class="row item paginator-items">{BOM}<div class="desc-item"><h3><span class="buy-item-title-small">Ítem Nº&nbsp;{n}</span>&nbsp; '
            f'{desc}&nbsp;<span class="cod-art">(Cód. Artículo 77)</span></h3>{provider}</div><table class="table features-table"><caption>'
            f'Características</caption><tbody><tr><td>Color</td><td><strong>VERDE</strong></td></tr></tbody></table></div>')


def field(label, value):
    return f'<ul class="list-inline buy-detail-list"><li class="col-md-6">{label}:</li><li class="col-md-6"><strong>{value}</strong></li></ul>'


def page(heading, buyer, objeto, well, items="", pagination="1 |", side=""):
    return (f'{BOM}<!DOCTYPE html><html><head><meta charset="utf-8"></head><body><h2>{heading}&nbsp;<span class="small">{buyer}</span></h2>'
            f'<p class="buy-object">{objeto}</p><div class="well">{well}</div>{side}{items}<div id="pagination">{pagination}</div></body></html>').encode()


def award_page(date="21&sol;03&sol;2026 16:01hs", estado="Adjudicada totalmente", total="$ 1.830,00", items=None, side="", **kw):
    well = (field("Fecha Publicación", date) + field("Resoluci&oacute;n", estado) + field("Resoluci&oacute;n Nro", "5&sol;2026")
            + field("Fecha de Compra", "20&sol;03&sol;2026") + field("Monto Total de la Compra", total) + field("Fondos Rotatorios", "No")
            + '<a href="/Resoluciones/acta_900001.pdf"><span>x</span></a><span class="small">&nbsp;(.pdf 60 Kb)</span>'
            + '<address>Persona Inventada<a href="mailto:nadie@example.org">nadie@example.org</a></address>')
    if items is None:
        items = (item(1, "TORNILLO FICTICIO", "FERRETERIA INVENTADA S A")
                 + item(2, "TUERCA FICTICIA", "PEREZ INEXISTENTE JUANA", "Cédula 99999999", total="$ 610,00"))
    participants = ('<table class="table"><caption>Proveedores participantes</caption><thead><tr><th>Tipo</th></tr></thead><tbody>'
                    '<tr><td>RUT</td><td>219999990016</td><td>FERRETERIA INVENTADA S A</td></tr>'
                    '<tr><td>Cédula</td><td>99999999</td><td>PEREZ INEXISTENTE JUANA</td></tr>'
                    '<tr><td>Empresa Extranjera</td><td>XX-12 34</td><td>FAKE IMPORTS INC</td></tr></tbody></table>')
    return page("Compra Directa D7&sol;2026", "Intendencia de Prueba | Dirección de Ensayos", "Compra de ferretería, contacto C.I. 1.234.567-8",
                well, items, side=participants + side, **kw)


def call_page(date="10&sol;04&sol;2026 15:05hs"):
    well = f'<div class="h4">Fecha Publicación:&nbsp;<strong>{date}</strong></div>' + field("Precio", "0,00")
    return page("Licitación Pública 9&sol;2026", "Ministerio Imaginario | Unidad Uno", "Ambulancias de utilería</p><p>Recepci&oacute;n de "
                "ofertas hasta:&nbsp;<strong>09&sol;06&sol;2026 13:00hs</strong>", well, item(10, "AMBULANCIA", qty="3,00 UNIDAD"))


def write(raw: Path, name: str, data: bytes, mtime: int) -> Path:
    path = raw / "detail/2026/04/01" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    os.utime(path, (mtime, mtime))
    return path


@pytest.fixture
def raw(tmp_path):
    root = tmp_path / "raw"
    write(root, "900001-aaaa.html", call_page(), 1000)          # superseded by the award below
    write(root, "900001-bbbb.html", award_page(), 2000)
    write(root, "900002-cccc.html", call_page(), 1000)
    write(root, "i900003-dddd.html", award_page(date="05&sol;07&sol;2024 09:00hs"), 1000)
    write(root, "900004-eeee.html", b"<html><body>Error 500</body></html>", 1000)
    return root


@pytest.fixture
def database(tmp_path, raw, monkeypatch):
    """A database built from the invented pages, set as the default one."""
    from rupe import db, settings
    from rupe.jobs import replay, suppliers

    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "rupe.db")
    conn = db.connect()
    replay.scan(conn, raw, workers=1)
    replay.parse(conn, raw, workers=1)
    suppliers.build(conn)
    yield conn
    conn.close()
