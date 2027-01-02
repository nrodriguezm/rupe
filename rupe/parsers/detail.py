"""Parser of a publication page of comprasestatales.gub.uy (/consultas/detalle/id/<id>).

Pure: bytes in, dict out. Two kinds of page share one template: the call (`llamado`) and its outcome
(`resultado`: awarded, deserted, annulled or rejected). Contact names, e-mails and phones are
printed on the page and are deliberately not extracted.
"""
from __future__ import annotations

import re

from lxml import html

from rupe.transforms import documentos
from rupe.transforms.normalize import amount, clean, date_time, moneda, norm, quantity

PARSER_VERSION = "detail-v1"

ESTADOS = {
    "ADJUDICADA TOTALMENTE": "adjudicada_totalmente", "ADJUDICADA PARCIALMENTE": "adjudicada_parcialmente",
    "DECLARADA SIN EFECTO": "sin_efecto", "DECLARADA DESIERTA": "desierta",
    "TODAS LAS OFERTAS RECHAZADAS": "ofertas_rechazadas",
}
_ADJUNTOS = {"/Pliegos/": "pliego", "/Aclaraciones/": "aclaracion"}


class NotAPublication(ValueError):
    """The file is not a publication page (error page, truncated download)."""


def decode(data: bytes) -> str:
    """UTF-8 (with stray BOMs in the middle); Latin-1 only if it is not valid UTF-8."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    return text.replace("\ufeff", "")


def _cls(name: str) -> str:
    return f"contains(concat(' ', normalize-space(@class), ' '), ' {name} ')"


def _text(node) -> str:
    return clean(node.text_content()) if node is not None else ""


def _first(nodes):
    return nodes[0] if nodes else None


def _pairs(ul) -> dict[str, str]:
    """<li>Label:</li><li><strong>value</strong></li> ... -> {label: value}"""
    items = [_text(li) for li in ul.findall("li")]
    return {items[i].rstrip(":").strip(): items[i + 1] for i in range(0, len(items) - 1, 2)}


def _own_text(h3) -> str:
    """Item description: the text of the <h3> outside its <span> children."""
    return clean((h3.text or "") + " ".join(child.tail or "" for child in h3))


def _items(root) -> list[dict]:
    """One entry per item and supplier (calls have no supplier)."""
    out = []
    for box in root.xpath(f"//div[{_cls('paginator-items')}]"):
        base: dict = {"item_nro": None, "descripcion": None, "cod_articulo": None, "caracteristicas": None}
        rows: list[dict] = []
        current: dict | None = None
        for node in box.iter("h3", "h4", "ul", "table"):
            classes = (node.get("class") or "").split()
            if node.tag == "h3":
                title = _first(node.xpath(f"./span[{_cls('buy-item-title-small')}]"))
                if title is None:
                    continue      # headings of the purchase-order pop-up repeat the item
                m = re.search(r"\d+", _text(title))
                base["item_nro"] = int(m[0]) if m else None
                base["descripcion"] = _own_text(node) or None
                code = _first(node.xpath(f"./span[{_cls('cod-art')}]"))
                base["cod_articulo"] = _text(code).strip("()").replace("Cód. Artículo ", "") or None
            elif node.tag == "h4" and "provider-name" in classes:
                tipo, doc = documentos.parse_documento(_text(node.find("span")))
                current = {"tipo_doc": tipo, "doc": doc, "nombre": _text(node.find("strong"))}
                rows.append(current)
            elif node.tag == "ul" and "list-inline" in classes:
                if current is None:
                    current = {}
                    rows.append(current)
                current.update(_item_values(_pairs(node)))
            elif node.tag == "table" and "features-table" in classes:
                feats = [": ".join(_text(td) for td in tr.findall("td")) for tr in node.iter("tr") if tr.find("td") is not None]
                base["caracteristicas"] = "; ".join(f for f in feats if f) or None
        for row in rows or [{}]:
            out.append({**base, **row})
    return out


def _pages(root) -> int:
    """Highest page number linked under the lines (100 per page). On long lists it is a window, not the total."""
    return max((int(n) for n in re.findall(r"/page/(\d+)", " ".join(root.xpath("//div[@id='pagination']//a/@href")))), default=1)


def page_items(data: bytes) -> tuple[list[dict], int]:
    """Lines and highest page number of a further page of lines (/consultas/items/id/<id>/page/<n>). Its layout was
    never seen: this expects the boxes of the first page and returns no lines when there are none."""
    root = html.fromstring(decode(data) or "<html/>")
    return _items(root), _pages(root)


def _item_values(pairs: dict[str, str]) -> dict:
    out: dict = {}
    for label, value in pairs.items():
        key = norm(label)
        if key == "CANTIDAD":
            out["cantidad"], out["unidad"] = quantity(value)
        elif key == "PRECIO UNITARIO SIN IMPUESTOS":
            out["precio_unitario"], out["moneda"], out["moneda_orig"] = amount(value)
        elif key == "MONTO TOTAL CON IMPUESTOS":
            total, cur, orig = amount(value)
            out["monto_total"] = total
            if cur:
                out["moneda"], out["moneda_orig"] = cur, orig
        elif key == "MONEDA":
            out.setdefault("moneda", moneda(value))
            out.setdefault("moneda_orig", value)
        elif key == "VARIACION":
            out["variacion"] = value
        elif key == "REGIMEN DE PREFERENCIA":
            out["regimen_preferencia"] = value
    return out


def _table(root, caption_prefix: str) -> list:
    for table in root.iter("table"):
        if norm(_text(table.find("caption"))).startswith(caption_prefix):
            return [tr for tr in table.iter("tr") if tr.find("td") is not None]
    return []


def parse_detail(data: bytes, external_id: str) -> dict:
    root = html.fromstring(decode(data) or "<html/>")
    h2 = _first([h for h in root.iter("h2") if h.xpath(f"./span[{_cls('small')}]")])
    if h2 is None:
        raise NotAPublication("no publication heading")
    heading = clean(h2.text)
    m = re.match(r"^(.*?)\s+(\S*\d\S*)$", heading)
    tipo, numero = (m[1], m[2]) if m else (heading, None)
    year = re.search(r"/(\d{4})$", numero or "")
    buyer = _text(h2.find("span"))
    inciso, _, unidad = (clean(p) for p in buyer.partition("|"))

    fields: dict[str, str] = {}
    for ul in root.xpath(f"//ul[{_cls('buy-detail-list')}]"):
        for label, value in _pairs(ul).items():
            fields.setdefault(norm(label), value)
    for node in root.xpath(f"//div[{_cls('h4')}][strong]"):
        if norm(node.text).startswith("FECHA PUBLICACION"):
            fields.setdefault("FECHA PUBLICACION", _text(node.find("strong")))

    es_resultado = "RESOLUCION" in fields
    fecha, hora = date_time(fields.get("FECHA PUBLICACION"))
    monto, mon, mon_orig = amount(fields.get("MONTO TOTAL DE LA COMPRA"))
    recepcion = re.search(r"Recepción de ofertas hasta:\s*([\d/]+\s+[\d:]+)", _text(root.find("body")))
    rec_fecha, rec_hora = date_time(recepcion[1]) if recepcion else (None, None)

    participantes = []
    for tr in _table(root, "PROVEEDORES PARTICIPANTES"):
        cells = [_text(td) for td in tr.findall("td")]
        if len(cells) >= 3:
            tipo_doc, doc = documentos.documento(cells[0], cells[1])
            participantes.append({"tipo_doc": tipo_doc, "doc": doc, "nombre": cells[2]})

    relaciones = []
    for tr in _table(root, "LISTA DE AMPLIACI"):
        cells, href = tr.findall("td"), _first(tr.xpath(".//a/@href")) or ""
        related = re.search(r"/id/(i?[0-9]+)(?![^/?#])", href)
        total, cur, _ = amount(_text(cells[-1]))
        label = _text(cells[0])
        relaciones.append({"tipo": "renovacion" if norm(label).startswith("RENOVA") else "ampliacion", "etiqueta": label,
                           "relacionada_id": related[1] if related else None,
                           "fecha": date_time(_text(cells[1]))[0] if len(cells) > 1 else None, "monto": total, "moneda": cur})
    for tr in _table(root, "LISTA DE AJUSTES"):
        cells = tr.findall("td")
        relaciones.append({"tipo": "ajuste", "etiqueta": _text(cells[0]), "relacionada_id": None,
                           "fecha": date_time(_text(cells[-1]))[0], "monto": None, "moneda": None})

    adjuntos, seen = [], set()
    for a in root.xpath("//a[starts-with(@href,'/Resoluciones/') or starts-with(@href,'/Pliegos/') or starts-with(@href,'/Aclaraciones/')]"):
        href = a.get("href")
        if href in seen:
            continue
        seen.add(href)
        kind = next((v for k, v in _ADJUNTOS.items() if href.startswith(k)), None)
        kind = kind or ("reiteracion_gasto" if "/reiter_" in href else "resolucion")
        size = a.getnext()
        adjuntos.append({"tipo": kind, "url": href, "nombre": href.rsplit("/", 1)[-1],
                         "tamano": _text(size).strip("()") or None if size is not None and size.tag == "span" else None})

    objeto = _first(root.xpath(f"//p[{_cls('buy-object')}]"))
    estado_txt = fields.get("RESOLUCION") if es_resultado else None
    return {
        "id": external_id, "clase": "resultado" if es_resultado else "llamado",
        "tipo_procedimiento": tipo, "numero": numero, "anio_compra": int(year[1]) if year else None,
        "inciso": inciso or None, "unidad_ejecutora": unidad or None,
        "objeto": _text(objeto) or None, "fecha_publicacion": fecha, "hora_publicacion": hora,
        "recepcion_ofertas": f"{rec_fecha} {rec_hora or ''}".strip() if rec_fecha else None,
        "estado": ESTADOS.get(norm(estado_txt), norm(estado_txt).lower().replace(" ", "_")) if es_resultado else "llamado",
        "numero_resolucion": fields.get("RESOLUCION NRO"),
        "fecha_resolucion": date_time(fields.get("FECHA RESOLUCION"))[0],
        "fecha_compra": date_time(fields.get("FECHA DE COMPRA"))[0],
        "monto_total": monto, "moneda": mon, "moneda_orig": mon_orig,
        "fondos_rotatorios": {"SI": 1, "NO": 0}.get(norm(fields.get("FONDOS ROTATORIOS"))),
        "paginas_items": _pages(root),
        "items": _items(root), "participantes": participantes, "relaciones": relaciones, "adjuntos": adjuntos,
    }
