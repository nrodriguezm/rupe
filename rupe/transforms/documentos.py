"""Supplier documents: RUT as 12-digit text, everything else kept apart with its type."""
from __future__ import annotations

import re

from rupe.transforms.normalize import norm

_WEIGHTS = (4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)

# Label printed by the site (normalized) -> tipo_doc
TIPOS = {
    "RUT": "RUT", "CEDULA": "CI", "CEDULA EXTRANJERA": "CI_EXTRANJERA", "PASAPORTE": "PASAPORTE", "NIE": "NIE",
    "GENERICO": "GENERICO", "EMPRESA EXTRANJERA": "EMPRESA_EXTRANJERA", "PROPIO DE TESORERIA": "TESORERIA",
}
# Documents of natural persons (GENERICO is undefined in the source: treated as one). Their number
# is stored only in documentos_personales, which no query tool can read.
PERSONALES = frozenset({"CI", "CI_EXTRANJERA", "PASAPORTE", "NIE", "GENERICO", "OTRO"})


def rut_check_digit(first11: str) -> int | None:
    """Modulo-11 check digit; None when no digit is valid for these 11."""
    d = 11 - sum(int(c) * w for c, w in zip(first11, _WEIGHTS)) % 11
    return 0 if d == 11 else None if d == 10 else d


def rut_valido(rut: str) -> bool:
    return (len(rut) == 12 and rut.isdigit() and rut[2:8] != "000000"
            and rut_check_digit(rut[:11]) == int(rut[11]))


def normalize_rut(value) -> str | None:
    """12 digits, any punctuation removed. An 11-digit value is a RUT that lost its leading zero, but
    only when the check digit agrees. Anything else is not a RUT."""
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) == 12:
        return digits
    if len(digits) == 11 and rut_valido("0" + digits):
        return "0" + digits
    return None


_DOC = re.compile(r"^\(?\s*(" + "|".join(sorted(
    ("RUT", "Cédula Extranjera", "Cédula", "Pasaporte", "NIE", "Genérico", "Empresa Extranjera", "Propio de Tesorería"),
    key=len, reverse=True)) + r")\s+(.*?)\s*\)?$", re.S)


def parse_documento(text: str) -> tuple[str, str]:
    """'(RUT 219999990011)' -> ('RUT', '219999990011')."""
    m = _DOC.match(text.strip())
    if m:
        return documento(m[1], m[2])
    return "OTRO", text.strip().strip("()").strip()


def documento(tipo: str, numero: str) -> tuple[str, str]:
    tipo_doc = TIPOS.get(norm(tipo), "OTRO")
    numero = " ".join(numero.split())
    if tipo_doc == "RUT":
        return "RUT", normalize_rut(numero) or numero
    if tipo_doc == "CI":
        return "CI", re.sub(r"\D", "", numero) or numero
    return tipo_doc, numero


# ---------------------------------------------------------------- is this supplier a natural person?

_LEGAL = frozenset("SA SAS SRL LTDA LIMITADA CIA SC SCA SCS SAU INC LLC LTD CORP GMBH SL SPA BV NV AG PLC "
                   "ANONIMA SOCIEDAD SRLTDA".split())
_ORG = frozenset("""
    COMPANIA ONG COOPERATIVA COOPERATIVAS ASOCIACION FUNDACION CLUB MINISTERIO BANCO INSTITUTO INSTITUCION COMISION
    CONSORCIO UNIVERSIDAD FACULTAD FEDERACION SINDICATO CORPORACION AGENCIA ADMINISTRACION JUNTA TRIBUNAL PRESIDENCIA
    INTENDENCIA MUNICIPIO EMPRESA EMPRESAS GRUPO CENTRO COLEGIO HOSPITAL IGLESIA MOVIMIENTO CAMARA CONGRESO FIDEICOMISO
    SERVICIO SERVICIOS CONSTRUCCIONES CONSTRUCTORA TRANSPORTE TRANSPORTES URUGUAY NACIONAL INTERNACIONAL MUTUALISTA
    CIRCULO CONSEJO DIRECCION ORGANIZACION TALLER ESTUDIO IMPORTACIONES DISTRIBUIDORA COMERCIAL INDUSTRIAL LABORATORIO
    LABORATORIOS FARMACIA ADMINISTRADORA CAJA CORREO COOP
""".split())


def _tokens(nombre: str) -> list[str]:
    text = re.sub(r"[.,&/()\-]", " ", norm(re.sub(r"(?<=\b\w)\.(?=\w\b)", "", nombre or "")))
    # 'HNOS S A' -> 'HNOS SA': runs of single letters are one abbreviation
    text = re.sub(r"\b(?:[A-Z] )+[A-Z]\b", lambda m: m[0].replace(" ", ""), text)
    return text.split()


def posible_persona_fisica(tipo_doc: str, nombre: str) -> int:
    """1 unless something says this is not an individual (same negative rule as the sister project:
    over-flagging is the safe side). Sole proprietors trade under their own name with a RUT."""
    if tipo_doc in PERSONALES:
        return 1
    if tipo_doc != "RUT":
        return 0
    words = _tokens(nombre)
    if any(w in _LEGAL or w in _ORG for w in words) or any(ch.isdigit() for ch in nombre or ""):
        return 0
    return int(len(words) >= 2)
