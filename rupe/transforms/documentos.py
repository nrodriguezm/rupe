"""Supplier documents: RUT as 12-digit text, everything else kept apart with its type."""
from __future__ import annotations

import re

from rupe.transforms.normalize import nombre_clave, norm

_WEIGHTS = (4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)

# Label printed by the site (normalized) -> tipo_doc
TIPOS = {
    "RUT": "RUT", "CEDULA": "CI", "CEDULA EXTRANJERA": "CI_EXTRANJERA", "PASAPORTE": "PASAPORTE", "NIE": "NIE",
    "GENERICO": "GENERICO", "EMPRESA EXTRANJERA": "EMPRESA_EXTRANJERA", "PROPIO DE TESORERIA": "TESORERIA",
}
# Documents of natural persons (GENERICO is undefined in the source: treated as one). Their number
# is stored only in documentos_personales, which no query tool can read.
# EXTRANJERO: any foreign number of the register, which does not say whether it is a company's or a person's.
PERSONALES = frozenset({"CI", "CI_EXTRANJERA", "PASAPORTE", "NIE", "GENERICO", "OTRO", "EXTRANJERO"})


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


def personal_reference(conn, tipo: str, numero: str) -> str:
    """Store the number where no query tool can read it and return its opaque reference 'P-<n>'."""
    conn.execute("insert or ignore into documentos_personales (tipo_doc, numero) values (?,?)", (tipo, numero))
    return f"P-{conn.execute('select id from documentos_personales where tipo_doc=? and numero=?', (tipo, numero)).fetchone()[0]}"


def ci_valida(numero: str) -> bool:
    """Check digit of a Uruguayan identity card (6 to 8 digits, the last one is the check digit)."""
    if not (numero.isdigit() and 6 <= len(numero) <= 8):
        return False
    digits = [int(c) for c in numero.zfill(8)]
    return (10 - sum(a * b for a, b in zip(digits, (2, 9, 8, 7, 6, 3, 4))) % 10) % 10 == digits[7]


def documento_registro(pais: str, numero: str) -> tuple[str, str]:
    """Type and number of a register row, whose file prints only the number."""
    numero = "".join(numero.split())
    if norm(pais) not in ("URUGUAY", "UY"):
        return "EXTRANJERO", numero
    if rut := normalize_rut(numero):
        return "RUT", rut
    return ("CI" if ci_valida(numero) else "OTRO"), numero


_DOC = re.compile(r"^\(?\s*(" + "|".join(sorted(
    ("RUT", "Cédula Extranjera", "Cédula", "Pasaporte", "NIE", "Genérico", "Empresa Extranjera", "Propio de Tesorería"),
    key=len, reverse=True)) + r")\s+(.*?)\s*\)?$", re.S)


def parse_documento(text: str) -> tuple[str, str]:
    """'(RUT 219999990011)' -> ('RUT', '219999990011')."""
    m = _DOC.match(text.strip())
    if m:
        return documento(m[1], m[2])
    return "OTRO", text.strip().strip("()").strip()


def _rut(numero: str) -> tuple[str, str]:
    """What the source calls a RUT. One as short as a C.I. is treated as a person's document: it must not be readable."""
    if rut := normalize_rut(numero):
        return "RUT", rut
    return ("RUT" if len(re.sub(r"\D", "", numero)) > 8 else "OTRO"), numero


def documento(tipo: str, numero: str) -> tuple[str, str]:
    tipo_doc = TIPOS.get(norm(tipo), "OTRO")
    numero = " ".join(numero.split())
    if tipo_doc == "RUT":
        return _rut(numero)
    if tipo_doc == "CI":
        return "CI", re.sub(r"\D", "", numero) or numero
    return tipo_doc, numero


# Prefix of the official files ('R/219999990011') -> tipo_doc. Anything else is treated as a person's document.
_LETRAS = {"R": "RUT", "C": "CI", "E": "CI_EXTRANJERA", "P": "PASAPORTE", "N": "NIE", "G": "GENERICO", "X": "EMPRESA_EXTRANJERA", "T": "TESORERIA"}


def documento_ocds(identificador: str) -> tuple[str, str]:
    """'R/219999990011' -> ('RUT', '219999990011')."""
    letra, barra, numero = identificador.partition("/")
    if not barra:
        return "OTRO", " ".join(identificador.split())
    tipo, numero = _LETRAS.get(letra.strip().upper(), "OTRO"), " ".join(numero.split())
    if tipo == "RUT":
        return _rut(numero)
    if tipo == "CI":
        return tipo, re.sub(r"\D", "", numero) or numero
    return tipo, numero


# ---------------------------------------------------------------- is this supplier a natural person?

# A legal form. Left out: CIA, a surname too, and AG, BV, NV, SL, SPA, as likely two initials. 'SA' counts inside a name ('X SA EN LIQUIDACION'),
# but not as its first word, where it is the surname, unless written 'S A'.
_FORMAS = frozenset("SA SAIC SAS SRL LTDA LIMITADA SC SCA SCS SAU INC LLC LTD CORP GMBH PLC ANONIMA SOCIEDAD SRLTDA COLECTIVA COMANDITA GIE SUCURSAL".split())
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


# Also surnames or given names in the register: on their own they prove nothing.
_AMBIGUAS = frozenset("CAMARA IGLESIA CAJA BANCO URUGUAY CORREO JUNTA CONGRESO".split())
_MAS_ORG = frozenset("""
    VIVIENDA VIVIENDAS DEPORTIVO DEPORTIVA ATLETICO ATLETICA CULTURAL VECINAL SINDICAL EDIFICIO CONDOMINIO COPROPIEDAD CONFEDERACION
    AGRUPACION LIGA UNIDAD SECRETARIA OFICINA PROGRAMA EMBAJADA ESCUELA LICEO MUSEO BIBLIOTECA PARROQUIA OBISPADO DIOCESIS HOGAR
    COORDINADORA PLENARIO FOMENTO AGROPECUARIA AGRARIA JUBILADOS PENSIONISTAS FUNCIONARIOS TRABAJADORES VECINOS PVS CAIF
    DEPARTAMENTAL HOTELERA INDUSTRIA COMERCIO TURISMO EVANGELICA CATOLICA BIBLICA PENTECOSTAL NOTARIAL
    JEFATURA COMANDO IAMPP ASOC NACIONES COLECTIVO
    JUBILACIONES SEGUROS PREVISION NACION HIPOTECARIO REPUBLICA EMPRESARIAL INMOBILIARIA INGENIERIA PRODUCCIONES ROTARY ACADEMIA CINEMATECA MUTUAL AEREA
""".split())
# Found flagged in the register of November 2026, each with every name that has it read: none is a surname, a given name or a trade of one person.
# Left out for that reason: RADIO, JARDIN, DAMAS, FONDO, CASA, SALUD, UNION, URUGUAYA; and ABOGADOS, FERRETERIA or FLORERIA, which one person can be.
_NO_DE_PERSONA = frozenset("""
    ACREDITACION AGREMIACION AMIGOS ASILO ATENCION BENEFICENCIA CIRCO COMITE COMUNIDAD COMUNITARIA CONGREGACION CORPORATION CULTURA CULTURALES
    DEPORTES DESARROLLO DISCAPACITADOS EDUCACION EDUCATIVA EDUCATIVO ESCRITORES EXPORTADORES FUTBOL GUARDERIA INDUSTRIAS INFANCIA INFANTIL INICIATIVA
    INICIATIVAS INSTITUT INTENDENTES INVESTIGACION ISRAELITA LATINOAMERICANA LATINOAMERICANO MUJERES NINOS ODONTOLOGOS ORGANISMO PRODUCTORES PROMOCION
    PROMOCIONAL REHABILITACION RUGBY SCOUTS SOCIAL TEATRO TRABAJO UDELAR UNIDOS URUGUAYAS URUGUAYOS
""".split())
_SEGURAS = (_ORG | _MAS_ORG | _NO_DE_PERSONA) - _AMBIGUAS
# 'COOPERTIVA', 'COOPEARTIVA', 'COOPERATVIA': the register misspells it, but a name that only begins like it (COOPER) stays out.
_FRASES = re.compile(r"\bY CIA\b|^CRUZ ROJA\b|\bCOOP[A-Z]*(?:TIV|TVI)A|\b(?:DEL|PARA) URUGUAY$|\bEN COM POR ACCIONES\b")


def es_organizacion(nombre: str) -> bool:
    """True only when the name says so: a legal form or a word of organisations that is not a surname too."""
    key = nombre_clave(re.sub(r"^\W*(?:(?:DE|DA) )?S[AÁ] ", "", nombre or "", flags=re.I))
    return any(w in _FORMAS or w in _SEGURAS for w in key.split()) or bool(_FRASES.search(key))


# The source does not say what these are: consortia and foreign companies have them too. The number stays hidden all the same.
_INDEFINIDOS = frozenset({"GENERICO", "OTRO"})


def posible_persona_fisica(tipo_doc: str, nombre: str) -> int:
    """1 unless the name says that this is an organisation (`es_organizacion`) or is a single word. Over-flagging is the safe side: the RUT of who
    is flagged is not served. Neither a digit nor a word that is also a surname (CAMARA, BANCO) proves anything. Sole proprietors trade under their
    own name with a RUT."""
    if tipo_doc in PERSONALES and not (tipo_doc in _INDEFINIDOS and es_organizacion(nombre)):
        return 1
    if tipo_doc != "RUT" or es_organizacion(nombre):
        return 0
    return int(len(_tokens(nombre)) >= 2)
