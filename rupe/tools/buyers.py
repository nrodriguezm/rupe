"""Which buyer a question means: acronyms, whole words for short terms, and a list of near names when nothing matches."""
from __future__ import annotations

import difflib
import json
import re

from rupe.transforms.normalize import norm, unir_iniciales

# Acronym -> inciso_norm. Only the ones that denote a single buyer here.
_INCISOS = {
    "ADMINISTRACION NACIONAL DE USINAS Y TRASMISIONES ELECTRICAS": "UTE",
    "ADMINISTRACION DE LAS OBRAS SANITARIAS DEL ESTADO": "OSE",
    "ADMINISTRACION NACIONAL DE COMBUSTIBLE, ALCOHOL Y PORTLAND": "ANCAP",
    "ADMINISTRACION NACIONAL DE TELECOMUNICACIONES": "ANTEL",
    "ADMINISTRACION DE SERVICIOS DE SALUD DEL ESTADO": "ASSE",
    "ADMINISTRACION NACIONAL DE PUERTOS": "ANP",
    "ADMINISTRACION DE LOS FERROCARRILES DEL ESTADO": "AFE",
    "ADMINISTRACION NACIONAL DE EDUCACION PUBLICA": "ANEP",
    "AGENCIA NACIONAL DE VIVIENDA": "ANV",
    "BANCO DE PREVISION SOCIAL": "BPS",
    "BANCO DE LA REPUBLICA DEL URUGUAY": "BROU",
    "BANCO DE SEGUROS DEL ESTADO": "BSE",
    "BANCO CENTRAL DEL URUGUAY": "BCU",
    "BANCO HIPOTECARIO DEL URUGUAY": "BHU",
    "FISCALIA GENERAL DE LA NACION": "FGN",
    "INSTITUTO DEL NINO Y ADOLESCENTE DEL URUGUAY": "INAU",
    "INSTITUTO NACIONAL DE INCLUSION SOCIAL ADOLESCENTE": "INISA",
    "INSTITUTO NACIONAL DE CARNES": "INAC",
    "INSTITUTO URUGUAYO DE METEOROLOGIA": "INUMET",
    "INTENDENCIA DE MONTEVIDEO": "IMM IM",
    "JUNTA DE TRANSPARENCIA Y ETICA PUBLICA": "JUTEP",
    "MINISTERIO DE AMBIENTE": "MA",
    "MINISTERIO DE DEFENSA NACIONAL": "MDN",
    "MINISTERIO DE DESARROLLO SOCIAL": "MIDES",
    "MINISTERIO DE ECONOMIA Y FINANZAS": "MEF",
    "MINISTERIO DE EDUCACION Y CULTURA": "MEC",
    "MINISTERIO DE GANADERIA, AGRICULTURA Y PESCA": "MGAP",
    "MINISTERIO DE INDUSTRIA, ENERGIA Y MINERIA": "MIEM",
    "MINISTERIO DE RELACIONES EXTERIORES": "MRREE MRE",
    "MINISTERIO DE SALUD PUBLICA": "MSP",
    "MINISTERIO DE TRABAJO Y SEGURIDAD SOCIAL": "MTSS",
    "MINISTERIO DE TRANSPORTE Y OBRAS PUBLICAS": "MTOP",
    "MINISTERIO DE TURISMO": "MINTUR",
    "MINISTERIO DE VIVIENDA Y ORDENAMIENTO TERRITORIAL": "MVOT MVOTMA",
    "MINISTERIO DEL INTERIOR": "MI",
    "TRIBUNAL DE LO CONTENCIOSO ADMINISTRATIVO": "TCA",
    "UNIDAD REGULADORA DE SERVICIOS DE COMUNICACIONES": "URSEC",
    "UNIDAD REGULADORA DE SERVICIOS DE ENERGIA Y AGUA": "URSEA",
    "UNIVERSIDAD DE LA REPUBLICA": "UDELAR",
    "UNIVERSIDAD TECNOLOGICA DEL URUGUAY": "UTEC",
}
_UNIDADES = {"DIRECCION GENERAL IMPOSITIVA": "DGI", "OFICINA DE PLANEAMIENTO Y PRESUPUESTO": "OPP",
             "AGEN.P/DES.DEL GOB.DE GEST.ELECTR.Y SOC.INFORM.Y DEL CONOC.": "AGESIC"}
ALIASES = {a: (column, name) for column, names in (("inciso_norm", _INCISOS), ("unidad_norm", _UNIDADES))
           for name, acronyms in names.items() for a in acronyms.split()}
_DEPARTAMENTOS = ("ARTIGAS", "CANELONES", "CERRO LARGO", "COLONIA", "DURAZNO", "FLORES", "FLORIDA", "LAVALLEJA", "MALDONADO", "MONTEVIDEO", "PAYSANDU",
                  "RIO NEGRO", "RIVERA", "ROCHA", "SALTO", "SAN JOSE", "SORIANO", "TACUAREMBO", "TREINTA Y TRES")
_INTENDENCIA = re.compile(rf"(?:IMM?|INTENDENCIA(?: MUNICIPAL| DEPARTAMENTAL)?)(?: DE)? ({'|'.join(_DEPARTAMENTOS)})")
SHORT = 4                                    # a term this short must be a whole word: OSE is not in SAN JOSE
NEAR = 0.6                                   # how much of a whole name must be alike to suggest it
_MARKS = re.compile(r"[.,;:()/\"'-]")


def named(text: str) -> tuple[str, str] | None:
    """(column, value) when the text is an acronym or an intendencia."""
    key = " ".join(re.sub(r"[^A-Z0-9]+", " ", unir_iniciales(text)).split())
    key = re.sub(r"^(?:LA|EL) ", "", key)
    if found := _INTENDENCIA.fullmatch(key):
        return "inciso_norm", f"INTENDENCIA DE {found[1]}"
    return ALIASES.get(key)


def condition(conn, text: str, prefix: str = "") -> tuple[str | None, list, str | None]:
    """SQL for the buyers that `text` means (None: nobody), its parameters, and the name it was read as (None when it was a search by words).

    The words are compared with the few hundred names, not with every award line: that takes longer than a query may."""
    if found := named(text):
        known = conn.execute(f"select 1 from compras where {found[0]} = ? limit 1", (found[1],)).fetchone()
        return (f"{prefix}{found[0]} = ?" if known else None), [found[1]], found[1]
    key = re.sub(r"\b[A-Z](?:\.[A-Z])+\b\.?", lambda m: m[0].replace(".", ""), norm(text))      # A.S.S.E.
    words = list(dict.fromkeys(_MARKS.sub(" ", key).split()))

    def means(word, inciso, unidad, full) -> bool:
        alias = ALIASES.get(word)                 # 'hospital maciel asse'
        if alias and alias[1] == (inciso if alias[0] == "inciso_norm" else unidad):
            return True
        return f" {word} " in full if alias or len(word) <= SHORT else word in full

    names = [tuple(r) for r in conn.execute("select distinct inciso_norm, unidad_norm from compras where inciso_norm is not null and unidad_norm is not null")]
    pairs = [(i, u) for i, u in names if words and all(means(w, i, u, " " + " ".join(_MARKS.sub(" ", f"{i} {u}").split()) + " ") for w in words)]
    if not pairs:
        return None, [], None
    return f"({prefix}inciso_norm, {prefix}unidad_norm) in (select value ->> 0, value ->> 1 from json_each(?))", [json.dumps(pairs)], None


def near(conn, text: str, n: int = 6) -> list[str]:
    """Names of buyers that look like the text, for the error message: they share a word, or most of their letters. None is better than an unrelated one."""
    key = norm(text)[:200]
    if len(key) <= SHORT + 2 and (close := difflib.get_close_matches(key, ALIASES, n, 0.6)):
        return [f"{a} ({ALIASES[a][1]})" for a in close]
    names = [r[0] for r in conn.execute("select distinct inciso_norm from compras where inciso_norm is not null")]
    words = [w for w in re.findall(r"\w+", key) if len(w) > SHORT]
    scored = [(-sum(w in name or bool(difflib.get_close_matches(w, re.findall(r"\w+", name), 1, 0.8)) for w in words),
               -difflib.SequenceMatcher(None, key, name).ratio(), name) for name in names]
    return [name for shared, alike, name in sorted(scored) if shared or -alike >= NEAR][:n]
