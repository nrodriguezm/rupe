"""Text, amount and date normalization. `norm` gives the same shape as the sister project's."""
from __future__ import annotations

import re
import unicodedata
from datetime import date


def norm(text) -> str:
    """Uppercase without accents, whitespace collapsed."""
    if text is None:
        return ""
    decomposed = unicodedata.normalize("NFKD", str(text))
    return " ".join("".join(ch for ch in decomposed if not unicodedata.combining(ch)).upper().split())


_FORMAS = (("SOCIEDAD POR ACCIONES SIMPLIFICADAS?", "SAS"), ("SOCIEDAD ANONIMA SIMPLIFICADA", "SAS"),
           ("SOCIEDAD (?:DE )?RESPONSABILIDAD (?:LIMITADA|LTDA)", "SRL"), ("SOCIEDAD ANONIMA", "SA"), ("LIMITADA|LTDA", "SRL"))


def nombre_clave(nombre) -> str:
    """The key used to compare company names (steps in docs/coherence.md): `norm`, no punctuation, one way of
    writing each legal form. 'Pérez & Cía. S.A.' = 'PEREZ Y CIA SOCIEDAD ANONIMA' = 'PEREZ Y CIA SA'."""
    text = re.sub(r"['’‘`´]", "", str(nombre or ""))     # before norm, which turns a loose accent into a space
    text = " ".join(re.sub(r"[^A-Z0-9]+", " ", norm(text).replace("&", " Y ")).split())
    text = re.sub(r"\b(S A S|S R L|S A)$", lambda m: m[0].replace(" ", ""), text)      # before the next line: 'B S A' is 'B SA'
    text = re.sub(r"\b[A-Z](?: [A-Z])+\b", lambda m: m[0].replace(" ", ""), text)      # 'A N C A P' -> 'ANCAP'
    for pattern, short in _FORMAS:
        text = re.sub(rf"\b(?:{pattern})\b", short, text)
    return re.sub(r"\b(SAS|SRL|SA)(?: \1\b)+", r"\1", text)


def unir_iniciales(text) -> str:
    """`norm` without punctuation and with runs of initials joined: 'C.I.E.M.S.A.' = 'C I E M S A' = 'CIEMSA'."""
    words = " ".join(re.sub(r"[^A-Z0-9]+", " ", norm(text)).split())
    return re.sub(r"(?:^Y|\b[A-XZ])(?: [A-Z])* [A-XZ]\b", lambda m: m[0].replace(" ", ""), words)      # a Y elsewhere at an end is the conjunction


def clean(text) -> str:
    return " ".join((text or "").replace("\ufeff", "").split())


# The site prints one label per exchange-rate type; the currency is what matters here.
_MONEDAS = {
    "$": "UYU", "PESOS URUGUAYOS": "UYU", "UI": "UI", "UNIDAD INDEXADA": "UI",
    "UR": "UR", "UNIDAD REAJUSTABLE": "UR", "£": "GBP", "REAL": "BRL",
    "PESO ARGENTINO": "ARS", "PESO COLOMBIANO": "COP", "RAND SUDAFRICANO": "ZAR",
}


def moneda(label: str) -> str | None:
    """'$' -> UYU, 'U$S B' -> USD, ... An unknown label is kept, in capitals, never guessed."""
    key = norm(label)
    if not key:
        return None
    if key in _MONEDAS:
        return _MONEDAS[key]
    if key.startswith(("U$S", "US$", "USD", "DOLAR", "DLS")):
        return "USD"
    if key.startswith("EUR"):
        return "EUR"
    return key


_AMOUNT = re.compile(r"^(.*?)\s*(-?\s?\d[\d.]*(?:,\d+)?)$", re.S)
_QUANTITY = re.compile(r"^(-?\d[\d.]*(?:,\d+)?)\s*(.*)$", re.S)


def number(text: str) -> float:
    """'1.234.567,89' -> 1234567.89 (the site always uses . for thousands and , for decimals)."""
    return float(text.replace(" ", "").replace(".", "").replace(",", "."))


def amount(text: str | None) -> tuple[float | None, str | None, str | None]:
    """'U$S B 1.234,50' -> (1234.5, 'USD', 'U$S B')."""
    m = _AMOUNT.match(clean(text))
    if not m:
        return None, None, None
    return number(m[2]), moneda(m[1]), m[1] or None


def quantity(text: str | None) -> tuple[float | None, str | None]:
    m = _QUANTITY.match(clean(text))
    return (number(m[1]), m[2] or None) if m else (None, None)


_DATE = re.compile(r"(\d{2})/(\d{2})/(\d{4})(?:\s+(\d{2}:\d{2}))?")


def date_time(text: str | None) -> tuple[str | None, str | None]:
    """'21/03/2024 16:01hs' -> ('2024-03-21', '16:01'). A day that does not exist ('31/04/2026') is no date."""
    m = _DATE.search(text or "")
    try:
        return (date(int(m[3]), int(m[2]), int(m[1])).isoformat(), m[4]) if m else (None, None)
    except ValueError:
        return None, None
