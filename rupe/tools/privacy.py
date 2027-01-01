"""Identity-card (C.I.) masking of tool results.

The number of a natural person's document lives in `documentos_personales`, which `core._authorizer` refuses to read and
the copy that the HTTP server serves does not hold; `proveedores.doc` has an opaque reference. This module covers what the
source printed inside free text (objects, item descriptions, names). `rupe publish` applies it to the served copy, because a
query can rewrite a number before a result is masked; masking the results is a second layer. Over-masking is preferred to leaking. Same patterns as the sister project.
"""
from __future__ import annotations

import re
import sqlite3
import threading
import time

from rupe.transforms.documentos import ci_valida

MASK = "•••"
_CI_LABELED = re.compile(
    r"(?<![\w.])\[?(?:C\.[ ]?I\.?|CI|C[eé]dula\]?(?:\s+\[?de\]?\s+\[?identidad)?)\]?(?![^\W\d])"
    r"[\s:.]*(?:(?:n[uú]mero|n(?:ro|[º°o])?\.?\s?[º°]?)\s*)?:?\s*\[?\d[\d.\s]{3,10}\d\]?(?:\s?-\s?\d)?(?!\d)", re.I)
_CI_DOTTED_DV = re.compile(r"(?<!\d)(?<!\d[.,])(?:\d\.\d{3}\.\d{3}|\d{2,3}\.\d{3})\s?-\s?\d(?!\d)")
_NUMBER = re.compile(r"(?<![\d.,/])\d(?:[.\s]?\d){5,7}(?:\s?[-/]\s?\d)?(?![\d/]|[.,]\d)")
_CI_DASHED = re.compile(r"(?<![\d/])(?<!\d[.,])\d{6,7}\s?-\s?\d(?![\d/-])")       # no label and no dots: only with the right check digit
_TTL_SECONDS = 600
_lock = threading.Lock()
_known: dict = {"at": 0.0, "path": None, "digits": frozenset()}


def known_ci_digits(db_path=None) -> frozenset:
    """Every C.I. in the database. Cached. Empty for the copy of `rupe publish`, which holds none. An error is raised, not
    swallowed: without the list nothing may be returned as if it were masked."""
    from rupe.tools import core

    path = str(core._db_path(db_path))
    with _lock:
        if _known["path"] == path and time.monotonic() - _known["at"] < _TTL_SECONDS:
            return _known["digits"]
    try:
        conn = core.connect_ro(db_path)
        try:
            names = {r[0] for r in conn.execute("select name from sqlite_master where type = 'table'")}
            if core.PUBLIC_MARK in names and not names & core.INTERNAL_TABLES:
                digits = frozenset()
            else:        # OTRO: numbers that fail the check digit, and those the source called a RUT
                digits = frozenset(d for (n,) in conn.execute("select numero from documentos_personales where tipo_doc in ('CI', 'OTRO')")
                                   if 6 <= len(d := re.sub(r"\D", "", n)) <= 8)
        finally:
            conn.close()
    except (core.ToolError, sqlite3.Error) as exc:
        raise core.ToolError("masking_unavailable", f"the list of C.I. numbers cannot be read: {exc}", "try again") from None
    with _lock:
        _known.update(at=time.monotonic(), path=path, digits=digits)
    return digits


def mask_text(text: str, known: frozenset = frozenset()) -> str:
    if not any(ch.isdigit() for ch in text):
        return text
    text = _CI_DOTTED_DV.sub(MASK, _CI_LABELED.sub(f"C.I. {MASK}", text))
    text = _CI_DASHED.sub(lambda m: MASK if ci_valida(re.sub(r"\D", "", m[0])) else m[0], text)
    if known:
        # a bare number of 6 or 7 digits is as likely a publication id: those need to be written as a C.I.
        text = _NUMBER.sub(lambda m: MASK if (d := re.sub(r"\D", "", m[0])) in known and (len(d) == 8 or not m[0].isdigit()) else m[0], text)
    return text


def mask_result(value, known: frozenset = frozenset()):
    """Copy of a tool result with C.I. numbers masked in every string."""
    if isinstance(value, str):
        return mask_text(value, known)
    if isinstance(value, dict):
        return {k: mask_result(v, known) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [mask_result(v, known) for v in value]
    return value
