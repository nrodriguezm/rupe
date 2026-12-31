"""Identity-card (C.I.) masking of tool results.

The number of a natural person's document is not reachable at all: it lives in
`documentos_personales`, which `core._authorizer` refuses to read, and `proveedores.doc` holds an
opaque reference. This module covers what the source printed inside free text (objects, item
descriptions, names). Over-masking is preferred to leaking. Same patterns as the sister project.
"""
from __future__ import annotations

import re
import sqlite3
import threading
import time

MASK = "•••"
_CI_LABELED = re.compile(
    r"(?<![\w.])\[?(?:C\.[ ]?I\.?|CI|[Cc](?:[eé]|É)dula\]?(?:\s+\[?de\]?\s+\[?[Ii]dentidad)?|C[EÉ]DULA(?:\s+DE\s+IDENTIDAD)?)\]?(?![\w])"
    r"[\s:]*(?:(?:N(?:ro|RO|[º°o])?\.?\s?[º°]?|n[uú]mero)\s*)?:?\s*\[?\d[\d.\s]{3,10}\d\]?(?:\s?-\s?\d)?(?!\d)")
_CI_DOTTED_DV = re.compile(r"(?<![\d.])\d\.\d{3}\.\d{3}\s?-\s?\d(?!\d)")
_NUMBER = re.compile(r"(?<![\d.,/])\d(?:[.\s]?\d){6,7}(?:\s?-\s?\d)?(?![\d/]|[.,]\d)")
_TTL_SECONDS = 600
_lock = threading.Lock()
_known: dict = {"at": 0.0, "path": None, "digits": frozenset()}


def known_ci_digits(db_path=None) -> frozenset:
    """Every 8-digit C.I. in the database. Cached. Shorter forms are left to the patterns: publication
    ids have 7 digits and would be masked by coincidence."""
    from rupe.tools import core

    path = str(core._db_path(db_path))
    with _lock:
        if _known["path"] == path and time.monotonic() - _known["at"] < _TTL_SECONDS:
            return _known["digits"]
    try:
        conn = core.connect_ro(db_path)
        try:
            digits = frozenset(n for (n,) in conn.execute("select numero from documentos_personales where tipo_doc = 'CI'") if len(n) == 8)
        finally:
            conn.close()
    except (core.ToolError, sqlite3.Error):     # no database yet: the patterns still apply
        return frozenset()
    with _lock:
        _known.update(at=time.monotonic(), path=path, digits=digits)
    return digits


def mask_text(text: str, known: frozenset = frozenset()) -> str:
    if not any(ch.isdigit() for ch in text):
        return text
    text = _CI_DOTTED_DV.sub(MASK, _CI_LABELED.sub(f"C.I. {MASK}", text))
    if known:
        text = _NUMBER.sub(lambda m: MASK if re.sub(r"\D", "", m[0]) in known else m[0], text)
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
