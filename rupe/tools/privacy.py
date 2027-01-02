"""Identity-card (C.I.) masking of tool results.

The number of a natural person's document lives in `documentos_personales`, which `core._authorizer` refuses to read and
the copy that the HTTP server serves does not hold; `proveedores.doc` has an opaque reference. This module covers what the
source printed inside free text (objects, item descriptions, names). `rupe publish` applies it to the served copy, because a
query can rewrite a number before a result is masked; masking the results is a second layer. Over-masking is preferred to leaking. Same patterns as the sister project.
With RUPE_MASK=0 (`settings.MASK`) nothing here is applied, neither to the copy nor to the results.
"""
from __future__ import annotations

import re
import sqlite3
import threading
import time
from functools import lru_cache
from urllib.parse import unquote

from rupe.transforms.documentos import ci_valida

MASK = "•••"
_CI_LABELED = re.compile(
    r"(?<!\w)\[?(?:C\.[ ]?I\.?|CI|C[eé]d\.|C[eé]dula\]?(?:\s{1,3}\[?de\]?\s{1,3}\[?identidad)?)\]?(?![^\W\d])"
    r"[\s:.=/–-]{0,5}(?:(?:n[uú]mero|n(?:ro|[º°o])?\.?\s?[º°]?)[\s:.]{0,4})?\[?\d[\d.\s]{3,10}\d\]?(?:\s?[-–/]\s?\d)?(?!\d)", re.I)
_CI_DOTTED_DV = re.compile(r"(?<!\d)(?<!\d[.,])(?:\d\.\d{3}\.\d{3}|\d{2,3}\.\d{3})\s?[-–/]\s?\d(?!\d)")
_NUMBER = re.compile(r"(?<![\d.,/])\d(?:[.\s]?\d){5,7}(?:\s?[-–/]\s?\d)?(?![\d/]|[.,]\d)")
_CI_DASHED = re.compile(r"(?<![\d/])(?<!\d[.,])\d{6,7}\s?[-–]\s?\d(?![\d/-])")
_IN_ADDRESS = re.compile(r"(?<!\d)\d(?:[._\s-]?\d){5,7}(?!\d)")       # no label and no dots: only with the right check digit
_CI_IN_FILE_NAME = re.compile(r"(?<![^\W\d_])(c\.?i\.?|c[eé]d(?:ula)?)([\s._-]{1,3})\d(?:[._\s-]?\d){5,7}(?!\d)", re.I)        # ci_1234567.pdf
_TTL_SECONDS = 600
_lock = threading.Lock()
_known: dict = {"at": 0.0, "path": None, "digits": frozenset()}


def known_ci_digits(db_path=None) -> frozenset:
    """Every C.I. in the database. Cached. Empty, and looked at each time, for the copy of `rupe publish`, which holds none. An error is raised, not
    swallowed: without the list nothing may be returned as if it were masked."""
    from rupe.tools import core

    path = str(core._db_path(db_path))
    with _lock:
        if _known["digits"] and _known["path"] == path and time.monotonic() - _known["at"] < _TTL_SECONDS:
            return _known["digits"]
    try:
        conn = core.connect_ro(db_path)
        try:
            names = {r[0] for r in conn.execute("select name from sqlite_master where type = 'table'")}
            if core._copy_is_masked(conn) is False:
                raise core.ToolError("masking_unavailable", "this copy was published with the masking off, and has no list of the numbers to mask", "run `rupe publish` again, without RUPE_MASK=0")
            if core.PUBLIC_MARK in names and not names & core.INTERNAL_TABLES:
                digits = frozenset()
            else:        # every type: the source files C.I. numbers under the others too
                digits = frozenset(d for (n,) in conn.execute("select numero from documentos_personales ")
                                   if 6 <= len(d := re.sub(r"\D", "", n)) <= 8)
        finally:
            conn.close()
    except (core.ToolError, sqlite3.Error) as exc:
        if getattr(exc, "type", None) == "masking_unavailable":
            raise
        raise core.ToolError("masking_unavailable", f"the list of C.I. numbers cannot be read: {exc}", "try again") from None
    with _lock:
        _known.update(at=time.monotonic(), path=path, digits=digits)
    return digits


@lru_cache(maxsize=2)
def _bodies(known: frozenset) -> frozenset:
    """The numbers without their check digit, which anyone can work out."""
    return frozenset(d[:-1] for d in known if len(d) == 8)


def mask_name(text: str, known: frozenset = frozenset()) -> str:
    return _NUMBER.sub(lambda m: MASK if re.sub(r"\D", "", m[0]) in known else m[0], mask_text(text, known))


def mask_address(text: str, known: frozenset = frozenset()) -> str:
    """A C.I. written as one anywhere in an address, and a known number. Ids of 7 digits stay unless written as a C.I."""
    def one(m):
        d = re.sub(r"\D", "", m[0])
        return MASK if d in known and (len(d) == 8 or not m[0].isdigit()) or re.search(r"[.\s]", m[0]) and d in _bodies(known) else m[0]

    def mask(t):
        return _IN_ADDRESS.sub(one, _CI_IN_FILE_NAME.sub(rf"\1\2{MASK}", mask_text(t)))

    plain = unquote(text)               # in 'CI%201234567' the 20 is a space
    return mask(text) if plain == text or mask(plain) == plain else mask(plain)


def mask_text(text: str, known: frozenset = frozenset()) -> str:
    if not any(ch.isdigit() for ch in text):
        return text
    text = _CI_DOTTED_DV.sub(MASK, _CI_LABELED.sub(f"C.I. {MASK}", text))
    text = _CI_DASHED.sub(lambda m: MASK if ci_valida(re.sub(r"\D", "", m[0])) else m[0], text)
    if known:
        # a bare number of 6 or 7 digits is as likely a publication id: those need to be written as a C.I.
        def one(m):
            d = re.sub(r"\D", "", m[0])
            written = not m[0].isdigit()          # with dots, spaces or a dash
            return MASK if d in known and (len(d) == 8 or written) or written and d in _bodies(known) else m[0]

        text = _NUMBER.sub(one, text)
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
