"""Discovery: the site's RSS of publications for a range of dates.

Two lists (measured on the real site on 2027-01-02):
- CALLS (`ALL`, "Llamados"): purchases that had a published call, by the day of the CALL. The date printed in an entry is that of its
  outcome once there is one, so it may be months later than the day asked for.
- OUTCOMES (`ADJ`, "Adjudicaciones"): every outcome published that day, with or without a call, by the day of the outcome. The same as
  ARCE's yearly files except for the extensions, which are only linked from the page of their purchase."""
from __future__ import annotations

import html
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from lxml import etree

UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
LOCAL = timezone(timedelta(hours=-3))        # Uruguay, no daylight saving since 2015
FULL = 1000                                  # the plain feed never had more items: a list this long may be cut
_ID = re.compile(r"/id/(i?\d+)\b")
_STAMP = r"[^|]*?(\d\d)/(\d\d)/(\d{4})\s+(\d\d):(\d\d)"
_PUBLISHED, _MODIFIED = re.compile("Publicado:" + _STAMP), re.compile("Última Modificación:" + _STAMP)


class NotAFeed(ValueError):
    pass


@dataclass(frozen=True)
class Item:
    id: str
    publicado: datetime | None
    modificado: datetime | None      # never earlier than publicado


CALLS, OUTCOMES = "ALL", "ADJ"


def path(start: datetime, end: datetime, lista: str = CALLS) -> str:
    """The address that the site's own pages link, with a space (%20) in the dates: with a '+' it ignores the range and answers the latest 1,000."""
    a, b = (quote(t.strftime("%Y-%m-%d %H:%M:%S"), safe="") for t in (start, end))
    return f"/consultas/rss/tipo-pub/{lista}/tipo-fecha/PUB/orden/ORD_PUB/tipo-orden/DESC/rango-fecha/{a}_{b}"


def _stamp(match) -> datetime | None:
    if not match:
        return None
    d, m, y, hh, mm = map(int, match.groups())
    try:
        return datetime(y, m, d, hh, mm, tzinfo=LOCAL)
    except ValueError:
        return None


def parse(data: bytes) -> list[Item]:
    try:
        root = etree.fromstring(data.lstrip(b"\xef\xbb\xbf \r\n\t"), etree.XMLParser(recover=True, resolve_entities=False, no_network=True))
    except etree.XMLSyntaxError:
        root = None
    if root is None or root.tag != "rss":
        raise NotAFeed("the answer is not an RSS feed")
    out = {}
    for node in root.iterfind("./channel/item"):
        if m := _ID.search(node.findtext("link") or ""):
            text = html.unescape(node.findtext("description") or "")
            pub, mod = _stamp(_PUBLISHED.search(text)), _stamp(_MODIFIED.search(text))
            out[m[1]] = Item(m[1], pub, max((t for t in (pub, mod) if t), default=None))
    return list(out.values())
