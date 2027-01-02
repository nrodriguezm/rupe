"""The collector against a fake site on loopback. Nothing here reaches another host."""
import argparse
import os
import re
import stat
import subprocess
import sys
import threading
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

import pytest
from conftest import award_page, call_page, item

from rupe import cli, db, settings
from rupe.collector import client as client_module
from rupe.collector import feed, state
from rupe.collector.client import Blocked, LimitReached, PoliteClient, Refused, Trouble
from rupe.collector.robots import Robots
from rupe.jobs import collect, recoleccion, replay, suppliers

NOW = datetime(2026, 4, 20, 15, 0, tzinfo=UTC)
CAPTCHA = b"<html><body>Please solve this CAPTCHA to continue</body></html>"


def rss(*items):
    """(id, published, modified) as dd/mm/yyyy hh:mm"""
    body = "".join(f"<item><title>Compra</title><description><![CDATA[Objeto<br/> Recepción de ofertas hasta: 09/06/2026 13:00hs<br/>Publicado:&nbsp;"
                   f"{pub.replace('/', '&sol;')}hs&nbsp;|&nbsp;&Uacute;ltima Modificaci&oacute;n:&nbsp;{mod.replace('/', '&sol;')}hs]]></description>"
                   f"<link>http://www.example.org/consultas/detalle/id/{id_}</link></item>" for id_, pub, mod in items)
    return f'\ufeff<?xml version="1.0" encoding="UTF-8"?>\n<rss version="2.0"><channel><title>x</title>{body}</channel></rss>'.encode()


class Site:
    """Answers by path. A value is a body, a (status, headers, body), or a list consumed one by one."""

    def __init__(self):
        self.pages = {"/robots.txt": b"User-agent: *\nDisallow: /admin/\n"}
        self.days: dict[str, bytes] = {}              # the list of calls
        self.outcomes: dict[str, bytes] = {}
        self.log: list[str] = []
        self.agents: set[str] = set()
        self.active = self.most = 0
        site = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                site.active += 1
                site.most = max(site.most, site.active)
                site.log.append(self.path)
                site.agents.add(self.headers["User-Agent"])
                answer = site.answer(self.path)
                status, headers, body = answer if isinstance(answer, tuple) else (200, {}, answer)
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                site.active -= 1
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def answer(self, path):
        if "/tipo-pub/ADJ/" in path:
            return self.outcomes.get(re.search(r"rango-fecha/(\d{4}-\d\d-\d\d)", path)[1], rss())
        if "/consultas/rss/" in path:
            return self.days.get(re.search(r"rango-fecha/(\d{4}-\d\d-\d\d)", path)[1], rss())
        found = self.pages.get(path, (404, {}, b"no"))
        return found.pop(0) if isinstance(found, list) else found

    def details(self):
        return [p.rsplit("/", 1)[-1] for p in self.log if "/detalle/" in p]


@pytest.fixture
def site():
    s = Site()
    yield s
    s.server.shutdown()
    s.server.server_close()


class Clock:
    def __init__(self):
        self.now, self.slept = 0.0, []

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def setup(tmp_path, raw, database, site, monkeypatch):
    """A parsed database, an empty collector directory and a clock that does not wait."""
    monkeypatch.setattr(settings, "DATA_DIR", tmp_path)
    monkeypatch.setattr(settings, "COLLECT_DIR", tmp_path / "collected")
    monkeypatch.setattr(settings, "RAW_DIR", f"{raw}{os.pathsep}{tmp_path / 'collected'}")
    monkeypatch.setattr(settings, "SITE", site.url)
    for path in raw.rglob("*.html"):
        os.utime(path, (datetime(2026, 4, 12, 12, tzinfo=UTC).timestamp(),) * 2)
    replay.scan(database, raw, 1)
    moment = {"now": NOW}
    init = collect.Collector.__init__
    monkeypatch.setattr(collect.Collector, "__init__", lambda self, args, client: init(self, args, client, now=lambda: moment["now"]))
    monkeypatch.setattr(collect, "MAX_STRANGE", 3)
    clock = Clock()

    def run(*argv, **options):
        parser = argparse.ArgumentParser()
        collect.register(parser.add_subparsers())
        args = parser.parse_args(["collect", "--start", "--line-pages", "--from", "2026-04-18", *argv])
        args.steps = args.steps.split(",")
        return collect.execute(args, sleep=clock.sleep, clock=lambda: clock.now, **options)

    run.moment, run.clock = moment, clock
    return run


def rows(path, sql):
    conn = state.connect(path / "collector.db")
    try:
        return [tuple(r) for r in conn.execute(sql)]
    finally:
        conn.close()


# ---------------------------------------------------------------- rules, client, feed

def test_robots_rules():
    r = Robots("# x\nUser-agent: other\nDisallow: /\n\nUser-agent: *\nUser-agent: y\nDisallow: /a/\nAllow: /a/b\nDisallow: /*?q=\nDisallow: /z$\nCrawl-delay: 10\n", "me/1")
    assert [r.allowed(p) for p in ("/", "/a/x", "/a/b/c", "/c?q=1", "/z", "/zz")] == [True, False, True, False, False, True]
    assert r.crawl_delay == 10
    assert not Robots("User-agent: *\nDisallow:\nUser-agent: generic-collector\nDisallow: /", client_module.USER_AGENT).allowed("/x")
    assert Robots("", "me").allowed("/x")


def polite(site, **kw):
    clock = Clock()
    c = PoliteClient(site.url, sleep=clock.sleep, clock=lambda: clock.now, **kw)
    return c, clock


@pytest.mark.parametrize("delay", [0, 2.9, -1, float("nan")])
def test_the_delay_has_a_floor(delay):
    with pytest.raises(Refused, match="cannot be under 3"):
        PoliteClient("http://127.0.0.1:1", delay)


def test_spacing_and_identity(site):
    c, clock = polite(site)
    with pytest.raises(Refused, match="was not read"):
        c.get("/x")
    c.load_robots()
    for _ in range(3):
        assert c.get("/x").status == 404
    assert clock.slept == [5.0, 5.0, 5.0] and site.most == 1
    assert site.agents == {"Mozilla/5.0 (compatible; generic-collector/1.0)"}
    with pytest.raises(Refused, match="does not allow"):
        c.get("/admin/x")
    assert len(site.log) == 4


def test_crawl_delay_of_the_site_wins_when_longer(site):
    site.pages["/robots.txt"] = b"User-agent: *\nCrawl-delay: 12"
    c, clock = polite(site)
    c.load_robots()
    c.get("/x")
    assert clock.slept == [12.0]


def test_a_missing_robots_needs_consent_and_is_not_followed(site):
    site.pages["/robots.txt"] = (301, {"Location": site.url + "/elsewhere"}, b"<html>moved</html>")
    with pytest.raises(Refused, match="states no rules"):
        polite(site)[0].load_robots()
    assert "accepted" in polite(site)[0].load_robots(accept_missing=True)
    assert set(site.log) == {"/robots.txt"}


@pytest.mark.parametrize("answer", [(403, {}, b""), (429, {"Retry-After": "7200"}, b""), (503, {}, CAPTCHA), (401, {}, b"")])
def test_a_block_stops_at_once(site, answer):
    c, clock = polite(site)
    c.load_robots()
    site.pages["/x"] = answer
    with pytest.raises(Blocked) as error:
        c.get("/x")
    assert site.log.count("/x") == 1 and error.value.retry_after == (7200 if answer[0] == 429 else 0)


def test_errors_are_retried_slowly_then_given_up(site):
    c, clock = polite(site)
    c.load_robots()
    site.pages["/x"] = [(500, {}, b""), (502, {}, b""), b"fine"]
    assert c.get("/x").body == b"fine"
    assert clock.slept == [5.0, 60, 300]
    site.pages["/x"] = (500, {}, b"")
    with pytest.raises(Trouble, match="after 4 attempts"):
        c.get("/x")
    c.max_requests = c.requests
    with pytest.raises(LimitReached):
        c.get("/y")


def test_unreachable_site_is_trouble():
    c = PoliteClient("http://127.0.0.1:9", sleep=lambda s: None)
    with pytest.raises(Trouble):
        c.load_robots()


def test_feed():
    items = feed.parse(rss(("1", "18/04/2026 10:00", "19/04/2026 11:30"), ("i2", "18/04/2026 10:00", "01/01/2020 00:00")))
    assert [(i.id, i.publicado.isoformat(), i.modificado.isoformat()) for i in items] == [
        ("1", "2026-04-18T10:00:00-03:00", "2026-04-19T11:30:00-03:00"), ("i2", "2026-04-18T10:00:00-03:00", "2026-04-18T10:00:00-03:00")]
    for junk in (b"", CAPTCHA, b"{}"):
        with pytest.raises(feed.NotAFeed):
            feed.parse(junk)
    a = datetime(2026, 4, 1, tzinfo=feed.LOCAL)
    assert unquote(feed.path(a, a + timedelta(days=1, seconds=-1))).endswith("/tipo-pub/ALL/tipo-fecha/PUB/orden/ORD_PUB/tipo-orden/DESC/rango-fecha/2026-04-01 00:00:00_2026-04-01 23:59:59")
    assert "/tipo-pub/ADJ/" in feed.path(a, a, feed.OUTCOMES) and "%20" in feed.path(a, a) and "%2B" not in feed.path(a, a)      # with a + the site ignores the range
    old = Path(__file__).parents[1] / "fixtures/rss_sample.xml"
    assert [i.id for i in feed.parse(old.read_bytes())] == ["1324132", "i487659"]


# ---------------------------------------------------------------- runs

def test_plan_makes_no_request(setup, site, capsys):
    assert cli.main(["collect", "--from", "2026-04-18", "--steps", "new,outcomes,open,lines,extensions"]) == 0
    assert '"plan_only": true' in capsys.readouterr().out and site.log == []


def test_gap_then_replay(setup, site, database, tmp_path):
    """One unknown publication, one known call whose outcome came out, one known and unchanged."""
    site.days["2026-04-18"] = rss(("900010", "18/04/2026 10:00", "18/04/2026 10:00"), ("900002", "18/04/2026 11:00", "18/04/2026 11:00"),
                                  ("900001", "11/04/2026 11:00", "11/04/2026 11:00"))
    site.pages["/consultas/detalle/id/900010"] = call_page("18/04/2026 10:00hs")
    site.pages["/consultas/detalle/id/900002"] = award_page("18/04/2026 11:00hs")
    assert setup("--steps", "new") == 0
    assert site.details() == ["900010", "900002"]
    assert sum("/rss/" in p for p in site.log) == 3             # 18, 19 and 20 April
    assert site.most == 1 and setup.clock.slept == [5.0] * 6     # before every request, the first one too
    assert rows(tmp_path, "select id, motivo, estado, clase from paginas order by 1") == [
        ("900002", "modificada", "ok", "resultado"), ("900010", "nueva", "ok", "llamado")]
    raw_before = sorted((tmp_path / "raw").rglob("*"))
    for path in (tmp_path / "collected").rglob("*.html"):
        assert re.fullmatch(r"9000(10|02)-[0-9a-f]{20}\.html", path.name) and path.parent.as_posix().endswith("detail/2026/04/20")
    assert raw_before == sorted((tmp_path / "raw").rglob("*"))   # the old directory is never written

    assert replay.scan(database, None, 1)["files_new"] == 2
    replay.parse(database, None, 1)
    suppliers.build(database)
    assert [tuple(r) for r in database.execute("select id, clase from publicaciones where id in ('900002', '900010') order by 1")] == [
        ("900002", "resultado"), ("900010", "llamado")]

    # the same day again: nothing to ask, the lists were read minutes ago
    n = len(site.log)
    assert setup("--steps", "new") == 0 and site.log[n:] == ["/robots.txt"]
    setup.moment["now"] = NOW + timedelta(days=1)
    assert setup("--steps", "new") == 0 and sum("/rss/" in p for p in site.log[n:]) == 4 and site.details() == ["900010", "900002"]


def test_open_calls_are_fetched_again_on_a_schedule(setup, site, tmp_path):
    """900002 closes on 9 June 2026 and was captured on 12 April."""
    url = "/consultas/detalle/id/900002"
    site.pages[url] = call_page()
    start = datetime(2026, 4, 12, 12, 0, tzinfo=UTC)
    fetched = []
    for day in range(0, 1200, 5):
        setup.moment["now"] = start + timedelta(days=day)
        n = len(site.details())
        assert setup("--steps", "open") == 0
        if len(site.details()) > n:
            fetched.append(day)
    # first when 30 days have passed since the closing date, then after 45 * 2, * 4, * 8 days; four times at most
    assert fetched == [90, 180, 360, 720]
    assert set(site.details()) == {"900002"}
    files = list((tmp_path / "collected").rglob("*.html"))
    assert len(files) == 1                                      # an identical page is not stored twice


def test_an_outcome_ends_the_rereading(setup, site):
    site.pages["/consultas/detalle/id/900002"] = award_page()
    for day in (100, 300, 900):
        setup.moment["now"] = NOW + timedelta(days=day)
        assert setup("--steps", "open") == 0
    assert site.details() == ["900002"]


def test_lines_beyond_the_first_page(setup, site, database, tmp_path):
    def links(*numbers):
        return "".join(f'<a href="/consultas/items/id/900010/page/{n}">{n}</a>|' for n in numbers)

    def more(n, pagination):
        return (item(n, "TORNILLO", "FERRETERIA INVENTADA S A") + f'<div id="pagination">{pagination}</div>').encode()

    site.days["2026-04-18"] = rss(("900010", "18/04/2026 10:00", "18/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900010"] = award_page("18/04/2026 10:00hs", total="$ 5.490,00", pagination=links(2, 3))
    site.pages["/consultas/items/id/900010/page/2"] = more(101, links(3))
    site.pages["/consultas/items/id/900010/page/3"] = more(201, links(2, 4))      # page 4 is only linked from page 3
    site.pages["/consultas/items/id/900010/page/4"] = more(301, links(3))
    assert setup("--steps", "new", "--max-requests", "4") == 5                    # stops in the middle
    replay.scan(database, None, 1)
    replay.parse(database, None, 1)
    query = "select n_items, paginas_items, paginas_capturadas, suma_items, cuadra from publicaciones where id = '900010'"
    assert tuple(database.execute(query).fetchone()) == (3, 3, 2, 3050.0, None)
    assert setup("--steps", "new") == 0                                           # and goes on where it was
    assert [p for p in site.log if "/items/" in p] == [f"/consultas/items/id/900010/page/{n}" for n in (2, 3, 4)]
    assert replay.scan(database, None, 1)["items_pages_new"] == 2
    assert replay.parse(database, None, 1)["pages"] == 1
    assert tuple(database.execute(query).fetchone()) == (5, 4, 4, 5490.0, 1)
    assert replay.parse(database, None, 1)["pages"] == 0


LINKS = '<a href="/consultas/items/id/900011/page/2">2</a>|<a href="/consultas/items/id/900011/page/3">3</a>'
MORE = "/consultas/items/id/900011/page/{}"


def _many_lines(site):
    site.days["2026-04-18"] = rss(("900011", "18/04/2026 10:00", "18/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", pagination=LINKS)
    for n in (2, 3):
        site.pages[MORE.format(n)] = (item(100 * n, "TORNILLO", "FERRETERIA INVENTADA S A") + f'<div id="pagination">{LINKS}</div>').encode()


def _captured(database):
    replay.scan(database, None, 1)
    replay.parse(database, None, 1)
    return tuple(database.execute("select paginas_items, paginas_capturadas from publicaciones where id = '900011'").fetchone())


def test_unchanged_lines_of_a_changed_page_are_kept(setup, site, database, tmp_path):
    _many_lines(site)
    assert setup("--steps", "new") == 0 and _captured(database) == (3, 3)
    for path in (tmp_path / "collected").rglob("900011-*.html"):
        os.utime(path, (datetime(2026, 4, 18, 12, tzinfo=UTC).timestamp(),) * 2)
    site.days["2026-04-18"] = rss(("900011", "18/04/2026 10:00", "19/12/2030 10:00"))
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", total="$ 9.999,00", pagination=LINKS)
    setup.moment["now"] = NOW + timedelta(days=1)
    assert setup("--steps", "new") == 0
    assert site.log.count(MORE.format(2)) == 2 and len(list((tmp_path / "collected/items").rglob("900011-p2-*.html"))) == 1
    assert _captured(database) == (3, 3)
    assert database.execute("select monto_total from publicaciones where id = '900011'").fetchone()[0] == 9999


def test_a_page_of_lines_that_failed_is_asked_for_again_but_not_for_ever(setup, site, database):
    _many_lines(site)
    good, site.pages[MORE.format(2)] = site.pages[MORE.format(2)], b"<html><body>nothing</body></html>"
    assert setup("--steps", "new") == 0 and _captured(database) == (3, 1)
    assert setup("--steps", "lines") == 0 and _captured(database) == (3, 1)
    site.pages[MORE.format(2)] = good
    assert setup("--steps", "lines") == 0 and _captured(database) == (3, 3)
    asked = len(site.log)
    assert setup("--steps", "lines") == 0 and not [p for p in site.log[asked:] if "900011" in p]
    # never readable: three times and no more, until its publication changes
    database.execute("update publicaciones set paginas_items = 4 where id = '900011'")
    database.commit()
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", pagination=LINKS + LINKS.replace("/3", "/4").replace("3<", "4<"))
    site.pages[MORE.format(4)] = b"<html><body>nothing</body></html>"
    for _ in range(5):
        assert setup("--steps", "lines") == 0
    assert site.log.count(MORE.format(4)) == 3
    site.pages["/consultas/detalle/id/900011"] = site.pages["/consultas/detalle/id/900011"].replace(b"10:00hs", b"10:01hs")
    site.days["2026-04-18"] = rss(("900011", "18/04/2026 10:00", "19/12/2030 10:00"))
    setup.moment["now"] = NOW + timedelta(days=1)
    for steps in ("new", "lines", "lines", "lines"):
        assert setup("--steps", steps) == 0
    assert site.log.count(MORE.format(4)) == 6


def test_pages_that_the_first_one_does_not_link(setup, site, database, tmp_path):
    """The links are a window: page 3 is only on page 2."""
    _many_lines(site)
    first, second = LINKS.split("|")
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", pagination=first)
    good, site.pages[MORE.format(3)] = site.pages[MORE.format(3)], b"<html><body>nothing</body></html>"
    assert setup("--steps", "new") == 0 and _captured(database)[1] == 2
    site.pages[MORE.format(3)] = good
    assert setup("--steps", "lines") == 0 and _captured(database)[1] == 3
    for path in (tmp_path / "collected").rglob("900011-*.html"):
        os.utime(path, (datetime(2026, 4, 18, 12, tzinfo=UTC).timestamp(),) * 2)
    site.days["2026-04-18"] = rss(("900011", "18/04/2026 10:00", "19/12/2030 10:00"))
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", total="$ 9.999,00", pagination=first)
    next((tmp_path / "collected/items").rglob("900011-p3-*.html")).unlink()          # lost: an unchanged page is stored again
    setup.moment["now"] = NOW + timedelta(days=1)
    assert setup("--steps", "new") == 0 and _captured(database)[1] == 3
    # gone from the site: not asked for again
    database.execute("update publicaciones set paginas_items = 4 where id = '900011'")
    database.commit()
    site.pages[MORE.format(3)] = (404, {}, b"")
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", total="$ 9.998,00", pagination=first)
    assert setup("--steps", "lines") == 0
    asked = len(site.log)
    assert setup("--steps", "lines") == 0 and not [p for p in site.log[asked:] if "900011" in p]


def test_an_earlier_page_that_failed_and_a_publication_that_shrinks(setup, site, database, tmp_path):
    _many_lines(site)
    links = '<a href="/consultas/items/id/900011/page/{0}">{0}</a>'.format
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", pagination=links(2) + links(3))
    site.pages[MORE.format(3)] = site.pages[MORE.format(3)].replace(b'<div id="pagination">', b'<div id="pagination">' + links(4).encode())
    site.pages[MORE.format(4)] = (item(400, "TORNILLO", "FERRETERIA INVENTADA S A") + f'<div id="pagination">{links(3)}</div>').encode()
    good, site.pages[MORE.format(2)] = site.pages[MORE.format(2)], b"<html><body>nothing</body></html>"
    assert setup("--steps", "new") == 0 and _captured(database)[1] == 1 and MORE.format(4) in site.log
    site.pages[MORE.format(2)] = good
    assert setup("--steps", "lines") == 0 and _captured(database) == (4, 4)
    # its next version has one page: the others are not asked for
    for path in (tmp_path / "collected").rglob("900011-*.html"):
        os.utime(path, (datetime(2026, 4, 18, 12, tzinfo=UTC).timestamp(),) * 2)
    site.days["2026-04-18"] = rss(("900011", "18/04/2026 10:00", "19/12/2030 10:00"))
    site.pages["/consultas/detalle/id/900011"] = award_page("18/04/2026 10:00hs", total="$ 9.999,00")
    setup.moment["now"] = NOW + timedelta(days=1)
    asked = len(site.log)
    assert setup("--steps", "new") == 0 and not [p for p in site.log[asked:] if "/items/" in p] and _captured(database) == (1, 1)


@pytest.mark.parametrize("answer, later", [((404, {}, b""), 0), (b"<html><body>nothing</body></html>", 1)])
def test_lines_of_a_publication_whose_page_is_gone_are_not_asked_for_every_day(setup, site, database, answer, later):
    _many_lines(site)
    site.pages[MORE.format(2)] = b"<html><body>nothing</body></html>"
    assert setup("--steps", "new") == 0 and _captured(database) == (3, 1)
    site.pages["/consultas/detalle/id/900011"] = answer
    counts = []
    for days in (0, 1, 2, 9):
        setup.moment["now"] = NOW + timedelta(days=days)
        asked = len(site.log)
        assert setup("--steps", "lines") == 0
        counts.append(len([p for p in site.log[asked:] if "900011" in p]))
    assert counts == [1, 0, 0, later]


def test_missing_lines_of_old_captures_and_extensions(setup, site, database, tmp_path):
    database.execute("update publicaciones set paginas_items = 2 where id = '900001'")
    database.execute("insert into relaciones (publicacion_id, tipo, relacionada_id) values ('900001', 'ampliacion', '900077')")
    database.commit()
    site.pages["/consultas/detalle/id/900001"] = award_page(pagination='<a href="/consultas/items/id/900001/page/2">2</a>')
    site.pages["/consultas/items/id/900001/page/2"] = item(101, "TUERCA", "X SA").encode()
    site.pages["/consultas/detalle/id/900077"] = award_page()
    assert setup("--steps", "lines") == 0
    assert site.log[1:] == ["/consultas/detalle/id/900001", "/consultas/items/id/900001/page/2"]
    assert setup("--steps", "lines,extensions") == 0
    assert site.log[-1] == "/consultas/detalle/id/900077" and len(site.log) == 5
    assert len(list((tmp_path / "collected/ampliaciones").rglob("900077-*.html"))) == 1
    replay.scan(database, None, 1)                               # extensions are stored, not parsed
    assert database.execute("select count(*) from raw_files where publicacion_id = '900077'").fetchone()[0] == 0


def test_further_lines_are_not_asked_for_by_default(setup, site, database, tmp_path, monkeypatch):
    """The site redirects them outside a browser session: five in a row would look like a block."""
    _many_lines(site)
    real = collect.execute
    monkeypatch.setattr(collect, "execute", lambda args, **kw: real(argparse.Namespace(**{**vars(args), "line_pages": False}), **kw))
    assert setup("--steps", "new") == 0 and not [p for p in site.log if "/items/" in p]
    assert _captured(database) == (3, 1)


def test_block_is_remembered(setup, site, tmp_path, capsys):
    site.days["2026-04-18"] = rss(("900010", "18/04/2026 10:00", "18/04/2026 10:00"), ("900011", "18/04/2026 10:00", "18/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900010"] = CAPTCHA          # a challenge with status 200
    assert setup("--steps", "new") == 3
    assert site.details() == ["900010"] and "BLOCKED (1 in a row" in capsys.readouterr().out
    assert not (tmp_path / "collected").exists()
    n = len(site.log)
    assert setup("--steps", "new") == 6 and len(site.log) == n    # not even robots.txt is requested
    setup.moment["now"] = NOW + timedelta(hours=3)
    assert setup("--steps", "new") == 3
    setup.moment["now"] = NOW + timedelta(hours=14)
    assert setup("--steps", "new") == 6                           # the second wait is 12 hours
    setup.moment["now"] = NOW + timedelta(hours=16)
    assert setup("--steps", "new") == 7                           # the third in a row: the loop gives up
    setup.moment["now"] = NOW + timedelta(hours=65)
    site.pages["/consultas/detalle/id/900010"] = call_page()
    site.pages["/consultas/detalle/id/900011"] = call_page()
    assert setup("--steps", "new") == 0
    assert rows(tmp_path, "select valor from meta where clave = 'blocks'") == [("0",)]


def test_a_word_inside_a_real_page_is_not_a_challenge(setup, site):
    site.days["2026-04-18"] = rss(("900010", "18/04/2026 10:00", "18/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900010"] = call_page().replace(b"AMBULANCIA", b"SERVICIO DE CAPTCHA")
    assert setup("--steps", "new") == 0


def test_strange_answers(setup, site, tmp_path):
    ids = [str(900010 + n) for n in range(5)]
    site.days["2026-04-18"] = rss(*((i, "18/04/2026 10:00", "18/04/2026 10:00") for i in ids))
    for i in ids:
        site.pages[f"/consultas/detalle/id/{i}"] = (302, {"Location": "http://127.0.0.1:1/"}, b"")
    assert setup("--steps", "new") == 3 and site.details() == ids[:3]
    assert rows(tmp_path, "select estado, count(*) from paginas group by 1 order by 1") == [("ilegible", 2), ("pendiente", 3)]


def test_gone_pages_are_not_asked_twice(setup, site, tmp_path):
    site.days["2026-04-18"] = rss(("900010", "18/04/2026 10:00", "18/04/2026 10:00"))
    assert setup("--steps", "new") == 0 and setup("--steps", "new") == 0
    assert site.details() == ["900010"] and rows(tmp_path, "select estado from paginas") == [("ausente",)]


def test_full_list_is_split_and_a_broken_filter_is_noticed(setup, site, monkeypatch, capsys):
    monkeypatch.setattr(feed, "FULL", 3)
    morning, evening = ("900010", "18/04/2026 08:00", "18/04/2026 08:00"), ("900011", "18/04/2026 20:00", "18/04/2026 20:00")
    answers = {"00:00:00_2026-04-18 23:59:59": rss(morning, evening, ("900012", "18/04/2026 21:00", "18/04/2026 21:00")),
               "00:00:00_2026-04-18 11:58:59": rss(morning), "11:59:00_2026-04-18 23:59:59": rss(evening, ("900012", "18/04/2026 21:00", "18/04/2026 21:00"))}
    normal = site.answer
    monkeypatch.setattr(site, "answer", lambda p: next((v for k, v in answers.items() if k in unquote(p)), None) or normal(p))
    assert setup("--steps", "new", "--to", "2026-04-18") == 0
    assert site.details() == ["900010", "900011", "900012"]
    monkeypatch.setattr(site, "answer", normal)
    site.days["2026-04-17"] = rss(("900020", "01/02/2026 08:00", "01/02/2026 08:00"))
    assert setup("--steps", "new", "--from", "2026-04-17", "--to", "2026-04-17") == 2
    assert "the filter does not work" in capsys.readouterr().out


def test_refusals(setup, site, tmp_path, monkeypatch):
    assert setup("--delay", "2") == 4 and site.log == []
    site.pages["/robots.txt"] = b"User-agent: *\nDisallow: /consultas/detalle/"
    assert setup() == 4 and site.log == ["/robots.txt"]
    site.pages["/robots.txt"] = (404, {}, b"")
    assert setup() == 4
    assert setup("--steps", "new", "--accept-missing-robots") == 0
    site.pages["/robots.txt"] = (403, {}, b"")
    assert setup("--accept-missing-robots") == 3
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "none.db")
    assert setup() == 4


def test_disk_limit(setup, site, tmp_path):
    (tmp_path / "collected").mkdir()
    (tmp_path / "collected/x").write_bytes(b"x" * 2000)
    assert setup("--max-gb", "0.000001") == 4 and site.log == ["/robots.txt"]


def test_only_one_collector(setup, site, tmp_path):
    import fcntl
    with open(tmp_path / "collector.lock", "w") as other:
        fcntl.flock(other, fcntl.LOCK_EX)
        assert setup() == 4 and site.log == []
    assert setup("--steps", "new") == 0


def test_outcomes_without_a_call(setup, site, database, tmp_path):
    """The second list has every outcome by its own day, and the first one prints the later date of an outcome without complaint."""
    site.days["2026-04-18"] = rss(("900010", "20/04/2026 10:00", "20/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900010"] = award_page("20/04/2026 10:00hs")
    assert setup("--steps", "new", "--to", "2026-04-18") == 0 and site.details() == ["900010"]
    site.outcomes["2026-04-18"] = rss(("900030", "18/04/2026 10:00", "18/04/2026 10:00"), ("900002", "18/04/2026 12:00", "18/04/2026 12:00"))
    site.outcomes["2026-04-20"] = rss(("900010", "20/04/2026 10:00", "20/04/2026 10:00"))
    site.pages["/consultas/detalle/id/900030"] = award_page("18/04/2026 10:00hs")
    site.pages["/consultas/detalle/id/900002"] = award_page("18/04/2026 12:00hs")
    assert setup("--steps", "outcomes") == 0
    assert site.details() == ["900010", "900030", "900002"]      # the first was fetched already
    assert rows(tmp_path, "select lista, count(*) from listas group by 1 order by 1") == [("ADJ", 3), ("ALL", 1)]
    # the days that are over, in the database, for the tools
    assert recoleccion.update(database, tmp_path / "collector.db") == {"resultados": ["2026-04-18", "2026-04-19"], "llamados": ["2026-04-18", "2026-04-18"]}
    site.outcomes["2026-04-17"] = rss(("900040", "01/02/2026 08:00", "01/02/2026 08:00"))
    assert setup("--steps", "outcomes", "--from", "2026-04-17", "--to", "2026-04-17") == 2      # another day: the filter does not work


def test_a_day_with_pages_left_is_not_covered(setup, site, database, tmp_path):
    for day in ("18", "19"):
        site.days[f"2026-04-{day}"] = rss((f"9000{day}", f"{day}/04/2026 10:00", f"{day}/04/2026 10:00"))
        site.pages[f"/consultas/detalle/id/9000{day}"] = call_page(f"{day}/04/2026 10:00hs")
    assert setup("--steps", "new", "--max-requests", "4") == 5
    assert recoleccion.update(database, tmp_path / "collector.db") == {"llamados": ["2026-04-18", "2026-04-18"]}
    assert setup("--steps", "new") == 0
    assert recoleccion.update(database, tmp_path / "collector.db") == {"llamados": ["2026-04-18", "2026-04-19"]}
    # a recent day listed again with pages left, or an earlier stretch begun later, take nothing back
    setup.moment["now"] = NOW + timedelta(days=1)
    site.days["2026-04-18"] = rss(("900050", "18/04/2026 11:00", "18/04/2026 11:00"))
    assert setup("--steps", "new", "--max-requests", "2") == 5 and recoleccion.update(database, tmp_path / "collector.db")["llamados"][1] == "2026-04-19"
    site.pages["/consultas/detalle/id/900050"] = call_page()
    assert setup("--steps", "new", "--from", "2026-04-10", "--max-requests", "4") == 5
    assert recoleccion.update(database, tmp_path / "collector.db") == {"llamados": ["2026-04-18", "2026-04-19"]}


def test_a_day_read_before_it_ended_is_whole_only_after_its_last_pages(setup, site, database, tmp_path):
    """Its first reading was finished, and the second, with the pages of the evening in the queue, counted as whole."""
    today = NOW.astimezone(feed.LOCAL).date()
    shown = today.strftime("%d/%m/%Y")
    args = ("--steps", "new", "--from", today.isoformat(), "--to", today.isoformat())
    site.days[today.isoformat()] = rss(("900060", f"{shown} 08:00", f"{shown} 08:00"))
    site.pages["/consultas/detalle/id/900060"] = site.pages["/consultas/detalle/id/900061"] = call_page(f"{shown} 08:00hs")
    assert setup(*args) == 0 and recoleccion.update(database, tmp_path / "collector.db") == {}
    setup.moment["now"] = NOW + timedelta(days=1)
    site.days[today.isoformat()] = rss(("900060", f"{shown} 08:00", f"{shown} 08:00"), ("900061", f"{shown} 22:00", f"{shown} 22:00"))
    assert setup(*args, "--max-requests", "2") == 5 and recoleccion.update(database, tmp_path / "collector.db") == {}
    assert setup(*args) == 0 and recoleccion.update(database, tmp_path / "collector.db") == {"llamados": [today.isoformat()] * 2}


def test_status(setup, site, tmp_path, capsys):
    now = datetime.now(UTC)
    setup.moment["now"] = now
    day = now.astimezone(feed.LOCAL).date().isoformat()
    assert setup("--steps", "new", "--from", day) == 0
    assert collect.status(tmp_path)["healthy"] is False               # no loop
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs/loop.state").write_text(f"collecting {int(now.timestamp())} from x --steps new\n")
    report = collect.status(tmp_path)
    assert report["healthy"] and report["lists"]["new"]["to"] == day and report["loop"]["state"] == "collecting"
    assert collect.status(tmp_path, now + timedelta(minutes=70))["healthy"] is False
    (tmp_path / "logs/loop.state").write_text(f"sleeping {int(now.timestamp()) + 86400} up to date\n")
    assert collect.status(tmp_path, now + timedelta(hours=23))["healthy"] and not collect.status(tmp_path, now + timedelta(hours=25))["healthy"]
    capsys.readouterr()
    assert cli.main(["collect", "--status"]) == 0 and '"healthy": true' in capsys.readouterr().out


# ---------------------------------------------------------------- the loop script, with a stand-in for `rupe`

def loop(tmp_path, codes, seconds=60, **env):
    """Run scripts/collect_loop.sh; the n-th `rupe collect` ends with codes[n]."""
    fake = tmp_path / "rupe"
    fake.write_text('#!/bin/bash\necho "$*" >> "$CALLS"\n[ "$1" = collect ] || exit 0\nn=$(grep -c ^collect "$CALLS")\n'
                    f'codes=({" ".join(map(str, codes))})\necho "fake collect $n"\nexit "${{codes[$((n - 1))]:-0}}"\n')
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    calls = tmp_path / "calls"
    script = Path(__file__).parents[2] / "scripts/collect_loop.sh"
    done = subprocess.run([script, "2026-04-18", "--accept-missing-robots"], capture_output=True, text=True, timeout=seconds, check=False, env={
        "PATH": os.environ["PATH"], "RUPE_CMD": str(fake), "CALLS": str(calls), "RUPE_DATA_DIR": str(tmp_path / "data"), "RUPE_ONCE": "1",
        "RUPE_TROUBLE_SLEEP": "0", "RUPE_BLOCK_SLEEP": "0", **env})
    return done.returncode, calls.read_text().splitlines() if calls.exists() else [], done.stdout


def test_loop_runs_the_steps_and_replays(tmp_path):
    code, calls, _ = loop(tmp_path, [5, 2, 0, 0, 0])
    first = "collect --start --from 2026-04-18 --max-requests 2000 --steps new --accept-missing-robots"
    early = first.replace("2026-04-18", "2026-01-01")
    assert code == 0 and calls == [first, "replay"] * 3 + [early.replace("new", "outcomes"), "replay", early, "replay"]


def test_loop_only_with_calls_and_publishing(tmp_path):
    code, calls, _ = loop(tmp_path, [0, 0], RUPE_OUTCOMES_FROM="", RUPE_PUBLISH="1")
    assert code == 0 and [c.split(" --acc")[0].rsplit(" ", 1)[-1] for c in calls] == ["new", "replay", "export-ruts", "publish"]


def test_loop_holds_still_after_it_stopped(tmp_path):
    """Docker starts the container again after a reboot: a block must survive that."""
    (tmp_path / "data/logs").mkdir(parents=True)
    (tmp_path / "data/logs/loop.stopped").write_text("2027-01-01 00:00:00 blocked 3 times in a row\n")
    with pytest.raises(subprocess.TimeoutExpired):
        loop(tmp_path, [0], seconds=3, RUPE_HOLD="1")
    assert not (tmp_path / "calls").exists()
    report = collect.status(tmp_path / "data")
    assert report["healthy"] is False and report["loop"]["state"] == "stopped" and "blocked 3 times" in report["loop"]["text"]


@pytest.mark.parametrize("codes, expected, runs", [([3, 6, 6, 3, 6, 7, 0], 3, 6), ([3, 6, 5, 3, 0, 0, 0], 0, 7), ([4], 4, 1), ([2] * 8, 2, 8)])
def test_loop_gives_up(tmp_path, codes, expected, runs):
    code, calls, _ = loop(tmp_path, codes)
    assert code == expected and sum(c.startswith("collect") for c in calls) == runs


def test_loop_log_is_capped_and_single(tmp_path):
    (tmp_path / "data/logs").mkdir(parents=True)
    (tmp_path / "data/logs/collect.log").write_text("x" * 500)
    assert loop(tmp_path, [0] * 4, RUPE_LOG_MAX_BYTES="400")[0] == 0
    assert (tmp_path / "data/logs/collect.log.1").exists()
    holder = subprocess.Popen(["flock", str(tmp_path / "data/collect_loop.lock"), sys.executable, "-c", "print(1, flush=True); input()"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    holder.stdout.readline()
    assert loop(tmp_path, [0, 0])[0] == 4
    holder.communicate(b"\n")


def test_dates_default_to_the_gap():
    parser = argparse.ArgumentParser()
    collect.register(parser.add_subparsers())
    args = parser.parse_args(["collect"])
    assert args.start is False and args.date_from == date(2026, 4, 1) and args.delay == 5 and args.steps == "new,outcomes" and not args.line_pages
    assert db.SCHEMA.exists()
