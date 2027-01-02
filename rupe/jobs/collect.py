"""`rupe collect`: fetch new publications, and again the calls that had no outcome, from comprasestatales.gub.uy.

Without `--start` it makes no request at all: it prints what it would do and how long it would take. With it, one
process makes one request at a time. Work left over stays queued in collector.db, so stopping at any moment is safe.
The pages go to <RUPE_COLLECT_DIR>/{detail,items,ampliaciones}/yyyy/mm/dd/; `rupe replay` turns them into rows.

Exit status: 0 nothing left, 2 the site has trouble, 3 blocked, 4 refused to run, 5 a limit was reached with work left,
6 blocked earlier and it is too soon, 7 blocked for the third time in a row or more.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import sqlite3
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from lxml import html

from rupe import db, settings
from rupe.collector import feed, state
from rupe.collector.client import DEFAULT_DELAY, Blocked, LimitReached, PoliteClient, Refused, Response, Stop, TooEarly, Trouble
from rupe.collector.feed import LOCAL, UTC_FORMAT
from rupe.parsers.detail import NotAPublication, decode, page_items, parse_detail

STEPS = ("new", "outcomes", "open", "lines", "extensions")
LISTS = {"new": feed.CALLS, "outcomes": feed.OUTCOMES}        # steps that read a list for each day
FOLDERS = {"detalle": "detail", "items": "items", "ampliacion": "ampliaciones"}
PATHS = {"detalle": "/consultas/detalle/id/{id}", "ampliacion": "/consultas/detalle/id/{id}", "items": "/consultas/items/id/{id}/page/{pagina}"}
REFRESH_DAYS = 7             # the last days are listed again, at most every RELIST_HOURS
RELIST_HOURS = 20
MAX_STRANGE = 5              # answers in a row that are not what was asked for
SECONDS_PER_ANSWER = 0.7     # assumed, only for the estimate
BYTES_PER_PAGE = 17_000      # mean of the 81,170 pages stored so far
MAX_UNREADABLE = 3           # times that a page of lines is asked for when its answer is not one
STUCK_MINUTES = 60           # without a request nor a change of stage; the longest wait between attempts is 15 minutes
GIVE_UP_BLOCKS = 3
BLOCK_HOURS = (2, 12, 48)    # no run may start before this, after the 1st, 2nd and later block in a row


def _db(path: Path) -> sqlite3.Connection:
    if not path.exists():
        raise Refused(f"{path} does not exist: run `rupe replay` first, or every stored page would be fetched again")
    db.connect(path).close()       # bring an older file up to the schema; from here on it is only read
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


class Collector:
    def __init__(self, args, client: PoliteClient | None, now=lambda: datetime.now(UTC)):
        self.args, self.client, self.now = args, client, now
        self.db, self.state = _db(settings.DB_PATH), state.connect(settings.DATA_DIR / "collector.db")
        self.root = settings.COLLECT_DIR
        self.strange = self.fetched = 0
        # last time each publication was looked at, by the old collector or by this one
        self.seen = dict(self.db.execute("select publicacion_id, max(capturado) from raw_files where error is null group by 1").fetchall())
        for row in self.state.execute("select id, pedida_en from paginas where tipo = 'detalle' and pedida_en is not null"):
            self.seen[row["id"]] = max(self.seen.get(row["id"], ""), row["pedida_en"])

    # ---------------------------------------------------------------- what to fetch

    def days(self, lista: str) -> list[date]:
        """Days to list: never listed, or recent and listed some hours ago. Oldest first."""
        today = self.now().astimezone(LOCAL).date()
        done = {r["dia"]: datetime.strptime(r["leido_en"], UTC_FORMAT).replace(tzinfo=UTC) for r in self.state.execute("select * from listas where lista = ?", (lista,))}
        out, day = [], self.args.date_from
        while day <= min(self.args.date_to or today, today):
            read = done.get(day.isoformat())
            recent = read and (read.astimezone(LOCAL).date() - day).days <= REFRESH_DAYS
            if not read or (recent and self.now() - read >= timedelta(hours=RELIST_HOURS)):
                out.append(day)
            day += timedelta(days=1)
        return out

    def open_calls(self) -> list[str]:
        """Calls without an outcome whose reception of offers ended `open_after` days ago. Each fetch that
        finds one still open doubles the wait, and after `open_max` of them it is left alone."""
        now, out = self.now(), []
        today = now.astimezone(LOCAL).date()
        mine = {r["id"]: r for r in self.state.execute("select id, clase, relecturas from paginas where tipo = 'detalle' and pedida_en is not null")}
        for row in self.db.execute("select id, fecha_publicacion, recepcion_ofertas from publicaciones "
                                   "where clase = 'llamado' and fecha_publicacion is not null"):
            own = mine.get(row["id"])
            if own and (own["clase"] != "llamado" or own["relecturas"] >= self.args.open_max):
                continue
            published = date.fromisoformat(row["fecha_publicacion"])
            limit = published + timedelta(days=180)          # the closing date has typing errors (year 2205)
            closing = min(date.fromisoformat((row["recepcion_ofertas"] or row["fecha_publicacion"])[:10]), limit)
            wait = timedelta(days=self.args.open_every * 2 ** (own["relecturas"] if own else 0))
            seen = datetime.strptime(self.seen.get(row["id"], "2000-01-01T00:00:00Z"), UTC_FORMAT).replace(tzinfo=UTC)
            if (today - closing).days >= self.args.open_after and now - seen >= wait:
                out.append((closing, row["id"]))
        return [id_ for _, id_ in sorted(out, reverse=True)]

    def missing_lines(self) -> list[tuple[str, int]]:
        """Publications stored with only some of their pages of lines, and how many pages are missing."""
        mine = {r[0]: r for r in self.state.execute("select id, sum(estado = 'ok') as ok, max(estado = 'ausente' or estado = 'ilegible' and relecturas >= ?) as given_up, "
                                                    "max(estado = 'ilegible' and relecturas < ?) as retry from paginas where tipo = 'items' group by id", (MAX_UNREADABLE,) * 2)}
        # the first page is asked for again too: not if it is gone, and once a week if it cannot be read
        week_ago = (self.now() - timedelta(days=7)).strftime(UTC_FORMAT)
        no_page = {r[0] for r in self.state.execute("select id from paginas where tipo = 'detalle' and (estado = 'ausente' or estado = 'ilegible' and pedida_en > ?)", (week_ago,))}
        return [(r["id"], r["n"]) for r in self.db.execute("select id, paginas_items, paginas_items - paginas_capturadas as n from publicaciones where n > 0")
                if r["id"] not in no_page and (not (own := mine.get(r["id"])) or own["retry"] or not own["given_up"] and own["ok"] < r["paginas_items"] - 1)]

    def extensions(self) -> list[str]:
        done = {r[0] for r in self.state.execute("select id from paginas where tipo = 'ampliacion'")}
        return [r[0] for r in self.db.execute("select distinct relacionada_id from relaciones where relacionada_id is not null "
                                              "and relacionada_id not in (select id from publicaciones) order by 1") if r[0] not in done]

    # ---------------------------------------------------------------- the plan, without requests

    def plan(self) -> dict:
        days = {lista: self.days(lista) if step in self.args.steps else [] for step, lista in LISTS.items()}
        listed = {tuple(r) for r in self.state.execute("select lista, dia from listas")}
        per_day = {feed.CALLS: self.db.execute("select count(*) * 1.0 / max(1, julianday(max(fecha_publicacion)) - julianday(min(fecha_publicacion)) + 1) "
                                               "from publicaciones").fetchone()[0] or 0,
                   # those of the latest yearly file that have no page; the others come from the list of calls
                   feed.OUTCOMES: self.db.execute("select count(*) / 365.0 from ocds_resultados where anio = (select max(archivo_anio) from ocds_resultados) "
                                                  "and publicacion_id not in (select id from publicaciones)").fetchone()[0]}
        pages = {
            "queued": self.state.execute("select count(*) from paginas where estado = 'pendiente'").fetchone()[0],
            **{f"{step}_estimated": round(per_day[lista] * sum((lista, d.isoformat()) not in listed for d in days[lista])) for step, lista in LISTS.items()},
            "open": len(self.open_calls()) if "open" in self.args.steps else 0,
            "lines": sum(n + 1 for _, n in self.missing_lines()) if "lines" in self.args.steps else 0,
            "extensions": len(self.extensions()) if "extensions" in self.args.steps else 0,
        }
        n_days = sum(map(len, days.values()))
        total = n_days + sum(pages.values())
        return {"days_to_list": n_days, "pages": pages, "requests": total, "delay_seconds": self.args.delay,
                "hours": round(total * (self.args.delay + SECONDS_PER_ANSWER) / 3600, 1),
                "megabytes": round(sum(pages.values()) * BYTES_PER_PAGE / 1e6), "raw_dir": str(self.root)}

    # ---------------------------------------------------------------- discovery

    def _expect(self, r: Response, what: str, error: str) -> None:
        """An answer that is not what was asked for. Some are normal, a row of them is not."""
        if r.is_challenge():
            raise Blocked(f"challenge page instead of {what}")
        self.strange += 1
        if self.strange >= MAX_STRANGE:
            raise Blocked(f"{self.strange} strange answers in a row, the last one: {what}: HTTP {r.status}, {error}")

    def _list(self, lista: str, start: datetime, end: datetime) -> dict[str, feed.Item]:
        r = self.client.get(feed.path(start, end, lista))
        try:
            if r.status != 200:
                raise feed.NotAFeed(f"HTTP {r.status}")
            items = feed.parse(r.body)
        except feed.NotAFeed as exc:
            if r.is_challenge():
                raise Blocked("challenge page instead of the feed") from None
            raise Trouble(f"list of {start:%Y-%m-%d}: {exc}") from None
        # a call that already has an outcome prints the date of the outcome, which is later
        latest = end + timedelta(days=1) if lista == feed.OUTCOMES else datetime.max.replace(tzinfo=LOCAL)
        outside = sum(1 for i in items if i.publicado and not start - timedelta(days=1) <= i.publicado <= latest)
        if outside * 2 > len(items):
            raise Trouble(f"list of {start:%Y-%m-%d}: {outside} of {len(items)} publications are of other dates; the filter does not work")
        if len(items) >= feed.FULL:            # probably cut: ask for each half
            if end - start < timedelta(minutes=2):
                raise Trouble(f"{len(items)} publications in one minute, {start}")
            middle = (start + (end - start) / 2).replace(second=0, microsecond=0)
            return self._list(lista, start, middle - timedelta(seconds=1)) | self._list(lista, middle, end)
        return {i.id: i for i in items}

    def discover(self, lista: str, day: date) -> None:
        read = self.now().strftime(UTC_FORMAT)
        start = datetime(day.year, day.month, day.day, tzinfo=LOCAL)
        items = self._list(lista, start, start + timedelta(days=1, seconds=-1))
        new = changed = 0
        for item in items.values():
            seen = self.seen.get(item.id)
            if seen is None:
                new += 1
                state.want(self.state, "detalle", item.id, "nueva")
            elif item.modificado and item.modificado.astimezone(UTC).strftime(UTC_FORMAT) > seen:
                changed += 1                   # e.g. a call whose outcome was published that day
                state.want(self.state, "detalle", item.id, "modificada")
        before = self.state.execute("select leido_en from listas where lista = ? and dia = ?", (lista, day.isoformat())).fetchone()
        if before and datetime.strptime(before[0], UTC_FORMAT).replace(tzinfo=UTC).astimezone(LOCAL).date() <= day:
            # that reading was of a day that was not over: what was published later is only in the queue now
            self.state.execute("update listas set completa = 0 where lista = ? and dia = ?", (lista, day.isoformat()))
        self.state.execute("insert into listas (lista, dia, listadas, leido_en) values (?,?,?,?) on conflict do update "
                           "set listadas = excluded.listadas, leido_en = excluded.leido_en", (lista, day.isoformat(), len(items), read))
        self.state.commit()
        self.log(f"{lista} {day} listed={len(items)} new={new} changed={changed}")

    # ---------------------------------------------------------------- fetching

    def fetch_queue(self) -> None:
        """Pages of lines go first, so they stay close in time to the first page of their publication."""
        while row := self.state.execute("select * from paginas where estado = 'pendiente' "
                                        "order by tipo <> 'items', tipo <> 'detalle', rowid limit 1").fetchone():
            self.fetch(row)
            if self.fetched % 100 == 0:
                left = self.state.execute("select count(*) from paginas where estado = 'pendiente'").fetchone()[0]
                self.log(f"fetched={self.fetched} pending={left}")
                self.check_disk()

    def fetch(self, row) -> None:
        tipo, id_, pagina = row["tipo"], row["id"], row["pagina"]
        path = PATHS[tipo].format(id=id_, pagina=pagina)
        r = self.client.get(path)
        now = self.now()
        done = {"estado": "ok", "pedida_en": now.strftime(UTC_FORMAT)}
        pages = 1
        if r.status in (404, 410):
            done["estado"] = "ausente"
        else:
            try:
                if r.status != 200:
                    raise NotAPublication(f"HTTP {r.status}")
                if tipo == "items":
                    found, pages = page_items(r.body)
                    if not found:
                        raise NotAPublication("no lines")
                else:
                    detail = parse_detail(r.body, id_)
                    pages, done["clase"] = detail["paginas_items"], detail["clase"]
            except NotAPublication as exc:
                self._expect(r, path, str(exc))
                done["estado"] = "ilegible"
                if tipo == "items":
                    done["relecturas"] = row["relecturas"] + 1
            else:
                self.strange = 0
                sha = hashlib.sha256(r.body).hexdigest()
                if sha != row["sha256"]:
                    done |= {"sha256": sha, "path": self._save(tipo, id_, pagina, sha, r.body, now)}
                elif tipo == "items":        # the same lines as before, seen after the new first page: `rupe replay` only takes those that are later than it
                    if (self.root / row["path"]).is_file():
                        os.utime(self.root / row["path"])
                    else:
                        done["path"] = self._save(tipo, id_, pagina, sha, r.body, now)
                if tipo == "items":
                    done["relecturas"] = 0
                if tipo == "detalle":
                    still_open = row["motivo"] == "abierta" and done["clase"] == "llamado"
                    done["relecturas"] = row["relecturas"] + 1 if still_open else row["relecturas"]
                    self.seen[id_] = done["pedida_en"]
        if tipo != "ampliacion" and done["estado"] == "ok" and self.args.line_pages:
            # the numbered links are a window: the last pages only appear on the later ones
            for n in range(2 if tipo == "detalle" else pagina + 1, pages + 1):
                if not self.state.execute("select 1 from paginas where tipo = 'items' and id = ? and pagina = ?", (id_, n)).fetchone():
                    state.want(self.state, "items", id_, "lineas", n)
            if tipo == "detalle":
                if "sha256" in done:         # it changed: the pages that it links again, and the others only if those still lead to them
                    self.state.execute("delete from paginas where tipo = 'items' and id = ? and pagina > ?", (id_, pages))
                    self.state.execute("update paginas set relecturas = 0 where tipo = 'items' and id = ?", (id_,))
                again = self.state.execute("select pagina from paginas where tipo = 'items' and id = ? and (? or estado = 'ilegible' and relecturas < ?)",
                                           (id_, "sha256" in done, MAX_UNREADABLE)).fetchall()
                for (n,) in again:
                    state.want(self.state, "items", id_, "lineas", n)
        columns = ", ".join(f"{k} = ?" for k in done)
        self.state.execute(f"update paginas set {columns} where tipo = ? and id = ? and pagina = ?", [*done.values(), tipo, id_, pagina])
        self.state.commit()
        self.fetched += 1

    def _save(self, tipo: str, id_: str, pagina: int, sha: str, body: bytes, now: datetime) -> str:
        name = f"{id_}-p{pagina}-{sha[:20]}.html" if tipo == "items" else f"{id_}-{sha[:20]}.html"
        path = self.root / FOLDERS[tipo] / now.strftime("%Y/%m/%d") / name
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(".part")
        part.write_bytes(body)
        os.replace(part, path)
        return path.relative_to(self.root).as_posix()

    def check_disk(self) -> None:
        used = sum(f.stat().st_size for f in self.root.rglob("*") if f.is_file()) if self.root.is_dir() else 0
        if used > self.args.max_gb * 1e9:
            raise Refused(f"{self.root} uses {used / 1e9:.1f} GB, over --max-gb {self.args.max_gb:g}")

    # ---------------------------------------------------------------- a run

    def run(self) -> None:
        self.log(self.client.load_robots(self.args.accept_missing_robots))
        sample = datetime(2026, 1, 1, tzinfo=LOCAL)
        self.client.require(*(feed.path(sample, sample, lista) for lista in LISTS.values()), *(p.format(id=1, pagina=2) for p in PATHS.values()))
        self.check_disk()
        self.fetch_queue()                     # what an earlier run left
        self._complete()
        for step, lista in LISTS.items():
            for day in self.days(lista) if step in self.args.steps else ():
                self.discover(lista, day)
                self.fetch_queue()
                self._complete()
        for step, tipo, motivo, ids in (("open", "detalle", "abierta", self.open_calls), ("lines", "detalle", "lineas", self._incomplete),
                                        ("extensions", "ampliacion", "ampliacion", self.extensions)):
            if step in self.args.steps:
                for id_ in (wanted := ids()):
                    state.want(self.state, tipo, id_, motivo)
                self.state.commit()
                self.log(f"step={step} pages={len(wanted)}")
                self.fetch_queue()

    def _complete(self) -> None:
        """The queue is empty: every page that the lists asked for was fetched."""
        self.state.execute("update listas set completa = 1 where completa = 0")
        self.state.commit()

    def _incomplete(self) -> list[str]:
        """The first page is fetched again too: the lines of April and of today may not be the same."""
        return [id_ for id_, _ in self.missing_lines()]

    def log(self, text: str) -> None:
        print(f"{self.now().astimezone(LOCAL):%Y-%m-%d %H:%M:%S} {text}", flush=True)


def execute(args, **client_options) -> int:
    settings.DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(settings.DATA_DIR / "collector.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("collect: another collector is running", file=sys.stderr)
            return Refused.code
        collector, code, reason = None, 0, "done"
        try:
            client = PoliteClient(settings.SITE, args.delay, args.max_requests, **client_options)
            client.after_another_run()
            collector = Collector(args, client)
            until = state.get_meta(collector.state, "blocked_until")
            if until > collector.now().strftime(UTC_FORMAT):
                raise TooEarly(f"the site blocked an earlier run: nothing may run before {until}")
            collector.run()
            state.set_meta(collector.state, "blocks", 0)
        except Stop as exc:
            code, reason = exc.code, str(exc)
            if isinstance(exc, LimitReached):
                state.set_meta(collector.state, "blocks", 0)
            if isinstance(exc, Blocked) and collector:
                blocks = int(state.get_meta(collector.state, "blocks", "0")) + 1
                wait = max(timedelta(hours=BLOCK_HOURS[min(blocks, len(BLOCK_HOURS)) - 1]), timedelta(seconds=exc.retry_after))
                state.set_meta(collector.state, "blocks", blocks)
                state.set_meta(collector.state, "blocked_until", (collector.now() + wait).strftime(UTC_FORMAT))
                code = 7 if blocks >= GIVE_UP_BLOCKS else code
                reason = f"BLOCKED ({blocks} in a row, next run in {wait}): {reason}"
        summary = {"stage": "collect", "exit": code, "reason": reason}
        if collector:
            count = dict(collector.state.execute("select estado, count(*) from paginas group by 1").fetchall())
            summary |= {"requests": client.requests, "fetched": collector.fetched, "pending": count.get("pendiente", 0),
                        "unreadable": count.get("ilegible", 0), "gone": count.get("ausente", 0)}
            collector.state.close()
            collector.db.close()
        print(json.dumps(summary, ensure_ascii=False), flush=True)
        return code


# ---------------------------------------------------------------- what it is doing, without requests

def _utc(value: datetime) -> str:
    return value.astimezone(UTC).strftime(UTC_FORMAT)


def status(data_dir: Path, now: datetime | None = None) -> dict:
    """What collector.db and the loop's state file say. `healthy` is false when the loop stopped, when the site blocked its last run, or when it has done nothing for STUCK_MINUTES."""
    now, path = now or datetime.now(UTC), data_dir / "collector.db"
    loop_file = data_dir / "logs" / "loop.state"
    words = loop_file.read_text().split(maxsplit=2) if loop_file.is_file() else []           # "<state> <epoch> <text>"
    loop = {"state": words[0], "since_or_until": _utc(datetime.fromtimestamp(int(words[1]), UTC)), "text": "".join(words[2:]).strip()} if len(words) > 1 else None
    out = {"stage": "collect", "now": _utc(now), "loop": loop}
    last = loop_file.stat().st_mtime if words else 0.0
    if path.is_file():
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
        names = {lista: step for step, lista in LISTS.items()}
        out["lists"] = {names[lista]: {"from": a, "to": b, "days": n, "read_at": read}
                        for lista, a, b, n, read in conn.execute("select lista, min(dia), max(dia), count(*), max(leido_en) from listas group by 1")}
        out["pages"] = dict(conn.execute("select estado, count(*) from paginas group by 1").fetchall())
        ago = _utc(now - timedelta(hours=24))
        out["fetched_last_24h"] = conn.execute("select count(*) from paginas where pedida_en > ?", (ago,)).fetchone()[0]
        out["last_request"] = conn.execute("select max(t) from (select max(pedida_en) as t from paginas union all select max(leido_en) from listas)").fetchone()[0]
        out["blocked_until"] = state.get_meta(conn, "blocked_until") if int(state.get_meta(conn, "blocks", "0")) else None
        conn.close()
        if out["last_request"]:
            last = max(last, datetime.strptime(out["last_request"], UTC_FORMAT).replace(tzinfo=UTC).timestamp())
    kind = loop["state"] if loop else None
    asleep = kind == "sleeping" and now.timestamp() < int(words[1]) + 600
    out["healthy"] = bool(loop) and kind != "stopped" and not out.get("blocked_until") and (asleep or now.timestamp() - last < STUCK_MINUTES * 60)
    return out


def _cmd(args) -> int:
    if args.status:
        report = status(settings.DATA_DIR)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["healthy"] else 1
    args.steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    if unknown := set(args.steps) - set(STEPS):
        raise SystemExit(f"rupe collect: unknown step(s) {', '.join(sorted(unknown))}; there are {', '.join(STEPS)}")
    if args.start:
        return execute(args)
    try:
        print(json.dumps({"stage": "collect", "plan_only": True, **Collector(args, None).plan()}, ensure_ascii=False))
    except Refused as exc:
        print(f"collect: {exc}", file=sys.stderr)
        return exc.code
    print("Nothing was requested. Add --start to begin.", file=sys.stderr)
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("collect", help="fetch new pages from the procurement site (without --start: only the plan)")
    p.add_argument("--start", action="store_true", help="make the requests; without it nothing is requested")
    p.add_argument("--status", action="store_true", help="print what the collector is doing and what is left; exit status 1 if it is stopped or stuck")
    p.add_argument("--from", dest="date_from", type=date.fromisoformat, default=date(2026, 4, 1), help="first day to list (default 2026-04-01)")
    p.add_argument("--to", dest="date_to", type=date.fromisoformat, help="last publication day (default today)")
    p.add_argument("--steps", default="new,outcomes", help=f"comma list of {', '.join(STEPS)} (default new,outcomes)")
    p.add_argument("--line-pages", action="store_true", help="ask for the pages of lines after the first 100. The site only gives them inside a browser session: it answers a redirect here")
    p.add_argument("--delay", type=float, default=float(os.getenv("RUPE_REQUEST_DELAY", DEFAULT_DELAY)), help="seconds between requests (default 5, at least 3)")
    p.add_argument("--max-requests", type=int, help="stop after this many requests (exit status 5)")
    p.add_argument("--max-gb", type=float, default=20, help="stop when the raw directory is over this size")
    p.add_argument("--open-after", type=int, default=30, metavar="DAYS", help="fetch open calls again this long after their closing date")
    p.add_argument("--open-every", type=int, default=45, metavar="DAYS", help="and not before this long since the last time; doubles each time")
    p.add_argument("--open-max", type=int, default=4, help="leave a call alone after finding it open this many times")
    p.add_argument("--accept-missing-robots", action="store_true", help="go on when the site publishes no robots.txt")
    p.set_defaults(func=_cmd)
