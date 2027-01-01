"""Read-only query tools shared by the CLI, the MCP server and any chat agent.

Same contract as the sister project (resoluciones): every tool is a plain function listed in TOOLS with a
JSON schema; `call_tool(name, arguments)` validates, never raises and returns failures as
`{"error": {"type", "message", "hint"}}`. Every name starts with `rupe_`, so one agent can load both sets.
Nothing here writes: each call opens its own `mode=ro` connection, behind an authorizer.
"""
from __future__ import annotations

import datetime as dt
import difflib
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from rupe import settings
from rupe.transforms.documentos import normalize_rut
from rupe.transforms.normalize import norm

SQL_TIMEOUT_SECONDS = float(os.getenv("RUPE_SQL_TIMEOUT", "10"))
SQL_MAX_ROWS = 200
SQL_MAX_ROWS_HARD = 2000
SQL_MAX_CELL_CHARS = 2000
SQL_MAX_VALUE_BYTES = 5_000_000
LIST_MAX = 100
SCHEMA_CACHE_SECONDS = 60
PRIVATE_TABLES = frozenset({"documentos_personales"})
INTERNAL_TABLES = PRIVATE_TABLES | {"raw_files", "raw_items", "pipeline_runs"}


class ToolError(Exception):
    """An expected failure, reported to the caller as structured data."""

    def __init__(self, type_: str, message: str, hint: str | None = None, **extra):
        super().__init__(message)
        self.type, self.message, self.hint, self.extra = type_, message, hint, extra

    def to_dict(self) -> dict:
        error = {"type": self.type, "message": self.message}
        if self.hint:
            error["hint"] = self.hint
        return {"error": error | self.extra}


# ---------------------------------------------------------------- connections

def _db_path(db_path=None) -> Path:
    return Path(db_path) if db_path else Path(settings.DB_PATH)


def connect_ro(db_path=None) -> sqlite3.Connection:
    path = _db_path(db_path)
    if not path.exists():
        raise ToolError("no_database", f"database not found: {path}", "run `rupe replay` first, or set RUPE_DB_PATH")
    conn = sqlite3.connect(f"file:{quote(str(path.resolve()))}?mode=ro", uri=True, timeout=15, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout = 15000")
    for name in ("rupe_norm", "reso_norm"):      # the sister project's name works too
        conn.create_function(name, 1, norm, deterministic=True)
    return conn


_READ_PRAGMAS = frozenset("table_info table_xinfo table_list index_list index_info foreign_key_list compile_options "
                          "function_list".split())
_READ_PRAGMAS_NO_ARG = frozenset({"page_count", "page_size", "data_version"})     # FTS5 reads data_version
_DENIED_FUNCTIONS = frozenset({"load_extension", "fts3_tokenizer", "readfile", "writefile", "edit"})


def _authorizer(action, arg1, arg2, dbname, source):
    """Allow reading and nothing else, and never the personal documents."""
    if action == sqlite3.SQLITE_READ:
        return sqlite3.SQLITE_DENY if (arg1 or "").lower() in PRIVATE_TABLES else sqlite3.SQLITE_OK
    if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_RECURSIVE):
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION:
        return sqlite3.SQLITE_DENY if (arg2 or "").lower() in _DENIED_FUNCTIONS else sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_PRAGMA:
        name = (arg1 or "").lower()
        if name in _READ_PRAGMAS or (name in _READ_PRAGMAS_NO_ARG and arg2 is None):
            return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _guarded(db_path, timeout_s: float) -> sqlite3.Connection:
    """Read-only connection with the authorizer and a deadline. Every tool query runs on one."""
    conn = connect_ro(db_path)
    conn.execute("pragma query_only = on")
    conn.execute("pragma trusted_schema = off")
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, SQL_MAX_VALUE_BYTES)
    conn.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
    conn.set_authorizer(_authorizer)
    deadline = time.monotonic() + timeout_s
    conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 2000)
    return conn


# ---------------------------------------------------------------- rupe_sql_query

_SQL_HINT = ("one read-only statement: SELECT, WITH ... SELECT or pragma table_info(publicaciones). "
             "Call rupe_describe_schema for the tables.")
_FTS_HINT = ("FTS5: select from publicaciones_fts join publicaciones p on p.pid = publicaciones_fts.rowid where "
             "publicaciones_fts match 'ambulancia* OR \"equipo medico\"'. Words are AND-ed; OR / NOT are binary and in "
             "capitals; terms with - / . go in double quotes")


def _cell(value) -> tuple[Any, bool]:
    if isinstance(value, (bytes, memoryview)):
        return f"<blob {len(value)} bytes>", True
    if isinstance(value, str) and len(value) > SQL_MAX_CELL_CHARS:
        return f"{value[:SQL_MAX_CELL_CHARS]} … [+{len(value) - SQL_MAX_CELL_CHARS} chars]", True
    return value, False


def _column_hint(db_path, sql: str, column: str) -> str:
    bare = column.split(".")[-1].strip('"`[] ').lower()
    words = {w.lower() for w in re.findall(r"\w+", sql)}
    parts = []
    conn = connect_ro(db_path)
    try:
        for (name,) in conn.execute("select name from sqlite_master where type in ('table','view') order by type desc, name").fetchall():
            if name.lower() in words and name not in PRIVATE_TABLES:
                columns = [r[1] for r in conn.execute(f'pragma table_info("{name}")')]
                close = difflib.get_close_matches(bare, columns, n=3, cutoff=0.6)
                parts.append(f"{name} has: {', '.join(columns)}" + (f" (closest: {', '.join(close)})" if close and bare not in columns else ""))
    finally:
        conn.close()
    return ". ".join(parts[:3]) or "call rupe_describe_schema for the exact table and column names"


def _sql_error(exc: Exception, timeout_s: float, sql: str, db_path) -> ToolError:
    message, low = str(exc), str(exc).lower()
    if "interrupted" in low:
        return ToolError("timeout", f"query stopped after {timeout_s:g} s",
                         "filter by anio, inciso_norm or rut, or use publicaciones_fts match instead of LIKE")
    if any(s in low for s in ("not authorized", "authorization denied", "prohibited", "readonly", "too many attached")):
        return ToolError("not_allowed", message, _SQL_HINT)
    if "one statement at a time" in low:
        return ToolError("multiple_statements", message, "send a single statement")
    hint = None
    if "fts5" in low or "unterminated string" in low or "function match" in low:
        hint = _FTS_HINT
    elif "no such column" in low or "ambiguous column" in low:
        hint = _column_hint(db_path, sql, message.split(":", 1)[-1].strip())
    elif "no such table" in low:
        hint = "call rupe_describe_schema for the exact table and view names"
    return ToolError("sqlite_error", message, hint)


def sql_query(sql: str, params=None, max_rows: int = SQL_MAX_ROWS, *, timeout_s: float | None = None, db_path=None) -> dict:
    if not sql.strip():
        raise ToolError("invalid_arguments", "sql must be a non-empty string", _SQL_HINT)
    max_rows = max(1, min(int(max_rows), SQL_MAX_ROWS_HARD))
    timeout_s = SQL_TIMEOUT_SECONDS if timeout_s is None else float(timeout_s)
    conn = _guarded(db_path, timeout_s)
    started = time.perf_counter()
    try:
        try:
            cur = conn.execute(sql, params if params is not None else [])
            if cur.description is None:
                raise ToolError("not_allowed", "the statement returns no rows; only queries are allowed", _SQL_HINT)
            fetched = cur.fetchmany(max_rows + 1)
        except (sqlite3.Error, sqlite3.Warning, ValueError, OverflowError) as exc:
            raise _sql_error(exc, timeout_s, sql, db_path) from None
        cells = [[_cell(v) for v in row] for row in fetched[:max_rows]]
        result = {
            "columns": [d[0] for d in cur.description], "rows": [[v for v, _ in row] for row in cells], "row_count": len(cells),
            "truncated": len(fetched) > max_rows, "cells_truncated": any(cut for row in cells for _, cut in row),
            "query_ms": round((time.perf_counter() - started) * 1000, 1),
        }
        if result["truncated"]:
            result["note"] = f"only the first {max_rows} rows are returned and more exist: aggregate, or raise max_rows"
        return result
    finally:
        conn.close()


# ---------------------------------------------------------------- helpers

def _iso(value, name: str) -> str | None:
    if value in (None, ""):
        return None
    try:
        return dt.date.fromisoformat(str(value)).isoformat()
    except ValueError:
        raise ToolError("invalid_arguments", f"{name} must be an ISO date yyyy-mm-dd, got {value!r}") from None


def _limit(value, maximum: int = LIST_MAX) -> int:
    return max(1, min(int(value), maximum))


def _rows(conn, sql: str, params=()) -> list[dict]:
    try:
        return [dict(r) for r in conn.execute(sql, params)]
    except sqlite3.OperationalError as exc:
        if "interrupted" in str(exc):
            raise ToolError("timeout", f"query stopped after {SQL_TIMEOUT_SECONDS:g} s", "narrow the dates") from None
        raise


def _words(conn, column: str, text: str) -> tuple[str, list]:
    """Every word of `text` somewhere in the normalized column."""
    words = norm(text).split()
    return " and ".join(f"instr({column}, ?) > 0" for _ in words) or "1=1", words


def _dates(date_from, date_to, column: str) -> tuple[list[str], list]:
    where, params = [], []
    for value, name, op in ((date_from, "date_from", ">="), (date_to, "date_to", "<=")):
        if iso := _iso(value, name):
            where.append(f"{column} {op} ?")
            params.append(iso)
    return where, params


_SUPPLIER = ("id as proveedor_id, nombre, tipo_doc, rut, rut_valido, posible_persona_fisica, n_adjudicaciones, n_participaciones, "
             "primera_fecha, ultima_fecha, en_rupe, rupe_estado")


def _find(conn, text: str, limit: int) -> list[dict]:
    rut = normalize_rut(text) if re.fullmatch(r"\D*(\d\D?){11,12}\D*", text) else None
    if rut:
        return _rows(conn, f"select {_SUPPLIER} from proveedores where rut = ?", (rut,))
    where, params = _words(conn, "n.nn", text)      # the canonical name or any spelling seen
    return _rows(conn, f"""
        select {_SUPPLIER} from proveedores where id in (
          select proveedor_id from (select proveedor_id, rupe_norm(nombre) as nn from proveedor_nombres
                                    union all select id, nombre_norm from proveedores) n where {where})
        order by n_adjudicaciones desc, n_participaciones desc, id limit ?""", (*params, limit))


def _one_supplier(conn, proveedor_id, rut, name) -> dict:
    if proveedor_id is not None:
        found = _rows(conn, f"select {_SUPPLIER} from proveedores where id = ?", (proveedor_id,))
    elif rut or name:
        if rut and not normalize_rut(rut):
            raise ToolError("invalid_arguments", f"a RUT has 12 digits, got {rut!r}")
        found = _find(conn, str(rut or name), 10)
    else:
        raise ToolError("invalid_arguments", "give proveedor_id, rut or name")
    if not found:
        raise ToolError("not_found", "no supplier matches", "try rupe_find_supplier with one distinctive word of the name")
    exact = [f for f in found if name and norm(f["nombre"]) == norm(name)]
    if len(exact) == 1:
        return exact[0]
    if len(found) > 1:
        raise ToolError("ambiguous", f"{len(found)} or more suppliers match", "call again with proveedor_id or rut", candidates=found)
    return found[0]


_COVERAGE_NOTE = ("totals are sums of award lines with taxes, one per currency (never add currencies), without the state's own sales "
                  "(Venta/Arrendamiento). Amounts are as published: when lineas_dudosas > 0 the total contains an implausible line, "
                  "probably a typing error in the source; say so and give the total without it")


def _coverage(conn) -> dict:
    row = conn.execute("select min(fecha_publicacion), max(fecha_publicacion) from publicaciones").fetchone()
    return {"fecha_min": row[0], "fecha_max": row[1]}


# ---------------------------------------------------------------- tools

_NOTES = [
    "RUT is 12-digit TEXT ('216605180015'); the same key as actores.rut in the resoluciones database. Compare as text.",
    "Money: always group by moneda (UYU, USD, EUR, UR, UI ...). v_adjudicaciones.monto and adjudicaciones.monto_total include taxes; "
    "precio_unitario does not.",
    "clase = 'llamado' is a call for offers (no winner yet, or its outcome was not captured); clase = 'resultado' is an outcome, "
    "whose estado may also be desierta, sin_efecto or ofertas_rechazadas (no awards).",
    "anio and fecha are the publication date on the site, not the purchase date (fecha_compra) or the number's year (anio_compra).",
    "Buyers: inciso (agency) and unidad_ejecutora (unit). Filter with inciso_norm / unidad_norm: UPPERCASE without accents, e.g. "
    "inciso_norm = 'INTENDENCIA DE MONTEVIDEO'. That agency also holds the unit JUNTA DEPARTAMENTAL DE MONTEVIDEO (the legislature): for the "
    "Intendencia alone add unidad_norm = 'INTENDENCIA DE MONTEVIDEO'.",
    "Before quoting a large total check outliers: the source has typing errors. In v_adjudicaciones monto_dudoso = 1 marks implausible "
    "lines: exclude them and say so. es_venta = 1 are sales by the state (negative amounts, income): exclude them from spending. cuadra = 0 marks pages "
    "whose lines do not add up to the page total; paginas_items > paginas_capturadas marks pages whose last lines are missing (100 per page).",
    "Rankings: a supplier with posible_persona_fisica = 1 may be an individual trading under their own name; do not list them by name, "
    "report them as a group ('personas físicas').",
    "proveedores.nombre (and proveedor in the views) is the name in the RUPE register when en_rupe = 1, otherwise the spelling seen most on the "
    "pages; proveedor_nombres has every spelling. en_rupe = 0: the RUT won or took part but is not in the register loaded. rupe_estado: ACTIVO, EN "
    "INGRESO (registration not finished), BAJA DGI, BAJA VOLUNTARIA; it is the state on the register's month, not on the award's date.",
    "rupe_registro is the whole register, including firms that never won: search it with denominacion_norm like 'WORD%' or by rut. About one row in "
    "twelve is an individual identified by C.I. (tipo_doc = 'CI', number not available).",
    "Text search: publicaciones_fts match '...' (columns objeto, items, comprador); publicaciones_fts.rowid = publicaciones.pid.",
    "Outcomes with a monto_total but no award lines (n_items = 0, almost all ANTEL) do not publish the supplier on the page; it is only in the "
    "attached resolution. Their money is not in v_adjudicaciones: use publicaciones.monto_total.",
    "Extensions of a contract (relaciones.tipo = 'ampliacion') are separate pages that were not captured: their money is only in "
    "relaciones.monto, not in the award totals.",
]


def describe_schema(top_n: int = 20, *, db_path=None) -> dict:
    top_n = _limit(top_n)
    key = (str(_db_path(db_path)), top_n)
    cached = _schema_cache.get(key)
    if cached and time.monotonic() - cached[0] < SCHEMA_CACHE_SECONDS:
        return cached[1]
    conn = connect_ro(db_path)
    try:
        def columns(name):
            return ", ".join(r[1] for r in conn.execute(f'pragma table_info("{name}")'))

        def grouped(sql, params=()):
            return [{"value": r[0], "count": r[1]} for r in conn.execute(sql, params)]

        names = [r[0] for r in conn.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%' order by name")]
        tables = {n: {"columns": columns(n), "rows": conn.execute(f'select count(*) from "{n}"').fetchone()[0]}
                  for n in names if n not in INTERNAL_TABLES and not n.startswith("publicaciones_fts_")}
        result = {
            "database": "Compras Estatales / RUPE (Uruguayan state procurement)", "coverage": _coverage(conn),
            "publications_by_year": _rows(conn, "select anio, clase, sum(publicaciones) n from v_publicaciones_estado group by 1,2 order by 1,2"),
            "tables": tables,
            "views": {n: columns(n) for (n,) in conn.execute("select name from sqlite_master where type='view' order by name").fetchall()},
            "estado": grouped("select estado, count(*) from publicaciones group by 1 order by 2 desc"),
            "tipo_procedimiento": grouped("select tipo_procedimiento, count(*) from publicaciones group by 1 order by 2 desc limit ?", (top_n,)),
            "moneda": grouped("select moneda, count(*) from adjudicaciones group by 1 order by 2 desc"),
            "buyers_top": grouped("select inciso_norm, count(*) from publicaciones group by 1 order by 2 desc limit ?", (top_n,)),
            "rupe_register": next(iter(_rows(conn, "select archivo, mes, filas, source_url, descargado from rupe_archivos order by id desc limit 1")), None),
            "notes": _NOTES,
        }
    finally:
        conn.close()
    _schema_cache[key] = (time.monotonic(), result)
    return result


_schema_cache: dict = {}


def find_supplier(text: str, limit: int = 20, *, db_path=None) -> dict:
    if not text.strip():
        raise ToolError("invalid_arguments", "text must not be empty")
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        found = _find(conn, text, _limit(limit))
        for item in found:
            item["nombres"] = [r["nombre"] for r in _rows(
                conn, "select nombre from proveedor_nombres where proveedor_id = ? order by n desc limit 5", (item["proveedor_id"],))]
        return {"count": len(found), "suppliers": found}
    finally:
        conn.close()


def supplier_awards(rut: str | None = None, name: str | None = None, proveedor_id: int | None = None, date_from: str | None = None,
                    date_to: str | None = None, buyer: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        supplier = _one_supplier(conn, proveedor_id, rut, name)
        where, params = _dates(date_from, date_to, "fecha")
        where, params = ["proveedor_id = ?", "es_venta = 0", *where], [supplier["proveedor_id"], *params]
        if buyer:
            sql, words = _words(conn, "(inciso_norm || ' ' || unidad_norm)", buyer)
            where.append(sql)
            params += words
        cond = " and ".join(where)
        return {
            "supplier": supplier,
            "totals": _rows(conn, f"select anio, moneda, count(distinct publicacion_id) publicaciones, round(sum(monto),2) total, sum(monto_dudoso) lineas_dudosas "
                                  f"from v_adjudicaciones where {cond} group by 1,2 order by 1 desc,2", params),
            "buyers": _rows(conn, f"select inciso, moneda, count(distinct publicacion_id) publicaciones, round(sum(monto),2) total, sum(monto_dudoso) lineas_dudosas "
                                  f"from v_adjudicaciones where {cond} group by inciso_norm, moneda order by 3 desc, 4 desc limit 20", params),
            "awards": _rows(conn, f"select publicacion_id, fecha, tipo_procedimiento, numero, inciso, unidad_ejecutora, objeto, moneda, "
                                  f"count(*) lineas, round(sum(monto),2) total, source_url from v_adjudicaciones where {cond} "
                                  f"group by publicacion_id, moneda order by fecha desc, publicacion_id desc limit ?", [*params, _limit(limit)]),
            "note": _COVERAGE_NOTE, "coverage": _coverage(conn),
        }
    finally:
        conn.close()


def buyer_awards(buyer: str, date_from: str | None = None, date_to: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    if not norm(buyer):
        raise ToolError("invalid_arguments", "buyer must not be empty")
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        exact = conn.execute("select 1 from publicaciones where inciso_norm = ? limit 1", (norm(buyer),)).fetchone()
        if exact:
            cond, params = "inciso_norm = ?", [norm(buyer)]
        else:
            cond, params = _words(conn, "(inciso_norm || ' ' || unidad_norm)", buyer)
        matched = _rows(conn, f"select inciso, unidad_ejecutora, count(*) publicaciones from publicaciones where {cond} "
                              "group by inciso_norm, unidad_norm order by 3 desc limit 30", params)
        if not matched:
            raise ToolError("not_found", f"no buyer matches {buyer!r}",
                            "use words of the agency or unit name, e.g. 'intendencia de montevideo'; buyers_top in rupe_describe_schema lists the largest")
        dates, dparams = _dates(date_from, date_to, "fecha")
        full, params2 = " and ".join([cond, "es_venta = 0", *dates]), [*params, *dparams]
        ranking = _rows(conn, f"select proveedor_id, proveedor, rut, posible_persona_fisica, moneda, count(distinct publicacion_id) publicaciones, "
                              f"round(sum(monto),2) total, sum(monto_dudoso) lineas_dudosas from v_adjudicaciones where {full} group by proveedor_id, moneda", params2)
        # one ranking per currency; individuals are one line
        top, people = [], {}
        for row in ranking:
            if row.pop("posible_persona_fisica"):
                group = people.setdefault(row["moneda"], {"proveedor": "(personas físicas)", "moneda": row["moneda"], "proveedores": 0,
                                                          "publicaciones": 0, "total": 0.0, "lineas_dudosas": 0})
                group["proveedores"] += 1
                group["publicaciones"] += row["publicaciones"]
                group["lineas_dudosas"] += row["lineas_dudosas"]
                group["total"] = round(group["total"] + (row["total"] or 0), 2)
            else:
                top.append(row)
        top.sort(key=lambda r: (r["moneda"] or "", -(r["total"] or 0)))
        kept: dict = {}
        top = [r for r in top if kept.setdefault(r["moneda"], []).append(1) or len(kept[r["moneda"]]) <= _limit(limit)]
        return {
            "buyer_matches": matched,
            "totals": _rows(conn, f"select anio, moneda, count(distinct publicacion_id) publicaciones, count(distinct proveedor_id) proveedores, "
                                  f"round(sum(monto),2) total, sum(monto_dudoso) lineas_dudosas from v_adjudicaciones where {full} group by 1,2 order by 1 desc,2", params2),
            "top_suppliers_by_currency": top, "natural_persons": list(people.values()),
            "largest_awards": _rows(conn, f"select publicacion_id, fecha, tipo_procedimiento, numero, unidad_ejecutora, objeto, moneda, "
                                          f"round(sum(monto),2) total, sum(monto_dudoso) lineas_dudosas, cuadra, source_url from v_adjudicaciones where {full} "
                                          "group by publicacion_id, moneda order by total desc limit 10", params2),
            "note": _COVERAGE_NOTE, "coverage": _coverage(conn),
        }
    finally:
        conn.close()


def search_publications(query: str = "", buyer: str | None = None, clase: str | None = None, estado: str | None = None,
                        date_from: str | None = None, date_to: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    where, params = _dates(date_from, date_to, "p.fecha_publicacion")
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        if buyer:
            sql, words = _words(conn, "(p.inciso_norm || ' ' || p.unidad_norm)", buyer)
            where.append(sql)
            params += words
        for column, value in (("p.clase", clase), ("p.estado", estado)):
            if value:
                where.append(f"{column} = ?")
                params.append(value)
        source, order, snippet = "publicaciones p", "p.fecha_publicacion desc, p.pid desc", "null"
        if query.strip():
            # plain words are quoted, so punctuation cannot break the query; operators are passed through
            if not re.search(r'["*()]|\b(?:OR|NOT|NEAR)\b', query):
                query = " ".join(f'"{w}"' for w in query.split())
            source += " join publicaciones_fts on publicaciones_fts.rowid = p.pid"
            where.append("publicaciones_fts match ?")
            params.append(query)
            order, snippet = "bm25(publicaciones_fts, 4.0, 1.0, 1.0), p.fecha_publicacion desc", "snippet(publicaciones_fts, -1, '[', ']', ' … ', 14)"
        cond = " and ".join(where) or "1=1"
        try:
            total = conn.execute(f"select count(*) from {source} where {cond}", params).fetchone()[0]
            found = _rows(conn, f"select p.id as publicacion_id, p.fecha_publicacion as fecha, p.clase, p.estado, p.tipo_procedimiento, p.numero, "
                                f"p.inciso, p.unidad_ejecutora, substr(p.objeto, 1, 400) as objeto, p.recepcion_ofertas, p.monto_total, p.moneda, "
                                f"{snippet} as donde, p.source_url from {source} where {cond} order by {order} limit ?", [*params, _limit(limit)])
        except sqlite3.OperationalError as exc:
            raise _sql_error(exc, SQL_TIMEOUT_SECONDS, "", db_path) from None
        return {"total": total, "returned": len(found), "publications": found, "coverage": _coverage(conn)}
    finally:
        conn.close()


def get_publication(publicacion_id: str, max_items: int = 50, *, db_path=None) -> dict:
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        found = _rows(conn, "select id as publicacion_id, clase, estado, tipo_procedimiento, numero, inciso, unidad_ejecutora, objeto, "
                            "fecha_publicacion, recepcion_ofertas, numero_resolucion, fecha_resolucion, fecha_compra, monto_total, moneda, n_items, "
                            "paginas_items, paginas_capturadas, suma_items, cuadra, capturado, source_url from publicaciones where id = ?", (publicacion_id.strip(),))
        if not found:
            raise ToolError("not_found", f"no publication {publicacion_id!r}", "ids look like '1331596' or 'i416897'; use rupe_search_publications")
        pub, n = found[0], _limit(max_items, 500)
        pid = pub["publicacion_id"]
        if pub["clase"] == "resultado":
            pub["awards"] = _rows(conn, "select a.item_nro, a.descripcion, a.caracteristicas, a.proveedor_nombre as proveedor, a.proveedor_rut as rut, "
                                        "a.cantidad, a.unidad, a.precio_unitario, a.monto_total as monto, a.moneda from adjudicaciones a "
                                        "where a.publicacion_id = ? order by a.orden limit ?", (pid, n))
            pub["participants"] = _rows(conn, "select v.nombre, v.rut, v.tipo_doc from participantes t join proveedores v on v.id = t.proveedor_id "
                                              "where t.publicacion_id = ? order by v.nombre limit 100", (pid,))
        else:
            pub["items"] = _rows(conn, "select item_nro, descripcion, caracteristicas, cantidad, unidad from items_llamado "
                                       "where publicacion_id = ? order by orden limit ?", (pid, n))
        pub["items_truncated"] = pub["n_items"] > n or pub["paginas_items"] > pub["paginas_capturadas"]
        pub["related"] = _rows(conn, "select tipo, etiqueta, relacionada_id, fecha, monto, moneda from relaciones where publicacion_id = ?", (pid,))
        pub["attachments"] = _rows(conn, "select tipo, nombre, tamano, 'https://www.comprasestatales.gub.uy' || url as url from adjuntos "
                                         "where publicacion_id = ?", (pid,))
        return pub
    finally:
        conn.close()


# ---------------------------------------------------------------- registry

@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    parameters: dict
    fn: Callable[..., dict]


def _obj(properties: dict, required: list[str] | None = None) -> dict:
    return {"type": "object", "properties": properties, "required": required or [], "additionalProperties": False}


_FROM = {"type": "string", "description": "Earliest publication date, ISO yyyy-mm-dd, inclusive."}
_TO = {"type": "string", "description": "Latest publication date, ISO yyyy-mm-dd, inclusive."}
_BUYER = {"type": "string", "description": "Words of the buying agency or unit, case and accents ignored (e.g. 'intendencia de montevideo', 'hospital maciel')."}
_LIMIT_P = {"type": "integer", "description": "How many rows to list (default 20, max 100).", "minimum": 1, "maximum": LIST_MAX}

TOOLS: list[Tool] = [
    Tool("rupe_describe_schema",
         "Call this first for questions about state purchases. Describes the local database of Uruguayan state procurement (Compras "
         "Estatales): tables and views with columns, dates covered, statuses, currencies, largest buyers, and notes for correct SQL.",
         _obj({"top_n": {"type": "integer", "description": "How many buyers / procedure types to list (default 20).", "minimum": 1, "maximum": LIST_MAX}}),
         describe_schema),
    Tool("rupe_sql_query",
         "Run ONE read-only SQLite statement on the state procurement database (NOT the resoluciones database) and get columns + rows. For exact "
         "counts, sums and rankings over publicaciones, adjudicaciones, proveedores and the v_* views; full text with `publicaciones_fts match ?`. "
         "Limits: about 10 seconds, max_rows rows (truncated=true when more exist), cells cut at 2000 characters. Errors come back as "
         "{error: {type, message, hint}}: fix the query and retry.",
         _obj({"sql": {"type": "string", "description": "A single SQL statement; use ? or :name placeholders with params."},
               "params": {"type": ["array", "object"], "description": "A list for ?, an object for :name."},
               "max_rows": {"type": "integer", "description": "Row cap (default 200, max 2000).", "minimum": 1, "maximum": SQL_MAX_ROWS_HARD}}, ["sql"]),
         sql_query),
    Tool("rupe_find_supplier",
         "Find state suppliers by RUT (12 digits, any punctuation) or by words of the name. Returns proveedor_id, RUT, the canonical name (the RUPE "
         "register's when the RUT is in it), the spellings seen, how many publications they won or took part in, first / last date and register status.",
         _obj({"text": {"type": "string", "description": "A RUT, or words that must all be in the name."}, "limit": _LIMIT_P}, ["text"]),
         find_supplier),
    Tool("rupe_supplier_awards",
         "What a company sold to the state: totals per year and currency, its buyers, and its latest awards with source_url. Identify it by rut "
         "(best), proveedor_id or name.",
         _obj({"rut": {"type": "string", "description": "RUT, 12 digits."}, "name": {"type": "string", "description": "Supplier name; candidates are returned when ambiguous."},
               "proveedor_id": {"type": "integer", "description": "Id from rupe_find_supplier."}, "date_from": _FROM, "date_to": _TO, "buyer": _BUYER, "limit": _LIMIT_P}),
         supplier_awards),
    Tool("rupe_buyer_awards",
         "What a state agency bought: totals per year and currency, top suppliers by amount in each currency (individuals are grouped), and the "
         "largest awards. `limit` is suppliers per currency.",
         _obj({"buyer": _BUYER, "date_from": _FROM, "date_to": _TO, "limit": _LIMIT_P}, ["buyer"]), buyer_awards),
    Tool("rupe_search_publications",
         "Full-text search over the object and items of calls and awards, with filters. Returns the exact total and a ranked list with source_url. "
         "Without query it lists the latest publications that pass the filters.",
         _obj({"query": {"type": "string", "description": "Words (all must appear), or an FTS5 expression with OR, NOT, prefix* or \"a phrase\"."},
               "buyer": _BUYER, "clase": {"type": "string", "enum": ["llamado", "resultado"], "description": "Call for offers, or outcome."},
               "estado": {"type": "string", "enum": ["llamado", "adjudicada_totalmente", "adjudicada_parcialmente", "sin_efecto", "desierta", "ofertas_rechazadas", "lista_corta_seleccionada"]},
               "date_from": _FROM, "date_to": _TO, "limit": _LIMIT_P}),
         search_publications),
    Tool("rupe_get_publication",
         "One publication in full by its id: status, dates, amounts, award lines with supplier and price (or the items asked for), participants, "
         "extensions, attachments and source_url.",
         _obj({"publicacion_id": {"type": "string", "description": "Publication id, e.g. '1331596' or 'i416897'."},
               "max_items": {"type": "integer", "description": "How many lines to return (default 50, max 500).", "minimum": 1, "maximum": 500}}, ["publicacion_id"]),
         get_publication),
]
TOOLS_BY_NAME: dict[str, Tool] = {t.name: t for t in TOOLS}
_JSON_TYPES = {"string": str, "integer": int, "array": list, "object": dict}


def _check_arguments(tool: Tool, arguments: dict) -> dict:
    props = tool.parameters["properties"]
    if unknown := sorted(set(arguments) - set(props)):
        raise ToolError("invalid_arguments", f"unknown argument(s) for {tool.name}: {', '.join(unknown)}", f"allowed: {', '.join(props)}")
    if missing := [n for n in tool.parameters["required"] if arguments.get(n) is None]:
        raise ToolError("invalid_arguments", f"missing required argument(s) for {tool.name}: {', '.join(missing)}")
    clean = {}
    for name, value in arguments.items():
        if value is None:
            continue
        spec = props[name]
        kinds = spec["type"] if isinstance(spec["type"], list) else [spec["type"]]
        if kinds == ["string"] and isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        elif kinds == ["integer"] and isinstance(value, str) and value.strip().lstrip("-").isdigit():
            value = int(value)
        if isinstance(value, bool) or not isinstance(value, tuple(_JSON_TYPES[k] for k in kinds)):
            raise ToolError("invalid_arguments", f"{name} must be of type {' or '.join(kinds)}")
        if "enum" in spec and value not in spec["enum"]:
            raise ToolError("invalid_arguments", f"{name} must be one of {spec['enum']}")
        clean[name] = value
    return clean


def call_tool(name: str, arguments: dict | None = None) -> dict:
    """Run a tool by name. Never raises: failures come back as {"error": {...}}."""
    started = time.perf_counter()
    try:
        tool = TOOLS_BY_NAME.get(name)
        if tool is None:
            raise ToolError("unknown_tool", f"no tool named {name!r}", f"available: {', '.join(TOOLS_BY_NAME)}")
        if arguments is not None and not isinstance(arguments, dict):
            raise ToolError("invalid_arguments", "arguments must be an object")
        result = tool.fn(**_check_arguments(tool, arguments or {}))
    except ToolError as exc:
        result = exc.to_dict()
    except sqlite3.Error as exc:
        result = ToolError("sqlite_error", str(exc)).to_dict()
    except Exception as exc:   # a tool bug must not take the server down
        result = ToolError("internal_error", f"{type(exc).__name__}: {exc}").to_dict()
    return {**result, "elapsed_ms": round((time.perf_counter() - started) * 1000, 1)}


def tool_specs(style: str = "anthropic") -> list[dict]:
    """The registry in the shape LLM APIs expect: 'anthropic', 'openai' or 'mcp'."""
    if style == "openai":
        return [{"type": "function", "function": {"name": t.name, "description": t.description, "parameters": t.parameters}} for t in TOOLS]
    key = {"anthropic": "input_schema", "mcp": "inputSchema"}[style]
    return [{"name": t.name, "description": t.description, key: t.parameters} for t in TOOLS]
