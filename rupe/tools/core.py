"""Read-only query tools shared by the CLI, the MCP server and any chat agent.

Same contract as the sister project (resoluciones): every tool is a plain function listed in TOOLS with a
JSON schema; `call_tool(name, arguments)` validates, never raises and returns failures as
`{"error": {"type", "message", "hint"}}`. Every name starts with `rupe_`, so one agent can load both sets.
Nothing here writes: each call opens its own `mode=ro` connection, behind an authorizer.
"""
from __future__ import annotations

import datetime as dt
import difflib
import json
import math
import os
import re
import sqlite3
import threading
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from rupe import settings
from rupe.tools import buyers
from rupe.transforms.documentos import normalize_rut, rut_valido
from rupe.transforms.normalize import norm, unir_iniciales

SQL_TIMEOUT_SECONDS = float(os.getenv("RUPE_SQL_TIMEOUT", "10"))
EXTRAS_SECONDS = (1.5, 4.0)               # for what is added beside the rows of a query: at least, whatever the query took, and at most
EXTRA_QUICK = 0.25                        # of each one of them, also when that time is over: a look by an index takes less
SQL_MAX_ROWS = 200
SQL_MAX_ROWS_HARD = 2000
SQL_MAX_CELL_CHARS = 2000
SQL_MAX_VALUE_BYTES = 200_000          # the longest text of the database has 32,000
SQL_MAX_RESULT_CHARS = 1_000_000       # of one result, counted while it is read
SQL_MAX_LENGTH = 20_000
SQL_LIST_RUTS = 50                     # of a query, looked up for the note about hidden ones
SQL_LIST_PURCHASES = 50                # of a result, whose suppliers are given apart
LARGEST = 5                            # purchases of each currency, listed whatever the limit
TIES = 20                              # ids listed of the purchases with the same amount
TIED_AMOUNTS = 10                      # of each currency in a query, looked for in all of its rows
MOST_AMOUNTS = 80                      # different ones looked for at once
PER_PURCHASE = 10                      # purchases of each currency added up, when the rows of a query are by supplier
PER_PURCHASE_CURRENCIES = 4            # of them, pesos and dollars first
SQL_LIMIT_PURCHASES = 400              # looked at for those totals
YEAR_LARGEST = 3                       # purchases of each year and currency beside a total of the whole State
SEARCH_LARGEST = 60_000                # awards of a search whose lines are read for the largest ones
SEARCH_BUYERS = 12                     # agencies counted in a search, and units of each
SEARCH_UNITS = 5
SEARCH_NAMED = 5                         # agencies in the sentence of a search
SUPPLIER_BUYERS = 20                     # rows of the buyers of a supplier
OTHER_CURRENCIES = 6                   # listed beside a query of one
SQL_MAX_WORDS = 12                     # of a name to look for
NORM_MAX_CHARS = 20_000
SUBLIST_MAX = 200
TEXT_MAX_CHARS = 1000                  # of any argument but sql
PARAMS_MAX = 200
HEAP_LIMIT_BYTES = 300_000_000         # of SQLite, for the whole process
LIST_MAX = 100
SCHEMA_CACHE_SECONDS = 60
# What a query may read: only what is listed here. A new table of the schema must be put in one of the lists (there is a test).
INTERNAL_TABLES = frozenset({"documentos_personales", "raw_files", "raw_items", "pipeline_runs", "archivos"})
PUBLIC_TABLES = frozenset("""
    publicaciones proveedores proveedor_nombres adjudicaciones items_llamado participantes relaciones adjuntos rupe_registro rupe_archivos
    ocds_archivos ocds_llamados ocds_items_llamado ocds_resultados ocds_adjudicaciones ocds_compradores compras recoleccion recoleccion_tramos cobertura_mensual
    mayores_compras totales_anuales
""".split())
PUBLIC_VIEWS = frozenset("""
    v_lineas v_adjudicaciones v_proveedor_anual v_comprador_anual v_comprador_proveedor v_cobertura_rupe v_cobertura_fuentes v_publicaciones_estado
""".split())
PUBLIC_FTS = ("compras_fts", "publicaciones_fts")
PUBLIC_MARK = "copia_publica"          # only in the copy made by `rupe publish`
_TABLE_FUNCTIONS = frozenset({"json_each", "json_tree"})
_HIDDEN = INTERNAL_TABLES | {PUBLIC_MARK, "dbstat", "bytecode", "tables_used", "fts5vocab", "fts3tokenize"}
_INDEX_TABLE = re.compile(rf"(?:{'|'.join(PUBLIC_FTS)})_(?:data|idx|content|docsize|config)\b", re.I)
_READABLE = PUBLIC_TABLES | PUBLIC_VIEWS | frozenset(PUBLIC_FTS) | _TABLE_FUNCTIONS


def is_index_table(name: str) -> bool:
    return name in PUBLIC_FTS or _INDEX_TABLE.fullmatch(name) is not None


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


def _norm_capped(value):
    """A call of a Python function cannot be interrupted, so its input is bounded."""
    return norm(value[:NORM_MAX_CHARS] if isinstance(value, (str, bytes)) else value)


def is_public_copy(db_path=None) -> bool:
    """Is this the copy of `rupe publish`, which holds no personal documents?"""
    conn = connect_ro(db_path)
    try:
        names = {r[0] for r in conn.execute("select name from sqlite_master where type = 'table'")}
    finally:
        conn.close()
    return PUBLIC_MARK in names and not names & INTERNAL_TABLES


def _copy_is_masked(conn) -> bool | None:
    """Was this copy made with the masking on? None for a database that is no copy. One made before the setting existed has no such column: masked."""
    columns = {r[1] for r in conn.execute(f"pragma table_info({PUBLIC_MARK})")}
    if not columns:
        return None
    return "enmascarada" not in columns or bool(conn.execute(f"select coalesce(max(enmascarada), 1) from {PUBLIC_MARK}").fetchone()[0])


def is_unmasked_copy(db_path=None) -> bool:
    conn = connect_ro(db_path)
    try:
        return _copy_is_masked(conn) is False
    finally:
        conn.close()


def masking(db_path=None) -> bool:
    """Is anything withheld in the results of this database? By the setting (RUPE_MASK), or because the copy was made with the masking on: its numbers are not in it."""
    if settings.MASK:
        return True
    conn = connect_ro(db_path)
    try:
        return _copy_is_masked(conn) is True
    finally:
        conn.close()


def connect_ro(db_path=None) -> sqlite3.Connection:
    path = _db_path(db_path)
    if not path.exists():
        raise ToolError("no_database", f"database not found: {path}", "run `rupe replay` first, or set RUPE_DB_PATH")
    conn = sqlite3.connect(f"file:{quote(str(path.resolve()))}?mode=ro", uri=True, timeout=15, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout = 15000")
    for name in ("rupe_norm", "reso_norm"):      # the sister project's name works too
        conn.create_function(name, 1, _norm_capped, deterministic=True)
    conn.create_function("rupe_iniciales", 1, lambda v: unir_iniciales(v[:NORM_MAX_CHARS]) if isinstance(v, str) else None, deterministic=True)
    if not conn.execute("select 1 from sqlite_master where name = 'compras'").fetchone():
        conn.close()
        raise ToolError("not_ready", "the database was made by an earlier version and has no unified tables", "run `rupe suppliers` once")
    return conn


_TABLE_PRAGMAS = frozenset({"table_info", "table_xinfo"})
_READ_PRAGMAS_NO_ARG = frozenset({"page_count", "page_size", "data_version"})     # FTS5 reads data_version
_DENIED_FUNCTIONS = frozenset({"load_extension", "fts3_tokenizer", "readfile", "writefile", "edit",
                               "sqlite_compileoption_get", "sqlite_compileoption_used"})


def _authorizer(hidden, action, arg1, arg2, dbname, source):
    """Allow reading the public tables and nothing else."""
    if action == sqlite3.SQLITE_READ:
        name = (arg1 or "").lower()
        # FTS5 reads its own tables through this same connection; sql_query refuses a statement that names them
        if name in _READABLE or is_index_table(name):
            return sqlite3.SQLITE_OK
        # A WITH name arrives like this, without database or column. So does count(*) of a table: `hidden` has every real one.
        # Reading a column of a real table always brings its database, and is refused below.
        if dbname is None and not arg2 and name not in hidden and not name.startswith(("sqlite_", "pragma_")):
            return sqlite3.SQLITE_OK
        return sqlite3.SQLITE_DENY
    if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_RECURSIVE):
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION:
        return sqlite3.SQLITE_DENY if (arg2 or "").lower() in _DENIED_FUNCTIONS else sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_PRAGMA:
        name = (arg1 or "").lower()
        if (name in _TABLE_PRAGMAS and (arg2 or "").lower() in _READABLE) or (name in _READ_PRAGMAS_NO_ARG and arg2 is None):
            return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


class _Clock:
    """When the statements of a connection are stopped. It may be set again: what is added to a result has its own time."""

    def __init__(self, seconds: float):
        self.stopped = False
        self.allow(seconds)

    def allow(self, seconds: float) -> None:
        self.deadline = time.monotonic() + seconds

    def left(self) -> float:
        return self.deadline - time.monotonic()

    def check(self) -> int:
        if self.left() >= 0:
            return 0
        self.stopped = True
        return 1


def _guarded(db_path, timeout_s: float, clock: _Clock | None = None) -> sqlite3.Connection:
    """Read-only connection with the authorizer and a deadline. Every tool query runs on one."""
    conn = connect_ro(db_path)
    conn.execute("pragma query_only = on")
    conn.execute("pragma trusted_schema = off")
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, SQL_MAX_VALUE_BYTES)
    for limit, value in ((sqlite3.SQLITE_LIMIT_ATTACHED, 0), (sqlite3.SQLITE_LIMIT_COLUMN, 60), (sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 100),
                         (sqlite3.SQLITE_LIMIT_COMPOUND_SELECT, 20), (sqlite3.SQLITE_LIMIT_SQL_LENGTH, SQL_MAX_LENGTH),
                         (sqlite3.SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 1000), (sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 200),
                         (sqlite3.SQLITE_LIMIT_WORKER_THREADS, 0)):
        conn.setlimit(limit, value)
    conn.execute("pragma cache_size = -16384")
    conn.execute(f"pragma hard_heap_limit = {HEAP_LIMIT_BYTES}")
    hidden = _HIDDEN | {n for (n,) in conn.execute("select lower(name) from sqlite_master where type in ('table', 'view')")} \
        | {n for (n,) in conn.execute("select lower(name) from pragma_module_list")}
    conn.set_authorizer(partial(_authorizer, hidden))
    clock = clock or _Clock(timeout_s)
    clock.allow(timeout_s)
    conn.set_progress_handler(clock.check, 2000)
    return conn


# ---------------------------------------------------------------- rupe_sql_query

_SQL_HINT = ("one read-only statement: SELECT, WITH ... SELECT or pragma table_info(compras). "
             "The tables: compras, v_adjudicaciones, compras_fts, rupe_registro, proveedores, participantes, relaciones, mayores_compras")
_TABLES_HINT = ("the tables and views are compras (one row per publication), v_adjudicaciones (one per award line: suppliers and money), compras_fts (full text), rupe_registro (the register), proveedores, "
                "participantes, relaciones and mayores_compras (the ten largest purchases of each year and currency of the whole State). pragma table_info(compras) lists the columns of one. rupe_describe_schema, only if you have that tool, has them all")
_COVERAGE_HINT = ("the coverage is no table nor column: it is the field `cobertura` of the result of every rupe_sql_query with a count, a sum or a date, and `coverage.frase` of the other tools. Copy it from a result you already have")
_FTS_HINT = ("FTS5: select from compras_fts join compras c on c.pid = compras_fts.rowid where "
             "compras_fts match 'ambulancia* OR \"equipo medico\"'. Words are AND-ed; OR / NOT are binary and in "
             "capitals; terms with - / . go in double quotes")


_FINAL = "has no award in the loaded data. That is final: do not look for it by name. Say it with the years of coverage: no award here does not prove that it never sold to the state"
_NO_DUBIOUS_HERE = ("the filter monto_dudoso = 0 leaves the flagged lines out, so this result does not say whether there are any: do not say that there are none")
_NO_NUMBER = "sin número: citar por su publicacion_id"
_HIDDEN_RUT = ("the RUT of a possible natural person (sole proprietors too) is never given nor found here. Look for the name "
               "(rupe_find_supplier, and denominacion_norm in rupe_registro) before saying that it is not in the data or in the register")
_UNKNOWN_RUT = "no supplier and no row of the register has it, and nothing is hidden here. Check its digits, or look for the name"


def _cell(value) -> tuple[Any, bool]:
    if isinstance(value, (bytes, memoryview)):
        return f"<blob {len(value)} bytes>", True
    if isinstance(value, str) and len(value) > SQL_MAX_CELL_CHARS:
        return f"{value[:SQL_MAX_CELL_CHARS]} … [+{len(value) - SQL_MAX_CELL_CHARS} chars]", True
    return value, False


# Columns asked for where they are not, and where they are.
_ELSEWHERE = {
    ("compras", "descripcion"): ("compras has no descripcion: what was bought is in its column articulos (and the subject in objeto). The description of each award line is descripcion in v_adjudicaciones, "
                                 "where publicacion_id in (select id from ...)"),
    ("proveedores", "proveedor_id"): "in proveedores the proveedor_id is the column id: select id as proveedor_id, nombre, rut from proveedores",
    ("compras", "rubro_principal"): ("rubro_principal is no column: the tools add it. Select publicacion_id, objeto and articulos from compras, and the result brings rubro_principal_por_publicacion for the awards "
                                     "of several items without objeto. An outcome that is not an award has no lines: name it by objeto or articulos"),
    ("v_adjudicaciones", "rubro_principal"): "rubro_principal is no column: it is the descripcion with the largest sum(monto_sin_impuestos) of the purchase. Select publicacion_id and group_concat(distinct descripcion), and the result brings rubro_principal_por_publicacion",
}


def _column_hint(db_path, sql: str, column: str) -> str:
    bare = column.split(".")[-1].strip('"`[] ').lower()
    if bare in ("cobertura", "coverage"):
        return _COVERAGE_HINT
    words = {w.lower() for w in re.findall(r"\w+", sql)}
    parts = [hint for (table, name), hint in _ELSEWHERE.items() if name == bare and table in words][:1]
    conn = connect_ro(db_path)
    try:
        for name in [*sorted(PUBLIC_VIEWS), *sorted(PUBLIC_TABLES)]:
            if name in words:
                columns = [r[1] for r in conn.execute(f'pragma table_info("{name}")')]
                close = difflib.get_close_matches(bare, columns, n=3, cutoff=0.6)
                parts.append(f"{name} has: {', '.join(columns)}" + (f" (closest: {', '.join(close)})" if close and bare not in columns else ""))
    finally:
        conn.close()
    return ". ".join(parts[:3]) or _TABLES_HINT


_JOIN_HINT = ("do not join compras or compras_fts straight to v_adjudicaciones, which reads every line: pick the ids first, "
              "with h as materialized (select id from compras where ...) select ... from v_adjudicaciones where publicacion_id in (select id from h)")


_MATCH_ALIAS = re.compile(rf"\b({'|'.join(PUBLIC_FTS)})\s+(?:as\s+)?(\w+)", re.I)
_TOP_HINT = ("the largest purchases of the whole State, by year and currency, are ready in the table mayores_compras: select anio, moneda, puesto, publicacion_id, fecha, total_sin_impuestos, inciso, que, empate_con, source_url "
             "from mayores_compras where puesto <= 3 order by anio, moneda, puesto (of all the years: order by total_sin_impuestos desc within one moneda). "
             "For those of each buyer, rank with the ids and sums alone (publicacion_id, anio, moneda, sum(monto_sin_impuestos)), without texts or source_url, and "
             "take those afterwards for the few ids kept; or one query for each year, with order by and limit. For one buyer or supplier, largest of rupe_buyer_awards and rupe_supplier_awards has them")


def _sql_error(exc: Exception, timeout_s: float, sql: str, db_path) -> ToolError:
    message, low = str(exc), str(exc).lower()
    join_hint = f"; {_JOIN_HINT}" if re.search(r"\bv_(adjudicaciones|lineas)\b", sql, re.I) else ""
    if re.search(r"\b(?:row_number|rank|dense_rank)\s*\(", sql, re.I):
        join_hint = f"; {_TOP_HINT}" + (join_hint if re.search(r"\b(?:from|join)\s+compras", sql, re.I) else "")
    elif re.search(r"\bv_(adjudicaciones|lineas)\b", sql, re.I) and re.search(r"\border\s+by\b", sql, re.I) and "publicacion_id" in sql:
        join_hint = f"; {_TOP_HINT}{join_hint}"
    if "interrupted" in low:
        return ToolError("timeout", f"query stopped after {timeout_s:g} s",
                         "filter by anio, inciso_norm or rut, or use compras_fts match instead of LIKE" + join_hint)
    if "disk is full" in low:
        return ToolError("too_large", "the query needs more temporary space than there is",
                         "filter more (anio, inciso_norm, rut), or sort and group fewer rows. For a ranking, rank the ids alone first, "
                         "then fetch texts and links with `publicacion_id in (select ...)`: no texts inside the ranking and no "
                         "correlated subqueries" + join_hint)
    if any(s in low for s in ("not authorized", "authorization denied", "prohibited", "readonly", "too many attached")):
        return ToolError("not_allowed", message, _SQL_HINT)
    if "one statement at a time" in low:
        return ToolError("multiple_statements", message, "send a single statement")
    hint = None
    missing = message.split(":", 1)[-1].strip().lower() if "no such column" in low else ""
    if table := next((t for t, alias in _MATCH_ALIAS.findall(sql) if alias.lower() == missing), None):
        hint = f"MATCH takes the table's own name, not its alias: where {table} match '...' (the alias can stay in the join)"
    elif "function match" in low and len(re.findall(r"\bmatch\b", _unquoted(sql), re.I)) > 1:
        hint = "write one MATCH, with OR inside its text: where compras_fts match '\"a\" OR \"b\"', not two conditions joined by OR"
    elif "fts5" in low or "unterminated string" in low or "function match" in low:
        hint = _FTS_HINT
    elif "no such column" in low or "ambiguous column" in low:
        hint = _column_hint(db_path, sql, message.split(":", 1)[-1].strip())
    elif re.search(r"\bilike\b", sql, re.I) and "syntax error" in low:
        hint = "SQLite has no ILIKE. LIKE already ignores the case of A-Z but not accents: use the *_norm columns (capitals without accents), or rupe_norm(column) like '%WORD%'"
    elif "syntax error" in low and re.search(r"\bqualify\b", _unquoted(sql), re.I):
        hint = ("QUALIFY is not SQLite: filter the window column (puesto) in an outer query or CTE, "
                "select * from (select ..., row_number() over (partition by ... order by ...) as puesto from ...) where puesto <= 5")
    elif "number of bindings" in low:
        hint = ("the SQL has no ? placeholders: drop params, or write ? where each value goes (a ? between quotes is text)" if re.search(r"\buses 0\b", low)
                else "params must have one value for each ? of the SQL, in order (a ? between quotes is text); for a list of values, rut in (select value from json_each(?)) with one JSON text")
    elif "syntax error" in low and re.search(r"\)\s*(?:union|intersect|except)\b|\b(?:union(?:\s+all)?|intersect|except)\s*\(", sql, re.I):
        hint = ("SQLite does not take parentheses around the branches of a UNION. Write select ... union all select ...; a branch with its own ORDER BY or LIMIT "
                "goes in a subquery: select * from (select ... limit 5) union all select * from (select ... limit 5)")
    elif "no such table" in low:
        hint = _COVERAGE_HINT if re.search(r"\b(?:cobertura|coverage)$", low.strip()) else _TABLES_HINT
    elif "window function" in low:
        hint = ("SQLite does not take a window function, nor its alias, in the WHERE, GROUP BY or HAVING of the same SELECT: filter the window column in an outer query or CTE, "
                "select * from (select ..., row_number() over (partition by ... order by ...) as puesto from ...) where puesto <= 5")
    elif "distinct aggregates" in low:
        hint = ("SQLite takes one argument with DISTINCT: group_concat(distinct x), whose separator is a comma. For another separator: "
                "replace(group_concat(distinct x), ',', ' | ') when no value has a comma, or group_concat(x, ' | ') over a subquery with select distinct")
    elif "not allowed in the group by" in low:
        hint = ("GROUP BY names (by position or alias) a column of the select list that is an aggregate (sum, count, max ...). Group by the plain columns only, "
                "written by name: group by publicacion_id, moneda")
    return ToolError("sqlite_error", message, hint)


def _asked_ruts(conn, text: str, masked: bool = True) -> tuple[list[dict], list[str]]:
    """The RUTs written in a query: those known here, and those that no table gives. With the masking on, one of a possible natural person is among the second, whatever the database."""
    known, absent = [], []
    try:
        for rut in list(dict.fromkeys(re.findall(r"(?<!\d)\d{12}(?!\d)", text)))[:SQL_LIST_RUTS]:
            registered = conn.execute("select denominacion, posible_persona_fisica from rupe_registro where rut = ?", (rut,)).fetchone()
            supplier = conn.execute("select nombre, posible_persona_fisica, n_adjudicaciones from proveedores where rut = ?", (rut,)).fetchone()
            if (found := [row for row in (registered, supplier) if row]) and not (masked and any(row["posible_persona_fisica"] for row in found)):
                known.append({"rut": rut, "nombre": found[0][0], "rut_en_registro": registered is not None, "adjudicaciones_en_total": supplier["n_adjudicaciones"] if supplier else 0})
            else:
                absent.append(rut)
    except sqlite3.Error:            # no time left: the result is worth more than the note
        pass
    return known, absent


def _unquoted(sql: str) -> str:
    """The statement with its texts and comments in blank, every other character in its place."""
    return re.sub(r"'(?:[^']|'')*'|\"[^\"]*\"|`[^`]*`|\[[^\]]*\]|--[^\n]*|/\*.*?\*/", lambda m: " " * len(m[0]), sql, flags=re.S)


def _outline(sql: str) -> str:
    """The same, with what is in parentheses in blank too: only the words of the outer statement are left."""
    out, depth = [], 0
    for char in _unquoted(sql):
        depth -= char == ")"
        out.append(" " if depth > 0 else char)
        depth += char == "("
    return "".join(out)


def _limit_may_cut(sql: str, returned: int) -> bool:
    """May a LIMIT have left rows out? Not when there are fewer rows than it allows. One inside a subquery, or that is not a plain number: nobody knows."""
    outer = re.findall(r"\blimit\b(.*)", _outline(sql), re.I | re.S)
    if len(re.findall(r"\blimit\b", _unquoted(sql), re.I)) > len(outer):
        return True
    return any(not (m := re.fullmatch(r"\s*(\d+)\s*;?\s*", tail)) or returned >= int(m[1]) for tail in outer)


def _cuts_a_ranking(sql: str, returned: int) -> bool:
    """Sums by group, and as many rows as the outer LIMIT, without a total of all beside them."""
    whole, limit = _unquoted(sql), re.search(r"\bgroup\s+by\b.*\blimit\s+(\d+)\s*;?\s*$", _outline(sql), re.I | re.S)
    return limit is not None and 1 < returned == int(limit[1]) and re.search(r"\bsum\s*\(", whole, re.I) is not None and not re.search(r"\bover\b", whole, re.I)


_KEY = r"(?:\w+\.)?(anio|moneda)"


_BY_GROUP = re.compile(r"(?P<head>(?:\s*with\b.*?)?\bselect\b)(?P<items>.*?)(?P<body>\bfrom\b.*?)\bgroup\s+by\b(?P<by>.*?)(?P<tail>\border\s+by\b.*|\blimit\b.*|;?\s*)", re.I | re.S)


def _without_years(sql: str) -> str | None:
    """The same query for all its years together, when it is one that groups by year, or by year and currency, and nothing else."""
    flat = _outline(sql)
    parts = _BY_GROUP.fullmatch(flat)
    if not parts or "?" in sql[parts.start("tail"):] or re.search(r"\b(?:union|intersect|except|having|over|window)\b|\bselect\s+distinct\b", flat, re.I) or len(re.findall(r"\bselect\b", flat, re.I)) != 1:
        return None
    items, start = [], parts.start("items")
    for piece in parts["items"].split(","):
        items.append(sql[start:start + len(piece)].strip())
        start += len(piece) + 1
    plain = {n: m[1].lower() for n, item in enumerate(items, 1) if (m := re.fullmatch(rf"{_KEY}(?:\s+(?:as\s+)?\w+)?", item, re.I))}
    by = {plain.get(int(term)) if re.fullmatch("[0-9]+", term) else m[1].lower() if (m := re.fullmatch(_KEY, term, re.I)) else None for term in map(str.strip, parts["by"].split(","))}
    figures = [item for n, item in enumerate(items, 1) if n not in plain]
    if "anio" not in by or None in by or set(plain.values()) != by or not figures or re.search(r"\w+_anual\b", sql, re.I):
        return None
    # a window or a subquery by year means nothing without the years
    if any(re.search(r"\b(?:over|select|anio)\b", f, re.I) for f in figures) or not all(re.match(r"(?:round\s*\(\s*)?(?:sum|count|min|max|total)\s*\(", f, re.I) for f in figures):
        return None
    if "moneda" not in by and re.search(r"\bmonto_", sql, re.I) and not re.search(r"\bmoneda\s*=", sql, re.I):       # a sum of several currencies is no figure to give
        return None
    kept = [item for n, item in enumerate(items, 1) if plain.get(n) != "anio"]
    group = " group by moneda order by moneda" if "moneda" in by else ""
    return f"{sql[:parts.end('head')]} {', '.join(kept)} {sql[parts.start('body'):parts.end('body')]}{group}"


_TABLE_CONDITION = (r"(?:moneda\s*(?:=\s*'\w+'|in\s*\(\s*'\w+'(?:\s*,\s*'\w+')*\s*\))"
                    r"|anio\s*(?:(?:=|>=?|<=?)\s*\d{4}|between\s+\d{4}\s+and\s+\d{4}|in\s*\(\s*\d{4}(?:\s*,\s*\d{4})*\s*\)))")
_LINE_CONDITION = r"(?:es_venta\s*=\s*0|monto_dudoso\s*=\s*0)"
_STATE_BODY = re.compile(rf"\s*from\s+v_adjudicaciones\s+where\s+({_LINE_CONDITION}|{_TABLE_CONDITION})((?:\s+and\s+(?:{_LINE_CONDITION}|{_TABLE_CONDITION}))*)\s*", re.I)
_SANE_CASE = r"case\s+when\s+monto_dudoso\s*=\s*0\s+then\s+"
_ONE_LEFT_OUT = re.compile(rf"sum\s*\(\s*case\s+when\s+monto_dudoso\s*=\s*0\s+and\s+publicacion_id\s*(?:<>|!=)\s*'(\w+)'\s+then\s+monto_sin_impuestos\s+end\s*\)", re.I)
# a figure over the lines: the column of `totales_anuales` that has it, and the one when the query leaves the flagged lines out
_STATE_FIGURES = [(re.compile(pattern, re.I), *columns) for pattern, *columns in (
    (r"count\s*\(\s*\*\s*\)", "sum(lineas)", "sum(lineas - lineas_dudosas)"),
    (r"count\s*\(\s*distinct\s+publicacion_id\s*\)", "sum(publicaciones)", "sum(publicaciones_sin_dudosas)"),
    (rf"count\s*\(\s*distinct\s+{_SANE_CASE}publicacion_id\s+end\s*\)", "sum(publicaciones_sin_dudosas)", "sum(publicaciones_sin_dudosas)"),
    (r"sum\s*\(\s*monto_dudoso\s*\)", "sum(lineas_dudosas)", "0"),
    (r"sum\s*\(\s*monto_sin_impuestos\s*\)", "sum(total_sin_impuestos)", "sum(total_sin_impuestos_sin_dudosas)"),
    (rf"sum\s*\(\s*{_SANE_CASE}monto_sin_impuestos\s+end\s*\)", "sum(total_sin_impuestos_sin_dudosas)", "sum(total_sin_impuestos_sin_dudosas)"),
    (r"sum\s*\(\s*case\s+when\s+monto_dudoso\s*=\s*1\s+then\s+monto_sin_impuestos\s+end\s*\)", "sum(monto_lineas_dudosas)", "null"))]


def _state_conditions(body: str) -> tuple[str, bool] | None:
    """Of a query over every line of the State without its sales: its conditions on year and currency, and whether it leaves the flagged lines out. None: it has any other condition."""
    if not (whole := _STATE_BODY.fullmatch(body)):
        return None
    found = re.findall(rf"{_LINE_CONDITION}|{_TABLE_CONDITION}", f"{whole[1]}{whole[2]}", re.I)
    lines = {re.match(r"\w+", c)[0].lower() for c in found if re.match(r"es_venta|monto_dudoso", c, re.I)}
    return (" and ".join(c for c in found if not re.match(r"es_venta|monto_dudoso", c, re.I)) or "1 = 1", "monto_dudoso" in lines) if "es_venta" in lines else None


def _from_state_table(conn, whole: str, params) -> list | None:
    """The answer to a query of `_without_years` read from `totales_anuales`, which has every line already added up: the same figures without reading the lines again.
    None: it asks for something that the table does not have, or the table is not there."""
    flat = _outline(whole)
    parts = re.fullmatch(r"(?P<head>\s*select\b)(?P<items>.*?)(?P<body>\bfrom\b.*?)(?P<by>\bgroup\s+by\b.*)?", flat, re.I | re.S)
    if params or not parts or not (found := _state_conditions(whole[parts.start("body"):parts.end("body")])):
        return None
    (where, sane), columns, start = found, [], parts.start("items")
    for piece in parts["items"].split(","):
        item, start = whole[start:start + len(piece)].strip(), start + len(piece) + 1
        if m := re.fullmatch(r"moneda(?:\s+(?:as\s+)?(\w+))?", item, re.I):
            columns.append(f'moneda as "{m[1] or item}"')
            continue
        m = re.fullmatch(r"(?P<figure>.*\))(?:\s*\bas\s+(?P<alias>\w+)|\s+(?P<bare>\w+)|)", item, re.I | re.S)
        rounded = re.fullmatch(r"round\s*\(\s*(.*\))\s*(?:,\s*(\d))?\s*\)", m["figure"], re.I | re.S) if m else None
        figure = rounded[1] if rounded else m["figure"] if m else ""
        if one := _ONE_LEFT_OUT.fullmatch(figure):
            value = (f"case when sum(publicaciones_sin_dudosas) > (select count(distinct publicacion_id) from v_adjudicaciones a where publicacion_id = '{one[1]}' and es_venta = 0 and monto_dudoso = 0 and {where}{{same}}) "
                     f"then sum(total_sin_impuestos_sin_dudosas) - coalesce((select sum(monto_sin_impuestos) from v_adjudicaciones a where publicacion_id = '{one[1]}' and es_venta = 0 and monto_dudoso = 0 and {where}{{same}}), 0) end"
                     ).replace("{same}", " and a.moneda is t.moneda" if parts["by"] else "")
        else:
            value = next((with_all if not sane else without for pattern, with_all, without in _STATE_FIGURES if pattern.fullmatch(figure)), None)
        if value is None or '"' in item:
            return None
        columns.append(f"{f'round({value}, {rounded[2] or 0})' if rounded else value} as \"{m['alias'] or m['bare'] or item}\"")
    try:
        if not conn.execute("select 1 from totales_anuales limit 1").fetchone():
            return None
        return conn.execute(f"select {', '.join(columns)} from totales_anuales t where {where} {whole[parts.start('by'):parts.end('by')] if parts['by'] else ''}").fetchall()
    except sqlite3.OperationalError as exc:
        if "interrupted" in str(exc):
            raise
        return None                            # a copy made before that table existed


def _adds_up(totals: list, columns: list, rows: list) -> bool:
    """Are these totals the sum of the rows by year, each of them rounded? Otherwise the table was made from other lines than those there are now."""
    names = [name.lower() for name in columns]
    for total in totals:
        keys = {k.lower(): total[k] for k in total.keys()}
        where = {names.index(k): v for k, v in keys.items() if k in names and (isinstance(v, str) or k == "moneda")}
        mine = [row for row in rows if all(row[i] == v for i, v in where.items())]
        if not mine or any(k in names and names.index(k) not in where and abs((v or 0) - sum(row[names.index(k)] or 0 for row in mine)) > 0.51 * (len(mine) + 1) for k, v in keys.items()):
            return False
    return bool(totals)


def _all_years(conn, sql: str, params, columns: list, rows: list) -> tuple[list[dict], bool]:
    """The totals of a result by year, and whether they come from `totales_anuales`: a bot gave the years and not the total, which it must not add by hand. Never the sum of the rows: a count of distinct
    things, or a rounded amount, is not."""
    years = {row[i] for row in rows for i, name in enumerate(columns) if name.lower() == "anio"}
    if len(years) < 2 or not (query := _without_years(sql)):
        return [], False
    try:
        found = _from_state_table(conn, query, params)
        ready = found is not None and _adds_up(found, columns, rows)
        return [{k: _cell(r[k])[0] for k in r.keys()} for r in (found if ready else conn.execute(query, params if params is not None else []))], ready
    except (sqlite3.Error, ValueError):        # no time left: the result is worth more than its total
        return [], False


def _flagged_lines(rows) -> list[dict]:
    """From rows by year and currency: how many lines are flagged in each year, in all currencies, and their amount in each. A bot gave 1, 5, 4 and 3 as 'one to three a year'."""
    years: dict = {}
    for row in sorted(rows, key=lambda r: (r["anio"] or 0, r["moneda"] or "")):
        year = years.setdefault(row["anio"], {"anio": row["anio"], "lineas_dudosas": 0, "monto_sin_impuestos_por_moneda": {}})
        if row["lineas_dudosas"]:
            year["lineas_dudosas"] += row["lineas_dudosas"]
            year["monto_sin_impuestos_por_moneda"][row["moneda"] or "sin moneda"] = row["monto_lineas_dudosas"]
    return list(years.values())


def _flagged_by_year(conn, sql: str, params, ready: bool = False) -> list[dict]:
    """The flagged lines of a query of v_adjudicaciones by year, with its own filters. `ready`: its totals were in `totales_anuales`, and these are too."""
    if not re.search(r"\bv_adjudicaciones\b", sql, re.I) or _filters_dubious(sql) or not _without_years(sql):
        return []
    parts = _BY_GROUP.fullmatch(_outline(sql))
    items = sql[parts.start("items"):parts.end("items")]
    conditions = " ".join([*_CASE.findall(items), *re.findall(r"\bfilter\s*\([^()]*\)", items, re.I)])
    # filters on the flag would count none, and a figure with a condition of its own (one buyer) is not of every line
    if ("?" in items or re.search(r"\bmonto_dudoso\b", sql[:parts.start("items")] + sql[parts.end("items"):], re.I) or re.search(r"\biif\s*\(", items, re.I)
            or re.search(r"\b(?:inciso|unidad|proveedor|rut|descripcion|objeto|tipo_|es_venta|posible_|numero|fecha|estado|fuente)", conditions, re.I)):
        return []
    body = sql[parts.start("body"):parts.end("body")]
    if ready and (state := _state_conditions(body)):
        try:
            if found := conn.execute(f"select anio, moneda, lineas_dudosas, round(monto_lineas_dudosas, 2) as monto_lineas_dudosas from totales_anuales where {state[0]}").fetchall():
                return _flagged_lines(found)
        except sqlite3.Error:                  # no time left
            return []
    try:
        return _flagged_lines(conn.execute(f"{sql[:parts.end('head')]} anio, moneda, sum(monto_dudoso) as lineas_dudosas, round(sum(case when monto_dudoso = 1 then monto_sin_impuestos end), 2) as monto_lineas_dudosas "
                                           f"{sql[parts.start('body'):parts.end('body')]} group by anio, moneda", params if params is not None else []).fetchall())
    except (sqlite3.Error, ValueError):        # no time left, or a WITH without those columns
        return []


_AMOUNT_COLUMN = re.compile(r"(?:total|monto|importe|suma|(?:round\s*\(\s*)?sum\s*\(\s*(?:\w+\.)?monto)(?!.*(?:general|moneda|dudos|l[ií]neas|items|proveedor|compras|publicacion|cantidad))", re.I)


_RANKS = re.compile(r"\b(?:row_number|rank|dense_rank|percent_rank|ntile)\s*\(", re.I)
_RANK_ALIAS = re.compile(r"\s*(?:as\s+)?(\w+)", re.I)


def _after_parenthesis(text: str, start: int) -> int:
    """Where the parenthesis opened before `start` ends."""
    depth = 1
    while depth and start < len(text):
        depth += {"(": 1, ")": -1}.get(text[start], 0)
        start += 1
    return start


def _rank_aliases(plain: str) -> set | None:
    """The names of the ranking columns of a statement without texts. None: one has no name, or a window that is not written in place."""
    names = set()
    for m in _RANKS.finditer(plain):
        over = re.compile(r"\s*over\s*\(", re.I).match(plain, _after_parenthesis(plain, m.end()))
        alias = _RANK_ALIAS.match(plain, _after_parenthesis(plain, over.end())) if over else None
        if not alias or alias[1].lower() in _CLAUSES:
            return None
        names.add(alias[1].lower())
    return names


_PER_ROW_RANK = re.compile(r"\bpartition\s+by\b[^()]*\b(?:publicacion_id|proveedor_id|proveedor|rut)\b", re.I)
_COMPARED = re.compile(r"(?<![\w.])(?:\w+\.)?(\w+)(?:\s*[<>=!]|\s+(?:between\b|in\s*\())", re.I)            # min( is no column m
_COLUMNS_COMPARED = frozenset("""anio fecha moneda es_venta monto_dudoso monto_sin_impuestos inciso inciso_norm unidad_ejecutora unidad_norm rut proveedor_id proveedor posible_persona_fisica publicacion_id id pid clase estado
    fuente tipo_procedimiento numero objeto descripcion original_id compras_fts""".split())


def _with_every_row(sql: str) -> tuple[str | None, bool]:
    """The same query without its order, its outer LIMIT and its outer `where puesto <= 5`, and whether one of those two was there. None: what cuts it is somewhere else."""
    flat = _outline(sql)
    if end := re.search(r";\s*$", flat):
        flat = flat[:end.start()]
    if ";" in flat:
        return None, True
    if len(re.findall(r"\blimit\b", _unquoted(sql), re.I)) > len(re.findall(r"\blimit\b", flat, re.I)):
        return None, True
    cut = False
    if limit := re.search(r"\blimit\b(.*)$", flat, re.I | re.S):
        if not re.fullmatch(r"\s*\d+\s*", limit[1]):
            return None, True
        flat, cut = flat[:limit.start()], True
    if order := re.search(r"\border\s+by\b(?!.*\border\s+by\b)(.*)$", flat, re.I | re.S):
        if "?" in sql[order.start():order.end()]:
            return None, True
        flat = flat[:order.start()]
    plain = _unquoted(sql)[:len(flat)]
    if _RANKS.search(plain):
        # one that numbers the lines of each purchase chooses which line counts: it is part of the question
        if (names := _rank_aliases(plain)) is None or _PER_ROW_RANK.search(plain):
            return None, True
        if (where := re.search(r"\bwhere\s+(?:\w+\.)?(\w+)\s*(?:<=|<)\s*\d+\s*$", flat, re.I)) and where[1].lower() in names:
            flat, cut = flat[:where.start()], True
            plain = plain[:len(flat)]
        if {name.lower() for name in _COMPARED.findall(plain)} - _COLUMNS_COMPARED:          # the place under this name or another one
            return None, True
    return sql[:len(flat)], cut


def _returns_every_row(sql: str, returned: int, more: bool) -> bool:
    """Are the rows returned all that there are? No limit cut them, and no place (puesto <= 5) is asked for."""
    if more or _limit_may_cut(sql, returned):
        return False
    plain = _unquoted(sql)
    if not _RANKS.search(plain):
        return True
    compared = {name.lower() for name in _COMPARED.findall(plain)}
    return not compared & (_rank_aliases(plain) or set()) and compared <= _COLUMNS_COMPARED


def _over_every_row(conn, every: str, params, columns: list, then: str) -> list:
    """Run `then` over the table `todas_las_filas`, with the rows of the query `every` and its columns named c0, c1, ..."""
    head = f"with todas_las_filas({', '.join(f'c{n}' for n in range(len(columns)))}) as (\n{every}\n) "
    return conn.execute(head + then, params if params is not None else []).fetchmany(SQL_MAX_ROWS_HARD)


_PART_OF_LARGEST = re.compile(r"\b(?:inciso|inciso_norm|unidad_ejecutora|que|rubro_principal|fecha|proveedores)\s*(?:[<>=!]|like\b|in\b|not\b|between\b)", re.I)
_MORE_TIES = "Puede haber otras compras con el mismo monto que las de esta consulta, que no se pudieron buscar"


def _ranked_columns(sql: str, columns: list) -> tuple[int, int, int | None] | None:
    """Where the amount, the publication and the currency are, in a query of purchases."""
    amount = next((i for i, name in enumerate(columns) if _AMOUNT_COLUMN.match(name)), None)
    if amount is None or "publicacion_id" not in columns:
        return None
    return amount, columns.index("publicacion_id"), columns.index("moneda") if "moneda" in columns else None


def _ties(conn, sql: str, params, columns: list, rows: list, more: bool) -> tuple[list[dict], str | None]:
    """Of a ranking of purchases: those of the same amount among the largest of each currency, and a warning when there may be more. One of two equal ones was given as the only one, and
    two of three when the limit left the third out: they are looked for in every row of the query, not in those returned."""
    where = _ranked_columns(sql, columns)
    if not where or not re.search(r"\border\s+by\b.*\bdesc\b", _unquoted(sql), re.I | re.S):
        return [], None
    amount, pid, currency = where
    found: dict = {}
    last: dict = {}
    seen = set()
    for row in rows:
        if isinstance(row[amount], (int, float)) and row[amount] and math.isfinite(row[amount]):
            key = row[currency] if currency is not None else None
            if row[amount] > last.get(key, row[amount]):          # in another order, by date: no ranking
                return [], None
            last[key] = row[amount]
            if (row[pid], key) in seen:                           # one row for each supplier: the amount is not that of the purchase
                return [], None
            seen.add((row[pid], key))
            found.setdefault(key, {}).setdefault(round(row[amount], 2), []).append(row[pid])
    largest = {(key, total): ids for key, totals in found.items() for total, ids in sorted(totals.items(), reverse=True)[:TIED_AMOUNTS]}
    if not largest:
        return [], None
    warning, counted = None, {}
    try:
        every, cut = _with_every_row(sql)
        amounts = sorted({total for _, total in largest}, reverse=True)
        if _returns_every_row(sql, len(rows), more):
            pass
        elif every is None or len(amounts) > MOST_AMOUNTS and (cut or more):
            warning = _MORE_TIES
        elif cut or more:
            same = " or ".join(f"abs(c{amount} - ({total!r})) < 0.006" for total in amounts)
            money = f"c{currency}" if currency is not None else "null"
            for own, total, key in _over_every_row(conn, every, params, columns, f"select c{pid}, c{amount}, {money} from todas_las_filas where {same}"):
                if isinstance(total, (int, float)) and (ids := largest.get((key, round(total, 2)))) is not None and own not in ids:
                    ids.append(own)
        # the rows of this table end at the tenth place of each year, and its empate_con goes on
        if re.search(r"\bmayores_compras\b", sql, re.I) and not _PART_OF_LARGEST.search(_unquoted(sql)):
            for (key, total), ids in largest.items():
                shown = [i for i in ids if isinstance(i, str)][:SQL_LIST_PURCHASES]
                for others, n in conn.execute(f"select empate_con, empates from mayores_compras where publicacion_id in ({_marks(shown)}) and abs(total_sin_impuestos - ?) < 0.6 and empates > 0", [*shown, total]).fetchall():
                    ids += [i for i in others.split(",") if i not in ids]
                    counted[key, total] = max(counted.get((key, total), 0), n + 1)
    except (sqlite3.Error, ValueError, TypeError):        # no time or no space left
        warning = _MORE_TIES
    ties = [{"moneda": key, "total": total, "publicaciones": ids[:TIES]} | ({"publicaciones_total": max(len(ids), counted.get((key, total), 0))} if len(ids) > TIES else {}) for (key, total), ids in largest.items() if len(ids) > 1]
    if warning:
        for tie in ties:            # no list that looks whole
            warning += f". Con {_n(round(tie['total']))} se ven al menos {', '.join(map(str, tie['publicaciones']))}"
        return [], warning
    return ties, None


def _per_purchase(conn, sql: str, params, columns: list, rows: list, more: bool) -> tuple[list[dict], int]:
    """When the rows are by supplier, each purchase added up and numbered by its amount, over every row of the query: an auction with seven winners was the largest, and no row said so.
    Only when the sum of its rows is that of its award lines: otherwise the query leaves some out, or its amount is something else."""
    where = _ranked_columns(sql, columns)
    if not where or not re.search(r"\bv_adjudicaciones\b", sql, re.I):
        return [], 0
    amount, pid, currency = where
    pairs = [(row[pid], row[currency] if currency is not None else None) for row in rows]
    only = None if currency is not None else (m[1] or "") if (m := _ONE_CURRENCY.search(_filters_alone(sql))) and _one_currency(sql) else ""
    every, cut = _with_every_row(sql)
    several = len(set(pairs)) < len(pairs) or (cut or more) and any(re.search(r"\b(?:proveedor_id|proveedor|rut)\b", group, re.I) for group in _GROUP_BY.findall(sql))       # the others may be after the limit
    if not several or only == "" or every is None:
        return [], 0
    money = f"c{currency}" if currency is not None else f"'{only}'"
    try:
        # by currency, or the many of one would leave no place to the others; and those equal to one of the first
        found = _over_every_row(conn, every, params, columns, f"""
            , cada as materialized (select *, row_number() over (partition by moneda order by abs(total) desc, id) as lugar, count(*) over () as de, max(n) over () as veces, count(*) over (partition by moneda) as suyas
                                    from (select c{pid} as id, {money} as moneda, sum(c{amount}) as total, count(*) as n from todas_las_filas where c{amount} is not null group by 1, 2))
            select id, moneda, total, n, lugar, de, veces, suyas from cada where lugar <= {PER_PURCHASE + 1} or (coalesce(moneda, ''), total) in (select coalesce(moneda, ''), total from cada where lugar <= {PER_PURCHASE})
            order by moneda = 'UYU' desc, moneda = 'USD' desc, suyas desc, moneda, lugar limit {SQL_LIMIT_PURCHASES}""")
        if not found or found[0][6] == 1:
            return [], 0
        keys = list(dict.fromkeys(row[1] for row in found))[:PER_PURCHASE_CURRENCIES]
        found = [tuple(row) for row in found if row[1] in keys]
        ids, exact, known = list(dict.fromkeys(row[0] for row in found)), {}, {}
        sane = " and monto_dudoso = 0" if _filters_dubious(sql) else ""
        for start in range(0, len(ids), 50):
            part = ids[start:start + 50]
            exact |= {(r["publicacion_id"], r["moneda"]): dict(r) for r in conn.execute(
                f"select publicacion_id, moneda, round(sum(monto_sin_impuestos), 2) as total, count(distinct proveedor_id) as proveedores, max(es_venta) as venta from v_adjudicaciones where publicacion_id in ({_marks(part)}){sane} group by publicacion_id, moneda", part)}
            known |= {r["id"]: r for r in conn.execute(f"select id, fecha, source_url, substr(coalesce(objeto, articulos), 1, 160) as que from compras where id in ({_marks(part)})", part)}
    except (sqlite3.Error, ValueError, TypeError):
        return [], 0
    out = []
    for key in keys:
        each = [(own, exact.get((own, key)), total, n) for own, currency_, total, n, *_ in found if currency_ == key]
        if any(own not in known or line is None or line["total"] is None or abs(line["total"] - total) > 0.51 * n for own, line, total, n in each):
            return [], 0
        for place, (own, line, _, _) in enumerate(sorted(each, key=lambda e: -abs(e[1]["total"]))[:PER_PURCHASE], 1):
            same = [other for other, its, _, _ in each if other != own and its["total"] == line["total"]][:TIES]
            out.append({"puesto": place} | _cite({"publicacion_id": own, "fecha": known[own]["fecha"], "moneda": key, "total_sin_impuestos": line["total"], "proveedores": line["proveedores"],
                                                  "que": known[own]["que"], "source_url": known[own]["source_url"]}) | ({"ingreso_del_estado": True} if line["venta"] else {})
                       | ({"empate_con": same, "enlaces_empate": {i: known[i]["source_url"] for i in same}} if same else {}))
    return out, found[0][5]


_INTENDENCIA_ALONE = re.compile(r"\binciso_norm\s*=\s*'(INTENDENCIA DE [A-Z ]+)'", re.I)


def _without_the_junta(conn, sql: str, params, columns: list, rows: list) -> dict | None:
    """Counts of `compras` by inciso_norm = 'INTENDENCIA DE X' alone, asked again without the Junta Departamental: 209 'sin efecto' of both were given as the Intendencia's, which had 206.
    None: another kind of query, or the Junta has nothing in it."""
    plain = _unquoted(sql)
    if (len(found := list(_INTENDENCIA_ALONE.finditer(sql))) != 1 or "--" in sql or "/*" in sql or len(rows) > SQL_LIST_PURCHASES or not re.search(r"\b(?:count|sum)\s*\(", plain, re.I) or re.search(r"\bor\b|\bnot\s+(?:\w+\.)?inciso_norm\b", plain, re.I)
            or {t.lower() for t in re.findall(r"\b(?:from|join)\s+(\w+)", plain, re.I)} - {"compras", "compras_fts"}):
        return None
    where = found[0]
    prefix = m[0] if (m := re.search(r"\w+\.$", sql[:where.start()])) else ""
    try:
        alone = [[_cell(v)[0] for v in row] for row in conn.execute(f"{sql[:where.end()]} and {prefix}unidad_norm = '{where[1]}'{sql[where.end():]}", params if params is not None else []).fetchmany(SQL_LIST_PURCHASES + 1)]
    except (sqlite3.Error, ValueError):        # no time left
        return None
    return {"unidad_norm": where[1].upper(), "columns": columns, "rows": alone} if alone and alone != rows else None


def _suppliers_sentence(conn, sql: str, params, rows: list) -> str | None:
    """How many suppliers a ranking of them has, over every one: its rows were counted (1.410), and one of them was 538 natural persons together."""
    parts = _BY_GROUP.fullmatch(flat := _outline(sql))
    if len(rows) < 2 or not parts or len(re.findall(r"\bselect\b", flat, re.I)) != 1 or re.search(r"\b(?:union|intersect|except|having|window)\b", flat, re.I):
        return None
    items, body = _unquoted(sql)[parts.start("items"):parts.end("items")], sql[parts.start("body"):parts.end("body")]
    by = {w.lower() for w in re.findall(r"[a-z_]\w*", _unquoted(sql)[parts.start("by"):parts.end("by")], re.I)}
    places = {items.count("?"), _unquoted(sql)[parts.start("tail"):].count("?")}
    if (not re.fullmatch(r"from\s+v_adjudicaciones\s+where\b.*", body.strip(), re.I | re.S) or not by & {"proveedor_id", "proveedor", "rut"} or by & {"publicacion_id", "anio", "fecha", "inciso", "inciso_norm", "unidad_norm", "unidad_ejecutora"}
            or places != {0} or re.search(r"\b(?:rut|proveedor_id|proveedor|posible_persona_fisica)\b", _unquoted(body), re.I)):        # of some suppliers only
        return None
    grouped = "moneda" in by or _one_currency(sql)
    try:
        found = conn.execute(f"{sql[:parts.end('head')]} {'moneda' if grouped else 'null'}, count(distinct case when posible_persona_fisica = 0 then proveedor_id end), count(distinct case when posible_persona_fisica = 1 then proveedor_id end), count(*) "
                             f"{body}\n{' group by moneda order by count(distinct proveedor_id) desc' if grouped else ''}", params if params is not None else []).fetchall()
    except (sqlite3.Error, ValueError):        # no time left
        return None
    return " ".join(f"{f'En {_in_currency(currency)}, ' if grouped else 'En total, '}{_n(firms + people)} {'proveedor' if firms + people == 1 else 'proveedores distintos'}: {_n(firms)} {'empresa u organismo' if firms == 1 else 'empresas y organismos'}"
                    f" y {_n(people)} {'persona física' if people == 1 else 'personas físicas'}." for currency, firms, people, _ in found if firms + people) or None


_PEOPLE = "(PERSONAS FISICAS)"


def _largest_sentence(found: list[dict], partial: set) -> str:
    """The largest purchase of each year and currency in lines to be copied together: of a list of three for each, a few were picked and a whole year was left out."""
    lines = []
    for row in (r for r in found if r["puesto"] == 1):
        ties = f"; igual monto: publicación {', '.join(row['empate_con'])}" if row.get("empate_con") else ""
        what = " ".join((row.get("que") or "objeto no indicado").split())
        lines.append(f"- {row['anio']}{' (parcial)' if row['anio'] in partial else ''}, {row['moneda']} {_n(round(row['total_sin_impuestos']))}: {row['inciso'] or _NO_BUYER}, {what[:70].strip()}{'…' if len(what) > 70 else ''}, {row['cita']}{ties}"
                     + (f" [{row['aviso_lineas_repetidas']}]" if row.get("aviso_lineas_repetidas") else ""))
    return "\n".join(["La mayor compra de cada año en cada moneda, sin impuestos:", *lines]) if lines else ""


def _numbered_companies(sql: str, columns: list, rows: list) -> tuple[list[dict], list[dict]]:
    """A ranking of suppliers with the natural persons in one of its rows: the places of the others, without it, and that row apart. The companies after it were numbered one place too low."""
    who = next((i for i in range(len(columns)) if any(isinstance(row[i], str) and norm(row[i]) == _PEOPLE for row in rows)), None)
    amount = next((i for i, name in enumerate(columns) if _AMOUNT_COLUMN.match(name) and i != who), None)
    flat = _outline(sql)
    if re.search(r"\boffset\b|\blimit\s+\d+\s*,", flat, re.I) or not re.search(r"\bdesc\b", flat, re.I):          # not from the first one
        return [], []
    if who is None or amount is None or "puesto" in columns or {"anio", "publicacion_id"} & set(columns):
        return [], []
    currency = columns.index("moneda") if "moneda" in columns else None
    places, people, last, seen = [], [], {}, set()
    for row in rows:
        key = row[currency] if currency is not None else None
        if not isinstance(row[amount], (int, float)) or row[amount] > last.get(key, row[amount]) or (row[who], key) in seen:
            return [], []
        last[key] = row[amount]
        seen.add((row[who], key))
        if norm(row[who] or "") == _PEOPLE:
            people.append({name: value for name, value in zip(columns, row) if value is not None})
        else:
            places.append({"puesto": 1 + sum(p.get("moneda") == key for p in places), "quien": row[who], **({"moneda": key} if currency is not None else {}), "total": row[amount]})
    return places[:SQL_LIST_PURCHASES], people


_STATE_WORDS = frozenset("from v_adjudicaciones where and in between es_venta monto_dudoso moneda anio".split())


def _largest_of_years(conn, sql: str, columns: list, rows: list) -> list[dict]:
    """Beside the totals by year of the whole State, its largest purchases of those years: ranking them takes more space than there is."""
    parts = _BY_GROUP.fullmatch(_outline(sql)) if "anio" in columns and _without_years(sql) else None
    body = _unquoted(sql)[parts.start("body"):parts.end("body")].lower() if parts else ""
    rest = re.sub(r"\bmonto_dudoso\s*=\s*0\b", " ", re.sub(r"\bes_venta\s*=\s*0\b", " ", body))
    if "v_adjudicaciones" not in body or "es_venta" not in body or re.search(r"\b(?:es_venta|monto_dudoso)\b", rest) or set(re.findall(r"[a-z_]\w*", body)) - _STATE_WORDS:
        return []
    years = sorted({row[columns.index("anio")] for row in rows if isinstance(row[columns.index("anio")], int)})[-10:]
    shown = {row[columns.index("moneda")] for row in rows} if "moneda" in columns else {m[1]} if (m := _ONE_CURRENCY.search(sql)) and m[1] else set()
    shown = [m for m in ("UYU", "USD") if m in shown] or sorted(m for m in shown if m)[:2]
    try:
        found = [dict(r) for r in conn.execute("select anio, moneda, puesto, publicacion_id, fecha, total_sin_impuestos, inciso, substr(que, 1, 120) as que, lineas_dudosas, aviso_lineas_repetidas, empate_con, source_url "
                                               f"from mayores_compras where puesto <= ? and anio in ({_marks(years)}) and moneda in ({_marks(shown)}) order by anio, moneda desc, puesto", [YEAR_LARGEST, *years, *shown])]
    except sqlite3.Error:            # a copy made before that table existed, or no time left
        return []
    for row in found:
        row["empate_con"] = row["empate_con"].split(",") if row["empate_con"] else None
    found = [{k: v for k, v in _cite(row).items() if v is not None and k != "source_url" and (k, v) != ("lineas_dudosas", 0)} for row in found]
    return _say_no_buyer([{"inciso": None} | row for row in found])


# What is known of a purchase and no column says. Repeated lines are not marked: in most purchases they are separate lots (docs/bulk.md).
_WARNINGS = {"i410825": "cerca de la mitad de los UYU 30.266 millones de esta compra (todos sus proveedores) está en líneas que repiten otra, probablemente por error de la fuente"}


def _warn(rows: list[dict]) -> list[dict]:
    for row in rows:
        if warning := _WARNINGS.get(row["publicacion_id"]):
            row["aviso_lineas_repetidas"] = warning
    return rows


_CASE = re.compile(r"\bcase\b(?:(?!\bcase\b).)*?\bend\b", re.I | re.S)
_GROUP_BY = re.compile(r"\bgroup\s+by\b(.*?)(?=\border\s+by\b|\bhaving\b|\blimit\b|\bgroup\s+by\b|\)|$)", re.I | re.S)
_ONE_OF_SEVERAL = re.compile(r"\b(?:max|min)\s*\(\s*(?:\w+\.)?(?:proveedor|rut|posible_persona_fisica)\s*\)|(?<![\w.])(?:\w+\.)?proveedor\b(?!\s*(?:like|not|in|is|glob|[=<>!]))", re.I)


def _filters_dubious(sql: str) -> bool:
    """Does it leave the flagged lines out of everything, and not only of one sum (case when monto_dudoso = 0 ...)?"""
    sql = re.sub(r"'[^']*'|\bfilter\s*\([^()]*\)", " ", sql, flags=re.I)
    while (shorter := _CASE.sub(" ", sql)) != sql:
        sql = shorter
    return re.search(r"\bmonto_dudoso\s*(?:=\s*0|(?:<>|!=|<)\s*1)\b", sql, re.I) is not None


def _takes_one_supplier(sql: str) -> bool:
    """Does it group by purchase and show one name or flag of its suppliers, whichever it is?"""
    groups = _GROUP_BY.findall(sql)
    return (any(re.search(r"\bpublicacion_id\b|^\s*\d", g, re.I) for g in groups) and not any(re.search(r"\b(?:proveedor_id|proveedor|rut)\b", g, re.I) for g in groups)
            and _ONE_OF_SEVERAL.search(re.sub(r"(?:\bcount|\bgroup_concat)\s*\([^()]*\)", " ", sql, flags=re.I)) is not None)


_PICKS_ONE = re.compile(r"\b(max|min|first_value|last_value|nth_value|group_concat|string_agg)\s*\(", re.I)
_NAME_WORDS = {"proveedor", "nombre", "nombre_norm", "proveedor_nombre", "denominacion", "denominacion_norm"}
_RUT_WORDS = {"rut", "proveedor_rut"}
_CLAUSES = {"select", "distinct", "from", "where", "join", "on", "group", "order", "having", "limit", "union", "window"}
_NO_ALIAS = {"end", "null", "asc", "desc", "as"}
_RUT_CELL = re.compile(r"\s*\d{12}(?:\s*[,;|/]\s*\d{12})*\s*")
_A_RUT = re.compile(r"(?<!\d)\d(?:[ .-]?\d){11}(?!\d)")                  # written with a dash or dots too
_BUYER_COLUMN = re.compile(r"inciso|unidad|comprador|organismo", re.I)
_RUT_LEFT_OUT = "(RUT omitido)"


def _renamed(text: str, words: set) -> set:
    """`words` with the aliases of every expression that reads one of them, through any number of subqueries."""
    tokens, known = re.findall(r"\w+|[^\w\s]", text), set(words)
    lists = re.findall(r"\b\w+\s*\(([\w\s,]+)\)\s+as\s+(?:(?:not\s+)?materialized\s+)?\(", text)       # with t(a, b) as (...): which is which is not looked at
    if words & set(tokens):
        known |= {name for names in lists for name in re.findall(r"\w+", names)}

    def close(item):
        """The last word of an item of a list is its alias, when a word or a parenthesis comes before it."""
        if len(item) > 1 and re.fullmatch(r"\w+", item[-1]) and item[-1] not in _NO_ALIAS and re.fullmatch(r"\w+|\)", item[-2]) and known & set(item[:-1]):
            known.add(item[-1])

    for _ in range(10):                                  # aliases of aliases
        before, stack = len(known), [([], [])]          # of each open parenthesis: the item being read, and the words of all
        for token in tokens:
            item, every = stack[-1]
            if token == "(":
                stack.append(([], []))
            elif token == ")" and len(stack) > 1:
                close(item)
                stack.pop()
                stack[-1][0].extend([*every, ")"])
                stack[-1][1].extend(every)
            elif token == "," or token in _CLAUSES:
                close(item)
                item.clear()
            else:
                item.append(token)
                every.append(token)
        close(stack[-1][0])
        if len(known) == before:
            break
    return known


def _picks_name_and_rut(sql: str) -> bool:
    """Does it take a name with one max or min and a RUT with another, over rows of several suppliers? Each comes from its own row."""
    text = re.sub(r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S)
    text = re.sub(r'["`\[\]]', "", text).lower()
    names, ruts = _renamed(text, _NAME_WORDS), _renamed(text, _RUT_WORDS)
    picked = []
    for m in _PICKS_ONE.finditer(text):
        depth, end = 1, m.end()
        while depth and end < len(text):
            depth += {"(": 1, ")": -1}.get(text[end], 0)
            end += 1
        picked.append((m[1] in ("group_concat", "string_agg"), set(re.findall(r"\w+", text[m.end():end]))))
    if not any(words & names and not whole for whole, words in picked) or not any(words & ruts for _, words in picked):
        return False
    outer = re.search(r"\bgroup\s+by\b(.*)", _outline(text), re.S)        # each row is one supplier
    return not (outer and set(re.findall(r"\w+", re.split(r"\b(?:order|having|limit)\b", outer[1])[0])) & {"proveedor_id", "proveedor", "rut"})


def _ruts_of(value) -> list[str]:
    """The RUTs of a cell that holds nothing else, also one read as a number."""
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 10**10 <= value < 10**12 and value == int(value):
        return [f"{int(value):012}"]
    return re.findall(r"\d{12}", value) if isinstance(value, str) and _RUT_CELL.fullmatch(value) else []


def _ruts_in(value) -> list[str]:
    return _ruts_of(value) or ([re.sub(r"\D", "", r) for r in _A_RUT.findall(value)] if isinstance(value, str) else [])


def _leave_out_foreign_ruts(db_path, sql: str, columns: list, rows: list[list]) -> int:
    """Take the RUT out of the rows where it stands beside the name of another supplier: max(proveedor), max(rut) put a natural person's name beside a company's RUT.
    The values decide, whatever the aliases: a RUT stays when its own supplier's name is in the row, or when no supplier's name is. With a max or min of both (`picks`), each RUT
    needs its own name, and no other supplier's may be there. On its own connection: a query that used up its time must not skip this."""
    picks = _picks_name_and_rut(sql)
    found = {n: ruts for n, row in enumerate(rows) if (ruts := {r for value in row for r in (_ruts_in if picks else _ruts_of)(value)})}
    if not found:
        return 0
    texts = [i for i, name in enumerate(columns) if not _BUYER_COLUMN.search(name)]
    normal = {value: norm(value) for n in found for i in texts if isinstance(value := rows[n][i], str) and len(value) <= 300 and not _ruts_of(value)}
    owners: dict[str, set] = {}
    conn = connect_ro(db_path)
    try:
        asked = json.dumps(sorted(set().union(*found.values())))
        for rut, name in conn.execute("select p.rut, p.nombre from proveedores p where p.rut in (select value from json_each(?1)) union select p.rut, n.nombre from proveedores p join proveedor_nombres n on n.proveedor_id = p.id "
                                      "where p.rut in (select value from json_each(?1)) union select rut, denominacion from rupe_registro where rut in (select value from json_each(?1))", (asked,)):
            owners.setdefault(rut, set()).add(norm(name or ""))
        if not owners:                                            # numbers of 12 digits that are no RUT
            return 0
        seen = json.dumps(sorted(set(normal.values()) - {""}))
        others = {name for (name,) in conn.execute("select nombre_norm from proveedores where nombre_norm in (select value from json_each(?1)) union select denominacion_norm from rupe_registro "
                                                   "where denominacion_norm in (select value from json_each(?1))", (seen,))}
        others |= {norm(name) for (name,) in conn.execute("select nombre from proveedor_nombres where nombre in (select value from json_each(?))", (json.dumps(sorted(normal)),))}
        if others:        # the state's agencies and units are suppliers too
            others -= {name for (name,) in conn.execute("select distinct inciso_norm from compras where inciso_norm in (select value from json_each(?1)) union select distinct unidad_norm from compras where unidad_norm in (select value from json_each(?1))",
                                                        (json.dumps(sorted(others)),))}
    finally:
        conn.close()
    left_out = 0
    for n, ruts in found.items():
        row, ruts = rows[n], {r for r in ruts if r in owners}
        shown = [name for i in texts if isinstance(row[i], str) and (name := normal.get(row[i]))]
        own = {r for r in ruts if any(name in owners[r] or len(name) >= 8 and any(o.startswith(name) for o in owners[r]) for name in shown)}
        foreign = (others & set(shown)) - {name for r in ruts for name in owners[r]}
        if picks:
            own |= {r for r in ruts for value in row if isinstance(value, str) and r in _ruts_in(value) and any(name and name in norm(value) for name in owners[r])}
            a_name = any(isinstance(value, str) and not value.startswith("http") and len(re.findall(r"[^\W\d_]", value)) > 3 for value in row)
            wrong = ruts if foreign else ruts - own if a_name else set()
        else:
            wrong = ruts if foreign and not own else set()
        for i, value in enumerate(row):
            if wrong.isdisjoint(_ruts_in(value)):
                continue
            row[i] = None if _ruts_of(value) else _A_RUT.sub(_RUT_LEFT_OUT, value)
            left_out += 1
    return left_out


_ONE_CURRENCY = re.compile(r"\bmoneda\s*=\s*(?:'(\w+)'|[?:])", re.I)


def _in_other_currencies(sql: str) -> str | None:
    """Of a plain query of v_adjudicaciones with moneda = 'X': the same lines in the other currencies, with the largest purchase of each."""
    if "--" in sql or "/*" in sql or len(re.findall(r"\bmoneda\s*=", _unquoted(sql), re.I)) != 1:      # one in a subquery too: half a change finds nothing
        return None
    sql = sql.strip().rstrip("; \n\t") + "\n limit -1" if not re.search(r"\b(?:group|order)\s+by\b|\blimit\b", _outline(sql), re.I) else sql      # a text at the end is blank in the outline
    flat = _outline(sql)
    parts = re.fullmatch(r"(?P<with>\s*with\b.*?)?\bselect\b(?P<items>.*?)(?P<from>\bfrom\s+v_adjudicaciones(?:\s+(?:as\s+)?(?!where\b)\w+)?\s+where\b)(?P<where>.*?)(?P<tail>\b(?:group|order)\s+by\b.*|\blimit\b.*|;?\s*)", flat.rstrip(), re.I | re.S)
    if not parts or "?" in sql[parts.start("items"):parts.end("items")] + sql[parts.start("tail"):] or re.search(r"\b(?:union|intersect|except|having|window)\b", flat, re.I) or len(re.findall(r"\bselect\b", flat, re.I)) != 1:
        return None
    where = parts["where"]
    if re.search(r"\bor\b|\bnot\s+(?:\w+\.)?moneda\b", where, re.I) or len(mentions := list(re.finditer(r"\bmoneda\b", where, re.I))) != 1:
        return None
    start = parts.start("where") + mentions[0].start()
    if not (one := _ONE_CURRENCY.match(sql, start)) or not one[1]:
        return None
    lines = f"{sql[parts.start('from'):start]}moneda <> '{one[1]}'{sql[one.end():parts.end('where')]}"
    return (f"{sql[:parts.end('with')] if parts['with'] else ''} select moneda, count(*) as publicaciones, round(sum(t), 2) as total_sin_impuestos, publicacion_id, round(t, 2) as total, max(abs(t)) as mayor "
            f"from (select publicacion_id, moneda, sum(monto_sin_impuestos) as t {lines} group by publicacion_id, moneda) group by moneda order by publicaciones desc")


def _other_currencies(conn, sql: str, params) -> list[dict] | None:
    """None: this query cannot be asked again like that, or there was no time."""
    if not (query := _in_other_currencies(sql)):
        return None
    try:
        rows = [dict(r) for r in conn.execute(query, params if params is not None else [])]
        found = {r["id"]: r for r in conn.execute(f"select id, fecha, source_url from compras where id in ({_marks(rows)})", [r["publicacion_id"] for r in rows])}
    except (sqlite3.Error, ValueError):
        return None
    return [{"moneda": r["moneda"], "publicaciones": r["publicaciones"], "total_sin_impuestos": r["total_sin_impuestos"],
             "mayor": _cite({"publicacion_id": (pid := r["publicacion_id"]), "fecha": found[pid]["fecha"] if pid in found else None, "total_sin_impuestos": r["total"],
                             "source_url": found[pid]["source_url"] if pid in found else None})} for r in rows]


def _filters_alone(sql: str) -> str:
    """Without what is a condition of one figure, and without comments."""
    while (shorter := _CASE.sub(" ", sql)) != sql:
        sql = shorter
    return re.sub(r"\bfilter\s*\([^()]*\)|--[^\n]*|/\*.*?\*/", " ", sql, flags=re.I | re.S)


def _one_currency(sql: str) -> bool:
    """Do its filters keep one currency, in all of it and not only in one sum?"""
    sql = _filters_alone(sql)
    kept = _ONE_CURRENCY.findall(sql)
    return len(set(kept)) == 1 and ("" not in kept or len(kept) == 1) and not re.search(r"\bnot\s+(?:\w+\.)?moneda\b|\bmoneda\s*(?:in\b|<>|!=|not\b)|\bor\s+(?:\w+\.)?moneda\b", sql, re.I)


def _main_items(conn, ids: list, cond: str = "1=1", params=()) -> dict[tuple, dict]:
    """By purchase and currency, what most of its money is for. A purchase was named after a line that was 3 % of it: articulos goes by the alphabet. Implausible lines left out."""
    out = {}
    for start in range(0, len(ids), 50):
        part = ids[start:start + 50]
        try:
            rows = _rows(conn, f"""
                select * from (select publicacion_id, moneda, descripcion, abs(sum(monto_sin_impuestos)) as monto, sum(abs(sum(monto_sin_impuestos))) over w as todo, count(*) over w as rubros,
                                      row_number() over (partition by publicacion_id, moneda order by abs(sum(monto_sin_impuestos)) desc, descripcion) as puesto
                               from v_adjudicaciones where publicacion_id in ({_marks(part)}) and {cond} and monto_dudoso = 0 group by publicacion_id, moneda, descripcion
                               window w as (partition by publicacion_id, moneda)) where puesto = 1""", [*part, *params])
        except ToolError:            # no time left: the purchases are worth more than their labels
            break
        for row in rows:
            if row["descripcion"] and row["monto"]:
                out[row["publicacion_id"], row["moneda"]] = {"rubro_principal": row["descripcion"][:120], "rubro_principal_pct": round(100 * row["monto"] / row["todo"], 1), "rubros": row["rubros"]}
    return out


_MAIN_NOTE = "rubro_principal is the item with most of the money of the purchase, rubro_principal_pct its share: without objeto, name the purchase by it, not by the first item of articulos or que"
_NO_BUYER = "comprador no indicado"


def _say_no_buyer(rows: list[dict]) -> list[dict]:
    """A purchase without a buyer says so: one was given to the buyer of the row above."""
    for row in rows:
        if row["inciso"] is None:
            row["comprador_nota"] = _NO_BUYER
    return rows


_AMOUNTS = "count(*) lineas, round(sum(monto_sin_impuestos), 2) total_sin_impuestos, sum(monto_dudoso) lineas_dudosas"


_NULL_AMOUNT = ("An award with monto_total null nearly always HAS an amount: sum(monto_sin_impuestos) by moneda in v_adjudicaciones (without taxes). Do not say 'sin monto publicado'")


_WITHOUT_AWARD = frozenset({"llamado", "llamado_cancelado", "desierta", "sin_efecto", "ofertas_rechazadas", "sin_adjudicacion", "lista_corta_seleccionada"})


def _null_amount(sql: str, columns: list, rows: list) -> bool:
    """Does it show the printed total of compras, null in some row that is not a call nor a void outcome?"""
    if not re.search(r"\bmonto_total(?:_con_impuestos)?\b", sql, re.I) or re.search(r"=\s*'llamado'", sql, re.I):
        return False
    amounts = [i for i, name in enumerate(columns) if re.search(r"monto|total|importe", name, re.I)]
    return any(_WITHOUT_AWARD.isdisjoint(row) and any(row[i] is None for i in amounts) for row in rows)


def _marks(values: list) -> str:
    """One ? for each value. Not json_each: the planner does not take that one into the two halves of the view, and reads every line."""
    return ", ".join("?" * len(values))


def _links(conn, ids, most: int = SQL_LIST_PURCHASES) -> dict[str, str]:
    """The link of each publication, for the ids given without one."""
    ids, found = list(dict.fromkeys(i for i in ids if isinstance(i, str)))[:most], {}
    try:
        for start in range(0, len(ids), 50):
            part = ids[start:start + 50]
            found |= dict(conn.execute(f"select id, source_url from compras where id in ({_marks(part)})", part).fetchall())
    except sqlite3.Error:            # no time left
        pass
    return found


_AN_ID = r"i?\d{5,8}"
_ID_COLUMN = re.compile(r"publicaci|(?:^|_)ids?(?:_|$)", re.I)


def _ids_without_link(sql: str, params, columns: list, rows: list) -> list[str]:
    """The publications of a result whose row has no source_url, and those that the query names (sin_i410825): ids were cited without a link."""
    link = columns.index("source_url") if "source_url" in columns else None
    found: dict = {}
    for i, name in enumerate(columns):
        if _ID_COLUMN.search(name) and "proveedor" not in name.lower():
            for row in rows:
                for part in row[i].split(",") if isinstance(row[i], str) else []:
                    if re.fullmatch(_AN_ID, part := part.strip()):          # the link of a row is that of its own id, not of original_id
                        found[part] = found.get(part, False) or link is not None and isinstance(row[link], str) and name.lower() in ("publicacion_id", "id")
    named = re.findall(rf"['\"]({_AN_ID})['\"]", f"{sql} {json.dumps(params, default=str)}".replace("\\", ""))
    return [*(i for i in dict.fromkeys(named) if i not in found), *(i for i, linked in found.items() if not linked)]


def _ids_of_ties(ties: list[dict], columns: list, rows: list) -> list[str]:
    """Those of equal purchases that are in no row: nothing else gives their links."""
    shown = {row[columns.index("publicacion_id")] for row in rows} if "publicacion_id" in columns else set()
    return [i for tie in ties for i in tie["publicaciones"] if i not in shown]


def _cite(row: dict) -> dict:
    """The row with its id, date and link in one text to be copied: an id was cited without its link, and one purchase with the date of another."""
    day = row.get("fecha") or row.get("fecha_publicacion")
    day = f", {day[8:10]}/{day[5:7]}/{day[:4]}" if day else ""
    return {"publicacion_id": row["publicacion_id"], "cita": f"publicación {row['publicacion_id']}{day} ({row['source_url']})"} | row if row.get("source_url") else row


def _by_supplier(conn, ids: list, masked: bool = True) -> list[dict]:
    """What each supplier was awarded in those of the purchases that have several. With the masking on, the natural persons of a purchase are one row."""
    who = ("case when posible_persona_fisica = 1 then 0 else proveedor_id end as quien, publicacion_id, case when posible_persona_fisica = 1 then '(personas físicas)' else proveedor end as proveedor"
           if masked else "proveedor_id as quien, publicacion_id, proveedor")
    ids = list(dict.fromkeys(i for i in ids if isinstance(i, str)))[:SQL_LIST_PURCHASES]
    try:
        rows = [dict(r) for r in conn.execute(
            f"select {who}, {_rut_column(masked)}{_document_columns(masked)}, posible_persona_fisica, "
            f"count(distinct proveedor_id) as proveedores, moneda, {_AMOUNTS} from v_adjudicaciones where publicacion_id in ({_marks(ids)}) "
            "group by publicacion_id, quien, moneda order by publicacion_id, moneda, abs(sum(monto_sin_impuestos)) desc", ids)]
        each: dict[str, set] = {}
        for row in rows:
            each.setdefault(row["publicacion_id"], set()).add(row.pop("quien"))
        many = {row["publicacion_id"] for row in rows if row["proveedores"] > 1 or len(each[row["publicacion_id"]]) > 1}
        return [row for row in rows if row["publicacion_id"] in many]
    except sqlite3.Error:
        return []


def _names_by_an_item(sql: str) -> bool:
    """Does it show one description, or the list of them, for a whole purchase?"""
    return (re.search(rf"\b(?:max|min|group_concat)\s*(?:\(\s*distinct\b|\()[^()]*\bdescripcion\b|\barticulos\b", sql, re.I) is not None
            and not any(re.search(r"\bdescripcion\b", group, re.I) for group in _GROUP_BY.findall(sql)))


def _items_of(conn, ids: list, without_object: bool) -> list[dict]:
    """The main item of the purchases with several. `without_object`: only of those that have no objeto, when the query shows it."""
    try:
        if without_object:
            ids = [r[0] for r in conn.execute(f"select id from compras where id in ({_marks(ids)}) and objeto is null", ids)]
        return [{"publicacion_id": pid, "moneda": currency, "rubro_principal": item["rubro_principal"], "rubro_principal_pct": item["rubro_principal_pct"]}
                for (pid, currency), item in _main_items(conn, ids).items() if item["rubros"] > 1]
    except (sqlite3.Error, ToolError):
        return []


def sql_query(sql: str, params=None, max_rows: int = SQL_MAX_ROWS, *, timeout_s: float | None = None, db_path=None) -> dict:
    if not sql.strip():
        raise ToolError("invalid_arguments", "sql must be a non-empty string", _SQL_HINT)
    if len(sql) > SQL_MAX_LENGTH:
        raise ToolError("invalid_arguments", f"the statement is longer than {SQL_MAX_LENGTH} characters")
    if _INDEX_TABLE.search(sql):
        raise ToolError("not_allowed", "the internal tables of the full-text indexes cannot be read", _FTS_HINT)
    max_rows = max(1, min(int(max_rows), SQL_MAX_ROWS_HARD))
    timeout_s = SQL_TIMEOUT_SECONDS if timeout_s is None else float(timeout_s)
    masked = masking(db_path)
    conn = _guarded(db_path, timeout_s, clock := _Clock(timeout_s))
    started = time.perf_counter()
    try:
        try:
            cur = conn.execute(sql, params if params is not None else [])
            if cur.description is None:
                raise ToolError("not_allowed", "the statement returns no rows; only queries are allowed", _SQL_HINT)
            # one row at a time: what does not fit in the result never stays in memory
            rows, cut, more, size = [], False, False, 0
            for row in cur:
                if len(rows) == max_rows:
                    more = True
                    break
                cells = [_cell(v) for v in row]
                size += sum(len(v) if isinstance(v, str) else 8 for v, _ in cells)
                if size > SQL_MAX_RESULT_CHARS:
                    raise ToolError("result_too_large", f"the result is over {SQL_MAX_RESULT_CHARS} characters",
                                    "ask for fewer rows or columns, or aggregate with count / sum / group by")
                cut = cut or any(c for _, c in cells)
                rows.append([v for v, _ in cells])
        except (sqlite3.Error, sqlite3.Warning, ValueError, OverflowError) as exc:
            raise _sql_error(exc, timeout_s, sql, db_path) from None
        result = {
            "columns": [d[0] for d in cur.description], "rows": rows, "row_count": len(rows),
            "truncated": more, "cells_truncated": cut,
            "query_ms": round((time.perf_counter() - started) * 1000, 1),
        }
        # The query succeeded. What is added to its rows has its own time, and is left out when it ends.
        notes, no_time, end = [], [], time.monotonic() + min(EXTRAS_SECONDS[1], max(EXTRAS_SECONDS[0], clock.left()))

        def extra(name: str, work: Callable, *args):
            clock.stopped = False
            clock.allow(max(EXTRA_QUICK, end - time.monotonic()))
            found = work(*args)
            if clock.stopped:
                no_time.append(name)
            return found

        dated = re.search(r"\banio\b|\bfecha", sql, re.I) is not None
        figures = re.search(r"\b(?:v_adjudicaciones|compras)\b", sql, re.I) is not None and (not rows or re.search(r"\b(?:sum|count)\s*\(", sql, re.I) is not None)
        years, covered = extra("cobertura", _coverage_of_query, conn, sql, params) if dated or figures else ([], None)
        if years and dated:
            result["anios_parciales"] = years
            notes.append("anios_parciales: what the data has of these years, which have no yearly file yet. If the answer touches one, copy its phrase")
        if covered:
            result["cobertura"] = covered
            notes.append("cobertura: the years of this query in one sentence, gaps included: copy it as it is")
        if more:
            notes.append(f"only the first {max_rows} rows are returned and more exist: aggregate, or raise max_rows")
        if "numero" in result["columns"] and any(row[result["columns"].index("numero")] is None for row in rows):
            notes.append(f"numero null = {_NO_NUMBER}, never with the number of another row")
        columns = result["columns"]
        known, absent = extra("ruts_de_la_consulta", _asked_ruts, conn, f"{sql} {params}", masked) if not rows or "rut" in columns else ([], [])
        if absent:
            notes.append(f"RUT {', '.join(absent)}: in no table" + (f". It may be hidden: {_HIDDEN_RUT}" if masked else f": {_UNKNOWN_RUT}"))
        shown = {row[columns.index("rut")] for row in rows} if rows and known else set()
        with_rows, known = sum(k["rut"] in shown for k in known), [k for k in known if k["rut"] not in shown]
        asked = with_rows + len(known) + len(absent)          # fewer than those written when there was no time to look at them all
        if 1 < asked == len(set(re.findall(r"(?<!\d)\d{12}(?!\d)", f"{sql} {params}"))) and "rut" in columns and not more and not _limit_may_cut(sql, len(rows)):
            result["ruts_de_la_consulta"] = {"pedidos": asked, "con_filas": with_rows, "sin_filas": len(known), "no_encontrados": len(absent)}
            notes.append("ruts_de_la_consulta: how many RUTs the query names, and of them how many have rows, have none (ruts_sin_filas) and are in no table: for 'the other seven' copy these counts")
        if known and not more and not _limit_may_cut(sql, len(rows)):
            result["ruts_sin_filas"] = known
            notes.append(f"ruts_sin_filas: RUTs that are known here{' and not hidden' if masked else ''}, and have no row with the filters of this query (adjudicaciones_en_total: their awards with any buyer and year). "
                         "That is the answer, and final: do not look for them by name")
        if not more and not _limit_may_cut(sql, len(rows)) and (years_total := extra("totales_de_la_consulta", _all_years, conn, sql, params, columns, rows))[0]:
            total, ready = years_total
            result["totales_de_la_consulta"] = total
            notes.append("totales_de_la_consulta: the same query for all its years together. An answer with the years gives this count and total too")
            if flagged := extra("lineas_dudosas_por_anio", _flagged_by_year, conn, sql, params, ready):
                result["lineas_dudosas_por_anio"] = flagged
                notes.append("lineas_dudosas_por_anio: the flagged lines of each year in all the currencies of this query. How many there are is said only from here, never as a range")
        if _cuts_a_ranking(sql, len(rows)):
            notes.append("the limit was reached: these rows are not all, and their sum is not the total. For the total use its own query, or a column round(sum(sum(monto_sin_impuestos)) over ())")
        if _null_amount(sql, columns, rows):
            notes.append(_NULL_AMOUNT)
        if _filters_dubious(sql):
            notes.append(_NO_DUBIOUS_HERE)
        try:
            left_out = _leave_out_foreign_ruts(db_path, sql, columns, rows)
            for year in result.get("totales_de_la_consulta", []):
                left_out += _leave_out_foreign_ruts(db_path, sql, list(year), [cells := list(year.values())])
                year |= dict(zip(year, cells))
        except sqlite3.Error:
            raise ToolError("sqlite_error", "the RUTs of this result could not be checked against its names", "try again") from None
        if left_out:
            result["ruts_omitidos"] = left_out
            notes.append("ruts_omitidos: RUTs taken out of these rows (null), because the name beside each was of another supplier: max() and min() take the name and the RUT each on its own. It does not mean that the supplier has no RUT. "
                         "For the pairs group by proveedor_id, or take them from proveedores_por_publicacion")
        if rows and "publicacion_id" in columns and (left_out or _takes_one_supplier(sql)):
            if several := extra("proveedores_por_publicacion", _by_supplier, conn, [row[columns.index("publicacion_id")] for row in rows], masked):
                result["proveedores_por_publicacion"] = several[:SUBLIST_MAX]
                notes.append("some of these purchases have several suppliers: take each name with its own amount from proveedores_por_publicacion (without taxes, every line of the purchase), "
                             "never one name with the amount of all" + (f". It is CUT: only the first {SQL_LIST_PURCHASES} purchases and {SUBLIST_MAX} rows were looked at" if len(several) > SUBLIST_MAX or len({row[columns.index("publicacion_id")] for row in rows}) > SQL_LIST_PURCHASES else ""))
        ids = list(dict.fromkeys(i for row in rows if isinstance(i := row[columns.index("publicacion_id")], str))) if "publicacion_id" in columns else []
        per_purchase, purchases_total = extra("totales_por_publicacion", _per_purchase, conn, sql, params, columns, rows, more)
        ties, more_ties = ([], None) if per_purchase else extra("empates", _ties, conn, sql, params, columns, rows, more)
        if ties:
            result["empates"] = ties
            notes.append("empates: purchases of the same amount among the largest, looked for in every row of the query, also those after its limit: an answer that gives one cites them all, each with its link (enlaces)")
        if more_ties:
            result["aviso_empates"] = f"{more_ties}."
            notes.append("aviso_empates: there may be more ties than can be seen here: say so, and do not give a list of equal purchases as complete")
        if per_purchase:
            result["totales_por_publicacion"] = per_purchase
            result["totales_por_publicacion_total"] = purchases_total
            notes.append("totales_por_publicacion: the rows are by supplier, and a purchase with several is in several; here each purchase is added up over all its suppliers and numbered by its amount in its currency. 'The largest' is puesto 1 of this list, not the largest row"
                         + (". Negative amounts are income of the state (sales, lettings, concessions): the largest is the one furthest from zero" if any(p["total_sin_impuestos"] < 0 for p in per_purchase) else "")
                         + (f". The first {PER_PURCHASE} of each currency (of {PER_PURCHASE_CURRENCIES} at most, pesos and dollars first), of {purchases_total}" if purchases_total > len(per_purchase) else ""))
        places, people = _numbered_companies(sql, columns, rows)
        if places and people:
            result["puestos"], result["personas_fisicas"] = places, people
            notes.append("puestos: the suppliers of this ranking with their place. The natural persons together (personas_fisicas) are no supplier and have no place: give them apart, after the list, and number the others as in puestos")
        if state := extra("mayores_compras_por_anio", _largest_of_years, conn, sql, columns, rows):
            result["mayores_compras_frase"] = _largest_sentence(state, {int(phrase[:4]) for phrase in years if "es parcial" in phrase})
            result["mayores_compras_por_anio"] = state
            notes.append("mayores_compras_frase: the largest purchase of each year and currency, every year: an answer that names largest purchases copies all its lines, each with its link, and drops no year nor currency")
            notes.append(f"mayores_compras_por_anio: the {YEAR_LARGEST} largest purchases of the whole State in each year and currency (pesos and dollars), with their cita: cite from here, without another query. The ten of each are in the table mayores_compras")
        first: dict = {}
        if rows and (said := extra("proveedores_frase", _suppliers_sentence, conn, sql, params, rows)):
            first["proveedores_frase"] = said
            notes.append("proveedores_frase (first of all): how many suppliers the query has, over every one: copy it. The number of rows (filas, row_count) is not that of suppliers when the natural persons are one row")
        if figures and rows and (both := _INTENDENCIA_ALONE.search(sql)) and not re.search(r"\bunidad_(?:norm|ejecutora)\b", sql, re.I):
            if not more and (alone := extra("solo_la_intendencia", _without_the_junta, conn, sql, params, columns, rows)):
                first["solo_la_intendencia"] = alone
                notes.append("solo_la_intendencia (first of all): this query for the Intendencia alone, without the Junta Departamental: for 'la Intendencia' copy these rows, not rows")
            notes.append(f"this query takes in the Junta Departamental too, the legislature. For the Intendencia alone add unidad_norm = '{both[1]}'")
        if warned := {i: _WARNINGS[i] for row in rows for i in row if isinstance(i, str) and i in _WARNINGS}:
            result["avisos_por_publicacion"] = warned
            notes.append("avisos_por_publicacion: say it beside the amount of that purchase")
        if ids and "inciso" in columns and (nobody := list(dict.fromkeys(row[columns.index("publicacion_id")] for row in rows if row[columns.index("inciso")] is None))):
            result["sin_comprador"] = nobody[:SQL_LIST_PURCHASES]
            notes.append(f"sin_comprador: purchases whose inciso is null: say '{_NO_BUYER}', never the buyer of another row")
        if ids and _names_by_an_item(sql) and (items := extra("rubro_principal_por_publicacion", _items_of, conn, ids[:SQL_LIST_PURCHASES], "objeto" in sql.lower())):
            result["rubro_principal_por_publicacion"] = items
            notes.append("rubro_principal_por_publicacion: the item with most of the money of each purchase of several items and no objeto, and its share (rubro_principal_pct). Name the purchase by it: the text in the row may begin with a minor one"
                         + (f". Only the first {SQL_LIST_PURCHASES} purchases were looked at" if len(ids) > SQL_LIST_PURCHASES else ""))
        if rows and (links := extra("enlaces", _links, conn, [*_ids_of_ties(ties, columns, rows), *_ids_without_link(sql, params, columns, rows)], SQL_LIST_PURCHASES + len(_ids_of_ties(ties, columns, rows)))):
            result["enlaces"] = links
            notes.append("enlaces: the link of the publications that have none in their row, or that the query names: whoever cites one puts its link beside it")
        if rows and re.search(r"\bsum\s*\(", sql, re.I) and _one_currency(sql):
            # last: it may use up the time
            others = extra("otras_monedas", _other_currencies, conn, sql, params)
            if others:
                result["otras_monedas"] = others[:OTHER_CURRENCIES]
                if len(others) > OTHER_CURRENCIES:
                    notes.append(_cut("otras_monedas", OTHER_CURRENCIES, len(others), " currencies, those with most purchases first").rstrip(". "))
                notes.append("otras_monedas: this query keeps one currency; the same filters have these purchases in others, the largest of each in mayor. Unless the question is about one currency only, give them too, and say of which currency is 'the largest'")
            elif others is None:
                notes.append("this query keeps one currency: there may be purchases in others. Unless the question is about that one only, ask for them too, and say of which currency is 'the largest'")
        if no_time:
            result["extras_omitidos"] = no_time
            notes.append("extras_omitidos: these additions had no time and are missing: that is unknown, not 'none'. The rows are whole")
        if notes:
            result["note"] = ". ".join(notes)
        return first | result
    finally:
        conn.close()


# ---------------------------------------------------------------- helpers

_YEAR = r"'?((?:19|20)\d\d)(?![\d.])(-\d\d-\d\d)?"
_ABOUT_YEAR = r"\b(?:anio|fecha\w*)\b[^=<>!?:'a-z]{0,12}"


def _bound(sql: str, params) -> str:
    """The statement with its parameters written in it, to read its dates. Without its comments."""
    sql = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S)
    if isinstance(params, dict):
        return re.sub(r"(?<!:)[:@$](\w+)", lambda m: repr(str(params.get(m[1], ""))), sql)
    values = iter(params or [])
    return re.sub(r"'(?:[^']|'')*'|\?", lambda m: repr(str(next(values, ""))) if m[0] == "?" else m[0], sql)


def _in_query(sql: str, params) -> Callable[[int], bool]:
    """Does a query take in a year? Read from its conditions on anio and fecha; with none, or with one that leaves a year out, all of them."""
    text = _bound(sql, params)
    while (shorter := _CASE.sub(" ", text)) != text:          # a condition of one figure is none of the query
        text = shorter
    text = re.sub(r"\bfilter\s*\([^()]*\)", " ", text, flags=re.I)
    if re.search(_ABOUT_YEAR + r"\s*(?:<>|!=|not\b)|\bnot\s*\(?\s*(?:\w+\.)?(?:anio|fecha\w*)\b", text, re.I):
        return lambda year: True
    exact, low, high = set(), [], []
    for m in re.finditer(_ABOUT_YEAR + rf"(<=|>=|<|>|==?|\blike\b)\s*{_YEAR}", text, re.I):
        year, whole = int(m[2]), m[3] is None
        if m[1] in ("<", "<="):
            high.append(year - (m[1] == "<" and (whole or m[3] == "-01-01")))
        elif m[1] in (">", ">="):
            low.append(year + (m[1] == ">" and whole))
        else:
            exact.add(year)
    for m in re.finditer(_ABOUT_YEAR + rf"\bbetween\s+{_YEAR}'?\s+and\s+{_YEAR}", text, re.I):
        low.append(int(m[1]))
        high.append(int(m[3]))
    for m in re.finditer(_ABOUT_YEAR + r"\bin\s*\(([^()]*)\)", text, re.I):
        exact |= {int(y) for y in re.findall(r"(?<!\d)(?:19|20)\d\d(?!\d)", m[1])}
    if exact:
        return exact.__contains__
    return lambda year: (not low or year >= min(low)) and (not high or year <= max(high))


def _years_of(conn) -> tuple[list[int], dict]:
    """The years with outcomes, and the days without any of each yearly file."""
    return ([r[0] for r in conn.execute("select distinct anio from compras where clase = 'resultado' and anio is not null order by 1")],
            {r[0]: json.loads(r[1] or "[]") for r in conn.execute("select anio, max(huecos) from ocds_archivos where tipo = 'zip' group by 1 order by 1")})


def _coverage_of_query(conn, sql: str, params) -> tuple[list[str], str | None]:
    """The phrases of the years without a yearly file that the query takes in, and the sentence with all of its years."""
    try:
        (present, files), asked = _years_of(conn), _in_query(sql, params)
        return [p["frase"] for p in _partial_years(conn, present, files) if asked(p["anio"])], coverage_phrase(conn, present, files, asked)
    except sqlite3.Error:
        return [], None


def coverage_phrase(conn, present: list[int], files: dict, asked: Callable[[int], bool] = lambda year: True) -> str | None:
    """Every year asked for in one sentence to be copied: '2022-2025 completos' was written beside the gap of 2023. With none of them here, all the years there are."""
    years = [y for y in sorted({*present, *files}) if asked(y)] or sorted({*present, *files})
    whole = [str(y) for y in years if y in files and not files[y]]
    partial = {p["anio"]: p["frase"] for p in _partial_years(conn, present, files)}
    parts = [f"{' y '.join(filter(None, (', '.join(whole[:-1]), whole[-1])))} completo{'s' if len(whole) > 1 else ''}"] if whole else []
    parts += [f"{gap_phrase(y, files[y])} (sus totales son un mínimo)" if y in files else partial.get(y, f"{y} es parcial: solo algunas compras") for y in years if str(y) not in whole]
    return f"Cobertura: {'; '.join(parts)}." if parts else None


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
        return [{k: _cell(r[k])[0] for k in r.keys()} for r in conn.execute(sql, params)]
    except sqlite3.OperationalError as exc:
        if "interrupted" in str(exc):
            raise ToolError("timeout", f"query stopped after {SQL_TIMEOUT_SECONDS:g} s", "narrow the dates") from None
        raise


def _words(conn, column: str, text: str) -> tuple[str, list]:
    """Every word of `text` somewhere in the normalized column."""
    words = list(dict.fromkeys(norm(text[:NORM_MAX_CHARS]).split()))
    if len(words) > SQL_MAX_WORDS:
        raise ToolError("invalid_arguments", f"too many words ({len(words)}): give at most {SQL_MAX_WORDS}")
    return " and ".join(f"instr({column}, ?) > 0" for _ in words) or "1=1", words


def _dates(date_from, date_to, column: str) -> tuple[list[str], list]:
    where, params = [], []
    for value, name, op in ((date_from, "date_from", ">="), (date_to, "date_to", "<=")):
        if iso := _iso(value, name):
            where.append(f"{column} {op} ?")
            params.append(iso)
    return where, params


# The RUT of a possible natural person is a number of that person. With the masking on, `rupe publish` takes it out of the served copy, and the tools do not give it from any database.
def _rut_column(masked: bool, column: str = "rut", name: str = "rut", flag: str = "posible_persona_fisica") -> str:
    return f"case when {flag} = 0 then {column} end as {name}" if masked else f"{column} as {name}"


def _document_columns(masked: bool, prefix: str = "") -> str:
    """To follow a rut: the document of who has none. Nothing with the masking on. Filled by `rupe publish`, so null in the full database."""
    return "" if masked else f", {prefix}documento_tipo, {prefix}documento_numero"


def _supplier_columns(masked: bool) -> str:
    return (f"id as proveedor_id, nombre, tipo_doc, {_rut_column(masked)}{_document_columns(masked)}, {_rut_column(masked, 'rut_valido', 'rut_valido')}, posible_persona_fisica, n_adjudicaciones, n_participaciones, "
            "primera_fecha, ultima_fecha, en_rupe, rupe_estado")


_BY_NAME = """
        select {columns} from proveedores where id in (
          select proveedor_id from (select proveedor_id, {key} as nn from proveedor_nombres
                                    union all select id, {own} from proveedores) n where {where})
        order by n_adjudicaciones desc, n_participaciones desc, id limit ?"""


_LIKE_A_RUT = re.compile(r"\D*(\d\D?){11,12}\D*")
_DOCUMENT_LABEL = re.compile(r"^\s*(?:c\.?\s?i\b\.?|c[eé]dula|pasaporte|documento)[\s:.]*", re.I)


def _find_document(conn, text: str) -> list[dict]:
    """By the number of another document, whatever its punctuation: '1.234.567-8', 'AB 123456'."""
    number = re.sub(r"[\W_]", "", _DOCUMENT_LABEL.sub("", text)).upper()
    if sum(c.isdigit() for c in number) < 5 or len(number) > 30:
        return []
    return _rows(conn, f"select {_supplier_columns(False)} from proveedores where documento_numero is not null "
                       "and upper(replace(replace(replace(replace(documento_numero, '.', ''), '-', ''), ' ', ''), '/', '')) = ? order by n_adjudicaciones desc, id", (number,))


def _find(conn, text: str, limit: int, masked: bool = True) -> list[dict]:
    columns = _supplier_columns(masked)
    rut = normalize_rut(text) if _LIKE_A_RUT.fullmatch(text) else None
    if rut:
        return _rows(conn, f"select {columns} from proveedores where rut = ?", (rut,)) or ([] if masked else _find_document(conn, text))
    if not masked and (found := _find_document(conn, text)):
        return found
    as_written = _BY_NAME.format(columns=columns, key="rupe_norm(nombre)", own="nombre_norm", where="{where}"), text
    # 'ciemsa' and 'C.I.E.M.S.A.' are written 'C I E M S A'
    joined = _BY_NAME.format(columns=columns, key="rupe_iniciales(nombre)", own="rupe_iniciales(nombre)", where="{where}"), unir_iniciales(text[:NORM_MAX_CHARS])
    order = (joined, as_written) if re.search(r"\b\w(?:\W+\w)+\b", norm(text)) else (as_written, joined)     # initials in the question: as one word first
    for query, words in order:
        where, params = _words(conn, "n.nn", words)      # the canonical name or any spelling seen
        if params and (found := _rows(conn, query.format(where=where), (*params, limit))):
            return found
    return []


def _registered(conn, rut, name, masked: bool = True) -> list[dict]:
    """Suppliers of the register that never won nor took part, in the shape of `_supplier_columns`. By name, only companies with the masking on."""
    if rut:
        where, params = "rut = ?", [normalize_rut(rut)]
    else:
        where, params = _words(conn, "denominacion_norm", name)
        if not params:
            return []
        where += " and posible_persona_fisica = 0 and rut is not null" if masked else ""
    found = _rows(conn, f"select null as proveedor_id, denominacion as nombre, tipo_doc, {_rut_column(masked)}{_document_columns(masked)}, null as rut_valido, posible_persona_fisica, 0 as n_adjudicaciones, "
                        "0 as n_participaciones, null as primera_fecha, null as ultima_fecha, 1 as en_rupe, estado as rupe_estado "
                        f"from rupe_registro where {where} order by denominacion_norm, rut limit 10", params)
    for item in found:
        item["rut_valido"] = int(rut_valido(item["rut"])) if item["rut"] else None
    return found


def _one_supplier(conn, proveedor_id, rut, name, masked: bool = True) -> dict:
    if name and not rut and _LIKE_A_RUT.fullmatch(name) and normalize_rut(name):
        rut, name = name, None
    if proveedor_id is not None:
        found = _rows(conn, f"select {_supplier_columns(masked)} from proveedores where id = ?", (proveedor_id,))
    elif rut or name:
        if rut and not normalize_rut(rut):
            raise ToolError("invalid_arguments", f"a RUT has 12 digits, got {rut!r}")
        found = _find(conn, str(rut or name), 10, masked)
    else:
        raise ToolError("invalid_arguments", "give proveedor_id, rut or name")
    if not found and proveedor_id is None:
        found = _registered(conn, rut, name, masked)
        if not found:
            hidden = masked and bool(rut or normalize_rut(name))
            raise ToolError("not_found", "no supplier matches, and the RUPE register has none either" + (", or the RUT is hidden" if hidden else "") if conn.execute("select 1 from rupe_registro limit 1").fetchone()
                            else "no supplier matches", ("check the RUT, or try rupe_find_supplier with one distinctive word of the name"
                                                         + (f"; {_HIDDEN_RUT}" if hidden else "")))
    if not found:
        raise ToolError("not_found", "no supplier matches", "try rupe_find_supplier with one distinctive word of the name")
    exact = [f for f in found if name and norm(f["nombre"]) == norm(name)]
    if len(exact) == 1:
        return exact[0]
    if len(found) > 1:
        raise ToolError("ambiguous", f"{len(found)} or more suppliers match", "call again with proveedor_id or rut" + ("" if masked or all(f["proveedor_id"] or f["rut"] for f in found) else ", or with more words of the name for one that has neither"), candidates=found)
    return found[0]


def _buyer(conn, text: str, prefix: str = "") -> tuple[str, list, str | None, list]:
    """The condition for a buyer, its parameters, the name it was read as, and the units of similar name left out of every figure. Raises when nobody has that name: no rows would say that it bought nothing."""
    if not norm(text) or len(norm(text).split()) > SQL_MAX_WORDS:
        raise ToolError("invalid_arguments", f"buyer must have from 1 to {SQL_MAX_WORDS} words")
    cond, params, read_as, apart = buyers.condition(conn, text, prefix)
    if not cond:
        names = buyers.near(conn, text)
        raise ToolError("not_found", f"no buyer matches {text!r}",
                        (f"did you mean one of these? {'; '.join(names)}. " if names else "no buyer has a similar name. ")
                        + "Use words of the agency or unit name, e.g. 'intendencia de montevideo', or a usual acronym (UTE, OSE, ASSE, IMM). To look among the names: "
                        "select distinct inciso_norm, unidad_norm from compras where inciso_norm like '%WORD%' or unidad_norm like '%WORD%'", buyer_suggestions=names)
    return cond, params, read_as, apart


def _scope(read_as: str | None, apart: list) -> dict:
    """Who the figures are of, in a sentence. A count with the Junta Departamental stood beside an amount of the Intendencia alone."""
    if not read_as:
        return {"buyer_scope": "Las cifras son de todas las unidades cuyo nombre tiene esas palabras, juntas. Para una sola, pedirla con su nombre completo"}
    if not apart:
        return {"buyer_read_as": read_as, "buyer_scope": f"Todas las cifras son de {read_as}, con todas las unidades que tenga"}
    names = "; ".join(dict.fromkeys(unit for _, unit in apart))
    return {"buyer_read_as": read_as, "buyer_scope": f"Todas las cifras son solo de {read_as}. No incluyen a {names}: aparte, en buyer_otras_unidades, con los mismos filtros ([]: no hay nada; null: no se pudo consultar)"}


def _other_units(conn, apart: list, rest: str = "es_venta = 0", params=()) -> list[dict] | None:
    """What those units bought with the same filters, by currency. Asked late: without time for it the rest of the answer stays."""
    try:
        return _rows(conn, f"select inciso, unidad_ejecutora, moneda, count(distinct publicacion_id) as publicaciones, {_TOTALS} from v_adjudicaciones where {buyers.in_pairs()} and {rest} "
                           "group by inciso_norm, unidad_norm, moneda order by publicaciones desc limit 20", [json.dumps(apart), *params])
    except (ToolError, sqlite3.Error):
        return None


_COVERAGE_NOTE = ("total_sin_impuestos is the sum of award lines without taxes, one per currency (never add currencies), without the state's own "
                  "sales. Use it to compare and rank: it exists for every line. total_con_impuestos is null when any line lacks it: "
                  "those of the yearly files, and the few without a quantity. Amounts are as published: when lineas_dudosas > 0 the total contains an implausible line, probably a "
                  "typing error in the source; say so and give, from the same row of totals, total_sin_impuestos_sin_dudosas with its own count publicaciones_sin_dudosas. lineas_dudosas and monto_lineas_dudosas are how many and how much; 0 means none. Mind coverage.aviso")
_DISTINCT_NOTE = "For how many purchases use publicaciones_distintas (implausible lines included): never add publicaciones of several currencies, a purchase in two currencies is in both. null: there was no time to count them, narrow the dates"
_ARTICLES = "case when objeto is null then substr(group_concat(distinct descripcion), 1, 300) end"
_TOTALS = ("round(sum(monto_sin_impuestos),2) total_sin_impuestos, "
           "case when count(*) = count(monto_con_impuestos) then round(sum(monto_con_impuestos),2) end total_con_impuestos, sum(monto_dudoso) lineas_dudosas")
# The same total and its own count without the implausible lines: a count over every line beside a total that leaves some out is wrong.
_SANE = ("count(distinct case when monto_dudoso = 0 then publicacion_id end) publicaciones_sin_dudosas, "
         "round(sum(case when monto_dudoso = 0 then monto_sin_impuestos end),2) total_sin_impuestos_sin_dudosas, "
         "round(sum(case when monto_dudoso = 1 then monto_sin_impuestos end),2) monto_lineas_dudosas")


def _every_year(rows: list[dict]) -> list[dict]:
    """The totals by year and currency added for each currency. A publication has one year, so its counts add up; those of suppliers do not and are left out."""
    out = []
    for currency in sorted({row["moneda"] for row in rows}, key=lambda m: m or ""):
        mine = [row for row in rows if row["moneda"] == currency]
        total = {"moneda": currency, "anios": f"{min(years)}-{max(years)}" if (years := [r["anio"] for r in mine if r["anio"]]) else None}
        for name in ("publicaciones", "total_sin_impuestos", "lineas_dudosas", "publicaciones_sin_dudosas", "total_sin_impuestos_sin_dudosas", "monto_lineas_dudosas"):
            known = [row[name] for row in mine if row[name] is not None]
            total[name] = round(sum(known), 2) if known else None
        out.append(total)
    return _only_when_dubious(out)


def _only_when_dubious(rows: list[dict]) -> list[dict]:
    """Drop the columns of _SANE from the rows where they say nothing new."""
    for row in rows:
        if not row["lineas_dudosas"]:
            del row["publicaciones_sin_dudosas"], row["total_sin_impuestos_sin_dudosas"], row["monto_lineas_dudosas"]
    return rows


_SHORT = ("puesto", "publicacion_id", "cita", "empate_con", "enlaces_empate", "empates_total", "fecha", "numero", "numero_nota", "inciso", "comprador_nota", "moneda", "total_sin_impuestos", "lineas_dudosas", "total_sin_impuestos_sin_dudosas", "monto_lineas_dudosas", "rubro_principal", "rubro_principal_pct", "aviso_lineas_repetidas", "source_url")


def _short(row: dict) -> dict:
    """A purchase in few characters: with many currencies `largest` has many rows, and a result over the cap of the server is not sent."""
    return {k: row[k] for k in _SHORT if k in row} | {"que": (row["objeto"] or row["articulos"] or "")[:120] or None}


def _purchases(conn, columns: str, cond: str, params, order: str, limit: int, ranked: bool = False, lines: tuple[str, list] | None = None) -> tuple[list[dict], list[dict], int]:
    """The first `limit` purchases in that order, the LARGEST of each currency whatever the limit, and how many there are. The lines of a big buyer are read once: it takes seconds.
    The largest go by the amount without implausible lines: a typing error is not the largest purchase. `puesto` is the place by that amount in its currency, and
    `empate_con` the purchases of exactly the same one, over all of them; in the first list only when it is `ranked` by amount. `lines`: the part of `cond` that is about lines and not about
    which purchases, when finding them again is slow."""
    places = _rows(conn, f"""
        with p as materialized (
          select publicacion_id, moneda, total_sin_impuestos_sin_dudosas as t, count(*) over () as de, row_number() over (order by {order}) as n,
                 row_number() over (partition by moneda order by total_sin_impuestos_sin_dudosas desc, fecha desc, publicacion_id) as puesto
          from (select publicacion_id, fecha, moneda, {_TOTALS}, {_SANE} from v_adjudicaciones where {cond} group by publicacion_id, moneda))
        select * from p where n <= ? or puesto <= ?
          or t <> 0 and (coalesce(moneda, ''), t) in (select coalesce(moneda, ''), t from p where puesto <= ? or n <= ?) order by n""", [*params, limit, LARGEST, LARGEST, limit if ranked else 0])
    cond, params = lines or (cond, params)
    equal: dict = {}
    for p in sorted(places, key=lambda p: p["puesto"]):
        equal.setdefault((p["moneda"], p["t"]), []).append(p["publicacion_id"])
    shown = [p for p in places if p["n"] <= limit or p["puesto"] <= LARGEST]
    ids = list(dict.fromkeys(p["publicacion_id"] for p in shown))      # the texts only of these: sorting them for every purchase takes as long again
    found = {}
    for start in range(0, len(ids), 50):
        part = ids[start:start + 50]
        main = _main_items(conn, part, cond, params)
        for row in _say_no_number(_only_when_dubious(_rows(conn, f"select publicacion_id, fecha, numero, {columns}, objeto, {_ARTICLES} articulos, moneda, {_TOTALS}, {_SANE}, original_id, source_url "
                                                                 f"from v_adjudicaciones where publicacion_id in ({_marks(part)}) and {cond} group by publicacion_id, moneda", [*part, *params]))):
            if item := main.get((row["publicacion_id"], row["moneda"])):
                row |= {k: item[k] for k in ("rubro_principal", "rubro_principal_pct")}
            found[row["publicacion_id"], row["moneda"]] = row
    _warn(_say_no_buyer(list(found.values())))
    links = _links(conn, [i for p in shown if (p["puesto"] <= LARGEST or ranked) and p["t"] and len(same := equal[p["moneda"], p["t"]]) > 1 for i in same[:TIES + 1]], most=SQL_LIMIT_PURCHASES)

    def placed(p):
        every = [i for i in equal[p["moneda"], p["t"]] if i != p["publicacion_id"]] if p["t"] else []
        ties = every[:TIES]
        return {"puesto": p["puesto"]} | _cite(found[p["publicacion_id"], p["moneda"]]) | ({"empate_con": ties, "enlaces_empate": {i: links[i] for i in ties if i in links}} if ties else {}) | ({"empates_total": len(every)} if len(every) > TIES else {})

    largest = sorted((p for p in places if p["puesto"] <= LARGEST), key=lambda p: (p["moneda"] or "", p["puesto"]))
    # ordered with the flagged lines in: a purchase with one has its place only in `largest`
    listed = [placed(p) if ranked and not found[p["publicacion_id"], p["moneda"]]["lineas_dudosas"] else _cite(found[p["publicacion_id"], p["moneda"]]) for p in places if p["n"] <= limit]
    return listed, [_short(placed(p)) for p in largest], places[0]["de"] if places else 0


def _pop_total(rows: list[dict]) -> int:
    """How many rows there are without the limit, which the query put in each one."""
    return [row.pop("filas_en_total") for row in rows][0] if rows else 0


def _cut(name: str, shown: int, total: int, what: str) -> str:
    return f"{name} is CUT: {shown} of {total}{what}. " if total > shown else ""


def _n(number: int) -> str:
    return f"{number:,}".replace(",", ".")


_CURRENCIES = {"UYU": "pesos (UYU)", "USD": "dólares (USD)", "EUR": "euros (EUR)", None: "moneda no indicada"}


def _in_currency(currency: str | None) -> str:
    return _CURRENCIES.get(currency, currency)


def _both_currencies(of: dict, total: int) -> str:
    """Say how many purchases sit in more than one currency, with the real number."""
    extra = sum(of.values()) - total
    if extra <= 0:
        return ""
    if len(of) == 2:
        return ("; 1 compra está en las dos monedas" if extra == 1
                else f"; {extra} compras están en las dos monedas")
    return "; algunas compras están en más de una moneda"


def _partial_list(total: int, what: str = "compras", of: str = "") -> str:
    """A sentence to be copied when a list is cut. It says nothing of how many rows were returned: a bot that showed 5 of the 10 wrote 'se muestran 10 de 686'."""
    return f"Esta lista no es completa: hay {_n(total)} {what}{of}."


def _partial_awards(lists: list[list[dict]], distinct: dict | None, every: list[dict]) -> dict:
    """The sentence on the purchases of every currency, the same for each one in its row of totals_all_years, and what awards_total counts."""
    shown = {(r["publicacion_id"], r["moneda"]) for rows in lists for r in rows}
    of = {row["moneda"]: row["publicaciones"] for row in every}
    for row in every:
        if of[row["moneda"]] > sum(m == row["moneda"] for _, m in shown):
            row["aviso_lista"] = _partial_list(of[row["moneda"]], "compras", f" en {_in_currency(row['moneda'])}")
    each = ", ".join(f"{_n(n)} en {_in_currency(m).split(' (')[0]}" for m, n in sorted(of.items(), key=lambda c: -c[1]))
    out = {"awards_total_por_moneda": {m or "sin moneda": n for m, n in of.items()}}
    if len(of) > 1:
        out["awards_total_nota"] = f"awards_total ({_n(sum(of.values()))}) suma las de todas las monedas ({each}), y repite las compras hechas en dos: no es la cantidad de ninguna moneda" + (f". Compras distintas: {_n(distinct['total'])}" if distinct else "")
    if sum(of.values()) > len(shown):
        out["aviso_lista"] = (_partial_list(distinct["total"], "compras distintas en total", f" ({each}{_both_currencies(of, distinct['total'])})" if len(of) > 1 else "")
                              if distinct else "Esta lista de compras no es completa.")          # None: no time to count them
    return out


def _by_kind(rows: list[dict], listed: dict, masked: bool = True) -> list[dict]:
    """Companies and natural persons of each currency apart, with a sentence: the total of both was given as that of the companies alone. `rows`: by currency and kind. `listed`: suppliers returned of each currency."""
    out = []
    for currency in dict.fromkeys(row["moneda"] for row in rows):
        flagged = any(row["lineas_dudosas"] for row in rows if row["moneda"] == currency)
        count, total = {}, {}
        for person in (0, 1):
            mine = [row for row in rows if row["moneda"] == currency and row["persona"] == person]
            count[person], total[person] = sum(row["proveedores_sin_dudosas"] for row in mine), round(sum(row["total_sin_impuestos_sin_dudosas"] or 0 for row in mine), 2)
        both = round(total[0] + total[1], 2)
        people = f" y {_n(count[1])} {'persona física' if count[1] == 1 else 'personas físicas'} por {_n(round(total[1]))}: {_n(round(both))} en total" if count[1] else ""
        said = (f"En {_in_currency(currency)}, {_n(count[0])} {'empresa u organismo' if count[0] == 1 else 'empresas y organismos'} por {_n(round(total[0]))}{people}, sin impuestos"
                + (" y sin las líneas dudosas" if flagged else ""))
        cut = sum(row["proveedores"] for row in rows if row["moneda"] == currency and not (masked and row["persona"])) > listed.get(currency, 0)
        out.append({"moneda": currency, "empresas": count[0], "total_empresas": total[0], "personas_fisicas": count[1], "total_personas_fisicas": total[1], "total_sin_impuestos": both,
                    "sin_lineas_dudosas": flagged, "lista_completa": not cut, "frase": said + ("; esta lista no es completa." if cut else ".")})
    return out


_LIST_NOTE = ("aviso_lista (first of all: the list is cut, and how many different purchases there are; in totals_all_years, of each currency) and aviso_proveedores: a list is not whole: copy the whole sentence, whatever part of the list you give. cita: id, date and link of a purchase, to be copied. puesto is the place in its currency: give the rows in that order and skip none; a purchase with empate_con is as large as those ids: "
              "cite them all. aviso_lineas_repetidas: say it beside that purchase. lineas_dudosas_por_anio: flagged lines of each year, all currencies")


def _distinct(conn, cond: str, params) -> dict | None:
    """Publications counted once, whatever their currencies: the counts by currency repeat those with several. Asked last: when the time of the call ends here the
    rest of the answer stays, and this is None."""
    try:
        years = _rows(conn, f"select anio, count(distinct publicacion_id) as publicaciones from v_adjudicaciones where {cond} group by anio order by anio desc", params)
    except ToolError:
        return None
    return {"total": sum(y["publicaciones"] for y in years), "por_anio": years}      # a publication has one year


_TAX_NOTE = f"{_NULL_AMOUNT}. monto_total = monto_total_con_impuestos, WITH taxes"


def _say_no_number(rows: list[dict]) -> list[dict]:
    """A purchase without a number says so: a null was filled in with the number of another purchase."""
    for row in rows:
        if row["numero"] is None:
            row["numero_nota"] = _NO_NUMBER
    return rows


_MESES = "enero febrero marzo abril mayo junio julio agosto setiembre octubre noviembre diciembre".split()


def gap_phrase(year: int, gaps: list) -> str:
    """'2023: sin resultados del 10 al 31 de octubre', to be copied as it is: retold, it became 'the last week of October'."""
    def one(first, last):
        (_, m1, d1), (_, m2, d2) = (map(int, day.split("-")) for day in (first, last))
        return f"del {d1}{'' if m1 == m2 else f' de {_MESES[m1 - 1]}'} al {d2} de {_MESES[m2 - 1]}"

    return f"{year}: sin resultados " + " y ".join(one(*gap) for gap in gaps)


def local_day(utc: str) -> str:
    """The day in Uruguay of a time of the collector: its last three hours are of the next one in UTC."""
    return (dt.datetime.strptime(utc, "%Y-%m-%dT%H:%M:%SZ") - dt.timedelta(hours=3)).date().isoformat()


# What the collector never brings: for the totals of a year without a yearly file, also when the rest of it is complete.
_NOT_COLLECTED = ["las ampliaciones y renovaciones de contratos", "las correcciones publicadas después de cargar una adjudicación", "las líneas después de la número 100 de una compra"]


def _runs_read(conn) -> dict[str, list]:
    """The runs of days that the collector read whole, of each list, with the time of the last reading. Empty when it never ran."""
    runs: dict[str, list] = {}
    for table in ("recoleccion_tramos", "recoleccion"):              # the second has only the last run: a copy made before the first existed
        try:
            for lista, *run in conn.execute(f"select lista, desde, hasta, actualizado from {table} order by lista, desde"):
                runs.setdefault(lista, []).append(run)
        except sqlite3.OperationalError:
            continue
        if runs:
            break
    return runs


def _partial_years(conn, present: list[int], files: dict) -> list[dict]:
    """Years without a yearly file, as far as the collector read them: a phrase for each, to be copied. Empty when it never ran.

    Complete until: the last day of the unbroken run of days, from 1 January, whose list was read after the day ended and whose pages were all fetched.
    Outcomes after that day are those of purchases with a call, or of a day read apart: some, and nobody can say how many are missing."""
    runs, out = _runs_read(conn), []
    if not runs:
        return []
    since, read = min(run[0] for mine in runs.values() for run in mine)[:4], local_day(max(run[2] for mine in runs.values() for run in mine))
    for year in [y for y in present if y not in files and str(y) >= since]:
        first, last = f"{year}-01-01", f"{year}-12-31"
        # the calls of before the first run come from an earlier collection
        calls = [run for run in runs.get("llamados", []) if run[0] <= last and run[1] >= first][-1:]
        with_call = min(calls[0][1], last) if calls else None
        every = next((min(run[1], last) for run in runs.get("resultados", []) if run[0] <= first <= run[1]), None)
        latest = conn.execute("select max(fecha) from (select fecha from compras where clase = 'resultado' and fecha between ? and ? order by fecha desc limit 1)", (first, last)).fetchone()[0]          # by its index
        said = f"llamados hasta el {_day(with_call)}" if with_call else "sin la lista de llamados"
        if every == last and with_call == last and calls[0][0] <= first:
            state, phrase = "completo", f"{year} completo según las listas del sitio, sin ampliaciones y con las primeras 100 líneas de cada compra"
        else:
            state = "en curso" if str(year) >= read[:4] else "en carga"
            if every == last:
                results = "resultados completos, sin ampliaciones"
            elif every:
                results = f"resultados completos (sin ampliaciones) hasta el {_day(every)}" + (f" y parciales después (hay algunos hasta el {_day(latest)})" if latest and latest > every else "")
            else:
                results = "resultados incompletos en todos los meses" + (f" (hay algunos hasta el {_day(latest)})" if latest else "")
            phrase = f"{year} es parcial, {state}: {said} y {results}"
        out.append({"anio": year, "estado": state, "llamados_hasta": with_call, "resultados_hasta": every, "ultimo_resultado": latest, "frase": phrase,
                    **({"llamados_listados_desde": calls[0][0]} if calls and calls[0][0] > first else {}), "no_incluye": _NOT_COLLECTED, **_months(conn, year)})
    return out


def _months(conn, year: int) -> dict:
    """How much of each month is loaded, as `rupe publish` counted it."""
    try:
        rows = conn.execute("select mes, completitud_estimada, anio_referencia, con_lineas_faltantes from cobertura_mensual where anio = ? order by mes", (year,)).fetchall()
    except sqlite3.OperationalError:
        return {}
    found = {_MESES[r[0] - 1]: r[1] for r in rows if r[1] is not None}
    return {"compras_con_lineas_faltantes": sum(r[3] for r in rows), **({"completitud_estimada": found, "completitud_estimada_nota": (
        f"% de los resultados de cada mes, sobre los que tuvo ese mes en {rows[0][2]}: cuánto está cargado, no cuánto se compró. No sirve para comparar años")} if found else {})} if rows else {}


def _day(iso: str) -> str:
    _, month, day = map(int, iso.split("-"))
    return f"{day} de {_MESES[month - 1]}"


def _coverage(conn, buyer: tuple[str, list] | None = None, dates: tuple = (None, None)) -> dict:
    """Dates covered, and which years are partial. `buyer`: a condition on compras, for the date of its own last outcome. `dates`: those asked for, for the sentence."""
    # the files bring a few calls of years before the first one, which cover nothing
    present, files = _years_of(conn)
    # the + keeps to the index of the date: by that of the year, and with min() and max() together, it reads the whole table
    low, high = (conn.execute(f"select min(fecha) from (select fecha from compras where fecha is not null and +anio >= ? order by fecha {order} limit 1)", (present[0] if present else None,)).fetchone()[0] for order in ("asc", "desc"))
    first, last = (int(iso[:4]) if (iso := _iso(day, "date")) else None for day in dates)
    asked = lambda y, first=first, last=last: (first is None or y >= first) and (last is None or y <= last)    # noqa: E731
    out = {"frase": coverage_phrase(conn, present, files, asked), "fecha_min": low, "fecha_max": high, "anios_completos": [y for y, gaps in files.items() if not gaps]}
    last = conn.execute("select max(fecha) from compras where clase = 'resultado'" + (f" and {buyer[0]}" if buyer else ""), buyer[1] if buyer else []).fetchone()[0]
    out["ultimo_resultado_del_comprador" if buyer else "ultimo_resultado"] = last
    partial = [y for y in present if y not in files]
    every = _partial_years(conn, partial, files)
    # until when nothing is missing: a later outcome is one of some
    until = max([f"{y}-12-31" for y, gaps in files.items() if not gaps] + [p["resultados_hasta"] for p in every if p["resultados_hasta"]], default=None)
    out["resultados_completos_hasta"] = until
    if last and until and last > until:
        out["ultimo_resultado_nota"] = (f"El último resultado cargado{' de este comprador' if buyer else ''} es del {_day(last)} de {last[:4]}, pero los resultados están completos solo hasta el {_day(until)} de {until[:4]}: "
                                        "después hay algunos, y puede haber otros sin cargar")
    notes = ["frase: the years in one sentence, gaps included: copy it as it is"] if out["frase"] else []
    if buyer and len(each := _rows(conn, f"select inciso, max(fecha) as ultimo_resultado from compras where clase = 'resultado' and {buyer[0]} group by inciso_norm order by count(*) desc limit 20", buyer[1])) > 1:
        out["ultimo_resultado_por_comprador"] = [row | {"en_periodo_completo": bool(until and row["ultimo_resultado"]) and row["ultimo_resultado"] <= until} for row in each]
        notes.append("the words of buyer are in the names of several agencies, all of them in this result: ultimo_resultado_del_comprador is the latest of all. For one agency take its date from "
                     "ultimo_resultado_por_comprador, and ask again with its whole name")
    if gaps := {y: g for y, g in files.items() if g}:
        out["anios_con_huecos"] = [{"anio": y, "sin_resultados": g, "frase": gap_phrase(y, g)} for y, g in gaps.items()]
        notes.append("; ".join(f'"{gap_phrase(y, g)}"' for y, g in gaps.items())
                     + " (ARCE's file lacks them): copy that phrase as it is, without other words for the dates. The totals of that year are a minimum: say so")
    if shown := [p for p in every if asked(p["anio"])]:          # a partial year outside the dates asked for says nothing of the answer
        out["anios_parciales"] = shown
        notes.append("; ".join(f'"{p["frase"]}"' for p in shown) + ": copy that phrase as it is")
        notes.append("resultados_hasta: until that day every outcome is here, extensions apart (null: of no month). Those after it are some, nearly all of purchases that had a published call: no total, count nor absence after that day is final. "
                     "no_incluye: what is never collected. llamados_listados_desde: the calls of before that day come from an earlier collection, not checked day by day. completitud_estimada: % of the outcomes of each month that is loaded, an estimate")
    done = [p["anio"] for p in every if p["estado"] == "completo"]
    if done:
        notes.append(f"{', '.join(map(str, done))}: read whole from the site's own lists, and ARCE's yearly file is not out yet. Extensions are missing (a tenth of the outcomes or less). Do not compare with other years")
    if partial := [y for y in partial if y not in done]:
        notes.append(f"{', '.join(map(str, partial))}: partial, no yearly file of ARCE yet. Extensions are missing, and, except where the phrase says that the outcomes are complete, most direct purchases without a call: "
                     "in the complete years those are three of every four outcomes and most of the money. "
                     + (f"ultimo_resultado{'_del_comprador' if buyer else ''} ({last}) is the latest outcome loaded, not the day until which they are complete" if last else "This buyer has no outcome here")
                     + ". Do not compare with other years, not even the same months, and say that they are partial")
    if notes:
        out["aviso"] = ". ".join(notes)
    return out


# ---------------------------------------------------------------- tools

_NOTES = [
    "RUT is 12-digit TEXT ('216605180015'); the same key as actores.rut in the resoluciones database. Compare as text. It is null for "
    "posible_persona_fisica = 1, in the register too: look for them by name.",
    "Use compras (one row per publication) and v_adjudicaciones (one row per award line) for every question. They put two sources together: the pages of "
    "the site ('pagina') and ARCE's yearly open-data files ('archivo'), each publication once. Never add the tables of one source (publicaciones, "
    "adjudicaciones) to those of the other (ocds_*): most publications of the pages are in both.",
    "Coverage: coverage.frase has every year in one sentence, to be copied. coverage.anios_completos are the years with a whole yearly file; those in coverage.anios_con_huecos have a file that lacks some days: copy their frase. coverage.anios_parciales has "
    "a frase for each year that the collector is reading, calls and outcomes apart: copy it too. The outcomes after its resultados_hasta are some, nearly all of purchases that had a published call; "
    "most direct purchases without one (three of every four outcomes) are missing there, and extensions everywhere, so its totals are "
    "partial. Table cobertura_mensual has each month of those years (completo, completitud_estimada in %). Years before the first file have a few old calls and no outcome. View v_cobertura_fuentes has the counts.",
    "Money: always group by moneda (UYU, USD, EUR, UR, UI ...). Use monto_sin_impuestos, which every line has. monto_con_impuestos is null for lines of the "
    "yearly files. Do not estimate taxes. In compras, monto_total and monto_total_con_impuestos are the same figure, WITH taxes; relaciones.monto too. Small exception: some lines of the pages have no quantity, and so no amount.",
    "moneda_inferida = 1: the file has no currency for the line and USD is inferred (on the pages, 99.9 % of those lines are USD). moneda = 'UYI': the file uses "
    "that one code for both UR and UI; do not convert it.",
    "clase = 'llamado' is a call for offers without a known outcome; clase = 'resultado' is an outcome. estado of an outcome: from the pages "
    "adjudicada_totalmente, adjudicada_parcialmente, desierta, sin_efecto, ofertas_rechazadas, lista_corta_seleccionada; from the files only adjudicada or sin_adjudicacion. For all "
    "awards use estado like 'adjudicada%'.",
    "When fuente = 'archivo' most outcomes have no objeto, tipo_procedimiento or numero (the file does not say them): show articulos, what was bought. To "
    "count by procedure say how many have none.",
    "anio and fecha are the publication date on the site, not the purchase date (fecha_compra) or the number's year (anio_compra).",
    "Buyers: inciso (agency) and unidad_ejecutora (unit). Filter with inciso_norm / unidad_norm: UPPERCASE without accents, e.g. "
    "inciso_norm = 'INTENDENCIA DE MONTEVIDEO'. In SQL that agency also holds the unit JUNTA DEPARTAMENTAL DE MONTEVIDEO (the legislature): for the "
    "Intendencia alone add unidad_norm = 'INTENDENCIA DE MONTEVIDEO'. The same with the other intendencias. The argument buyer of the tools ('IMM') is the Intendencia alone, and gives the Junta apart in buyer_otras_unidades.",
    "Before quoting a large total check outliers: the source has typing errors. In v_adjudicaciones monto_dudoso = 1 marks implausible "
    "lines: exclude them and say so. Two of 2023 may be real (UTE, gas oil, 'i409906' and 'i412640'): give their amount apart. It only catches the largest "
    "ones, so look at the biggest lines too: one sewerage contract of several years (OSE, 'i410825', UYU 30,266 million) is a third of 2024, and 14,407 million "
    "of it are lines that repeat another one, probably by mistake. Repeated lines are not marked: in other purchases they are separate lots, places or years. "
    "es_venta = 1 are sales, lettings and concessions by the state (negative amounts, income): exclude them from spending. cuadra = 0 marks pages whose lines do not add up to the page total; lineas_faltantes = 1 marks pages "
    "whose last lines are missing.",
    "Rankings: a supplier with posible_persona_fisica = 1 may be an individual trading under their own name; do not list them by name, "
    "report them as a group ('personas físicas').",
    "proveedores.nombre (and proveedor in the views) is the name in the RUPE register when en_rupe = 1, otherwise the spelling seen most; "
    "proveedor_nombres has every spelling. en_rupe = 0: the RUT won or took part but is not in the register loaded. rupe_estado: ACTIVO, EN "
    "INGRESO (registration not finished), BAJA DGI, BAJA VOLUNTARIA; it is the state on the register's month, not on the award's date.",
    "rupe_registro is the whole register, including firms that never won: search it with denominacion_norm like 'WORD%' or by rut. About one row in "
    "twelve is an individual identified by C.I. (tipo_doc = 'CI', number not available).",
    "Text search: compras_fts match '...' (columns objeto, items, comprador); compras_fts.rowid = compras.pid. For the award lines of what is found, " + _JOIN_HINT + ".",
    "Outcomes with a monto_total but no award lines (n_items = 0, almost all ANTEL) do not publish the supplier; it is only in the "
    "attached resolution. Their money is not in v_adjudicaciones: use compras.monto_total (with taxes).",
    "Extensions and renewals of a contract are publications of their own, in the yearly files only. original_id is the purchase they extend, "
    "known when that page was captured; otherwise nothing tells them from another purchase. Their lines are the extension alone, already in the totals: never "
    "add relaciones.monto.",
    "mayores_compras has the ten largest purchases of each year and currency of the whole State (puesto, total_sin_impuestos without flagged lines, buyer, que, empate_con, source_url): read it, do not rank every line.",
    "totales_anuales has what the whole State bought by year and currency, sales apart, already added up: publicaciones, total_sin_impuestos and lineas with the flagged lines in, the columns _sin_dudosas without them. Amounts are not rounded.",
    "participantes (offers that lost included) exists only for the pages: the files name the winners only.",
]


# The notes of a database where nothing is withheld, in the place of those that say otherwise.
_NOTES_UNMASKED = {
    0: "RUT is 12-digit TEXT ('216605180015'); the same key as actores.rut in the resoluciones database. Compare as text. Suppliers with posible_persona_fisica = 1 "
       "have it too; it is null only for those identified by another document: documento_tipo and documento_numero have it (C.I., passport, foreign number ...). It is not a RUT: never join on it.",
    10: "Rankings: a supplier with posible_persona_fisica = 1 may be an individual trading under their own name. The flag only says so: names and RUTs are given for them as for the others.",
    12: _NOTES[12].replace("number not available", "documento_numero only when proveedores has them too"),
}
assert _NOTES[0].startswith("RUT is") and _NOTES[10].startswith("Rankings:") and "number not available" in _NOTES[12]


def _notes(masked: bool) -> list[str]:
    return _NOTES if masked else [_NOTES_UNMASKED.get(i, note) for i, note in enumerate(_NOTES)]


def describe_schema(top_n: int = 20, *, db_path=None) -> dict:
    top_n = _limit(top_n)
    masked = masking(db_path)
    key = (str(_db_path(db_path)), masked)
    with _schema_lock:                 # one caller does the counting, the others wait for it
        cached = _schema_cache.get(key)
        if not cached or time.monotonic() - cached[0] >= SCHEMA_CACHE_SECONDS:
            cached = _schema_cache[key] = (time.monotonic(), _describe(db_path) | {"notes": _notes(masked)})
    full = cached[1]
    return full | {name: full[name][:top_n] for name in ("tipo_procedimiento", "buyers_top")}


def _describe(db_path) -> dict:
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        def columns(name):
            return ", ".join(r[1] for r in conn.execute(f'pragma table_info("{name}")'))

        def grouped(sql, params=()):
            return [{"value": r[0], "count": r[1]} for r in conn.execute(sql, params)]

        tables = {n: {"columns": columns(n), "rows": conn.execute(f'select count(*) from "{n}"').fetchone()[0]}
                  for n in sorted([*PUBLIC_TABLES, *PUBLIC_FTS])}
        return {
            "database": "Compras Estatales / RUPE (Uruguayan state procurement)", "coverage": _coverage(conn),
            "publications_by_year": _rows(conn, "select anio, clase, fuente, publicaciones from v_cobertura_fuentes order by 1, 2, 3"),
            "tables": tables,
            "views": {n: columns(n) for n in sorted(PUBLIC_VIEWS)},
            "estado": grouped("select estado, count(*) from compras group by 1 order by 2 desc"),
            "tipo_procedimiento": grouped("select tipo_procedimiento, count(*) from compras group by 1 order by 2 desc limit ?", (LIST_MAX,)),
            "moneda": grouped("select moneda, count(*) from v_lineas group by 1 order by 2 desc"),
            "buyers_top": grouped("select inciso_norm, count(*) from compras group by 1 order by 2 desc limit ?", (LIST_MAX,)),
            "rupe_register": next(iter(_rows(conn, "select archivo, mes, filas, source_url, descargado from rupe_archivos order by id desc limit 1")), None),
            "yearly_files": _rows(conn, "select archivo, anio, generado, source_url, descargado, huecos from ocds_archivos where tipo = 'zip' order by anio"),
            "notes": _NOTES,
        }
    except sqlite3.OperationalError as exc:
        raise _sql_error(exc, SQL_TIMEOUT_SECONDS, "", db_path) from None
    finally:
        conn.close()


_schema_cache: dict = {}
_schema_lock = threading.Lock()


def find_supplier(text: str, limit: int = 20, *, db_path=None) -> dict:
    if not text.strip():
        raise ToolError("invalid_arguments", "text must not be empty")
    masked = masking(db_path)
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        every = _find(conn, text, -1, masked)
        found = every[:_limit(limit)]
        for item in found:
            item["nombres"] = [r["nombre"] for r in _rows(
                conn, "select nombre from proveedor_nombres where proveedor_id = ? order by n desc limit 5", (item["proveedor_id"],))]
        out = {"count": len(found), "total": len(every), "suppliers": found}
        if len(every) > len(found):
            out["note"] = _cut("suppliers", len(found), len(every), ", those with most purchases first") + "Give more words of the name, or raise limit"
        if not found and _LIKE_A_RUT.fullmatch(text) and normalize_rut(text) and (known := [r for r in _registered(conn, text, None, masked) if not (masked and r["posible_persona_fisica"])]):
            out |= {"rut_en_registro": True, "registro": known[0], "hint": f"this RUT is in the register and {_FINAL}"}
        elif not found:
            out["hint"] = (f"no supplier that won or took part has this RUT, or it is hidden: {_HIDDEN_RUT}" if masked else f"this RUT is not here: {_UNKNOWN_RUT}") if normalize_rut(text) else (
                "no supplier that won or took part has these words in its name. Trade names are not here: try one word of the legal name, "
                "or look in the register: select rut, denominacion, estado from rupe_registro where denominacion_norm like '%WORD%'")
        return out
    finally:
        conn.close()


def supplier_awards(rut: str | None = None, name: str | None = None, proveedor_id: int | None = None, date_from: str | None = None,
                    date_to: str | None = None, buyer: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    masked = masking(db_path)
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        supplier = _one_supplier(conn, proveedor_id, rut, name, masked)
        where, params = _dates(date_from, date_to, "fecha")
        where, params = ["proveedor_id = ?", "es_venta = 0", *where], [supplier["proveedor_id"], *params]
        rest, rest_params = " and ".join(where), list(params)
        read_as, apart = None, []
        if buyer:
            sql, words, read_as, apart = _buyer(conn, buyer)
            where.append(sql)
            params += words
        cond = " and ".join(where)
        none = {} if supplier["n_adjudicaciones"] else {"sin_adjudicaciones": (
            ("It is in the RUPE register (estado: " + (supplier["rupe_estado"] or "not given") + ")" if supplier["en_rupe"] else "It took part in purchases")
            + f" and {_FINAL}")}
        hidden = f". {_HIDDEN_RUT[0].upper()}{_HIDDEN_RUT[1:]}" if masked and supplier["posible_persona_fisica"] else ""
        awards, largest, awards_total = _purchases(conn, "fuente, tipo_procedimiento, inciso, unidad_ejecutora, count(*) lineas", cond, params, "fecha desc, publicacion_id desc", _limit(limit))
        buyers_ = _rows(conn, f"select inciso, moneda, count(distinct publicacion_id) publicaciones, {_TOTALS}, count(*) over () as filas_en_total "
                              f"from v_adjudicaciones where {cond} group by inciso_norm, moneda order by 3 desc, 4 desc", params)
        buyers_total, others_ = _pop_total(_say_no_buyer(buyers_)), buyers_[SUPPLIER_BUYERS:]
        buyers_ = buyers_[:SUPPLIER_BUYERS]
        buyers_rest = [rest | {"moneda": m} for m in dict.fromkeys(row["moneda"] for row in others_)
                       for rest in _with_rest([row for row in others_ if row["moneda"] == m], 0, "inciso", "otro comprador", "otros {} compradores", "publicaciones", "total_sin_impuestos", "lineas_dudosas")]
        if not awards and not none:
            none = {"sin_adjudicaciones_con_estos_filtros": "This supplier is known and has awards, but none with this buyer and these dates (what it bought or rented from the state is not counted here). That is final: do not look for it by name"}
        cut = (_cut("awards", len(awards), awards_total, " purchases, newest first (one in two currencies counts twice): do not rank, count or describe everything from it; the largest of each currency are in largest")
               + _cut("buyers", len(buyers_), buyers_total, " rows, one for each buyer and currency; the others together by currency in the last ones (es_resto)"))
        years = _rows(conn, f"select anio, moneda, count(distinct publicacion_id) publicaciones, {_TOTALS}, {_SANE} from v_adjudicaciones where {cond} group by 1,2 order by 1 desc,2", params)
        flagged = _flagged_lines([{"monto_lineas_dudosas": None, **y} for y in years])
        coverage = _coverage(conn, (sql, words) if buyer else None, (date_from, date_to))
        distinct = _distinct(conn, cond, params)
        every = _every_year(years)
        others = {"buyer_otras_unidades": _other_units(conn, apart, rest, rest_params)} if apart else {}
        said = _partial_awards([awards, largest], distinct, every)
        return {
            **({"aviso_lista": said.pop("aviso_lista")} if "aviso_lista" in said else {}),
            "sentido": "El organismo (inciso) compró y adjudicó; este proveedor ganó y le vendió. Nunca escribir que el proveedor adjudicó",
            "supplier": supplier, "rut_en_registro": None if supplier["en_rupe"] is None else bool(supplier["en_rupe"]), **none, **(_scope(read_as, apart) if buyer else {}), **others,
            "totals_all_years": every, "totals": _only_when_dubious(years), "lineas_dudosas_por_anio": flagged,
            **said,
            "buyers": buyers_ + buyers_rest, "buyers_total": buyers_total,
            "awards": awards, "awards_returned": len(awards), "awards_total": awards_total, "largest": largest,
            "note": f"{cut}{_COVERAGE_NOTE}. {_DISTINCT_NOTE}. {_LIST_NOTE}. {_MAIN_NOTE}{hidden}", "coverage": coverage,
            "publicaciones_distintas": distinct,
        }
    finally:
        conn.close()


def buyer_awards(buyer: str, date_from: str | None = None, date_to: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    if not norm(buyer):
        raise ToolError("invalid_arguments", "buyer must not be empty")
    masked = masking(db_path)
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        cond, params, read_as, apart = _buyer(conn, buyer)
        matched = _rows(conn, f"select inciso, unidad_ejecutora, count(*) publicaciones, count(*) over () as filas_en_total from compras where {cond} "
                              "group by inciso_norm, unidad_norm order by 3 desc limit 30", params)
        dates, dparams = _dates(date_from, date_to, "fecha")
        full, params2 = " and ".join([cond, "es_venta = 0", *dates]), [*params, *dparams]
        # every supplier in one read of the lines, which is slow for the largest buyers: the ranking of each currency, and companies and individuals apart
        everyone = _rows(conn, f"select proveedor_id, proveedor, rut{_document_columns(masked)}, moneda, count(distinct publicacion_id) publicaciones, {_TOTALS}, posible_persona_fisica as persona, sum(monto_dudoso = 0) as sanas, "
                               f"sum(case when monto_dudoso = 0 then monto_sin_impuestos end) as sin_dudosas from v_adjudicaciones where {full} and proveedor_id is not null group by proveedor_id, moneda", params2)
        kinds, ranked = {}, {}
        for row in everyone:
            persona, sanas, sin_dudosas = row.pop("persona"), row.pop("sanas"), row.pop("sin_dudosas")
            kind = kinds.setdefault((row["moneda"], persona), {"moneda": row["moneda"], "persona": persona, "proveedores": 0, "proveedores_sin_dudosas": 0, "total_sin_impuestos_sin_dudosas": 0, "lineas_dudosas": 0})
            kind["proveedores"] += 1
            kind["proveedores_sin_dudosas"] += sanas > 0
            kind["total_sin_impuestos_sin_dudosas"] += sin_dudosas or 0
            kind["lineas_dudosas"] += row["lineas_dudosas"]
            if not masked:
                ranked.setdefault(row["moneda"], []).append(row | {"posible_persona_fisica": persona})
            elif not persona:          # individuals are one line, apart
                ranked.setdefault(row["moneda"], []).append(row)
        top = [{"puesto": n} | row for currency in sorted(ranked, key=lambda m: m or "")
               for n, row in enumerate(sorted(ranked[currency], key=lambda x: (x["total_sin_impuestos"] is None, -(x["total_sin_impuestos"] or 0)))[:_limit(limit)], 1)]
        top_rest = [rest | {"moneda": currency} for currency in sorted(ranked, key=lambda m: m or "")
                    for rest in _with_rest(sorted(ranked[currency], key=lambda x: (x["total_sin_impuestos"] is None, -(x["total_sin_impuestos"] or 0)))[_limit(limit):], 0,
                                           "proveedor", "otro proveedor", "otros {} proveedores", "total_sin_impuestos", "lineas_dudosas")]
        suppliers_total = {currency or "sin moneda": len(rows) for currency, rows in sorted(ranked.items(), key=lambda c: c[0] or "")}
        first, largest, largest_total = _purchases(conn, "fuente, tipo_procedimiento, inciso, unidad_ejecutora, cuadra", full, params2, "total_sin_impuestos desc", 10, ranked=True)
        matched_total = _pop_total(matched)
        cut = (_cut("buyer_matches", len(matched), matched_total, " units")
               + "".join(_cut(f"top_suppliers_by_currency in {m}", sum((r["moneda"] or "sin moneda") == m for r in top), n, f" suppliers, the largest first, {'natural persons apart' if masked else 'natural persons among them'}, the others together in top_suppliers_resto") for m, n in suppliers_total.items())
               + _cut("largest_awards", len(first), largest_total, " purchases (one in two currencies counts twice), ordered by the bare number whatever the currency: those of each currency are in largest"))
        added = "" if masked else ". natural_persons: what the suppliers with posible_persona_fisica = 1 add up to. They are in top_suppliers_by_currency too, each in its place: do not add it again"
        people = _rows(conn, f"select '(personas físicas)' proveedor, moneda, count(distinct proveedor_id) proveedores, count(distinct publicacion_id) "
                             f"publicaciones, {_TOTALS} from v_adjudicaciones where {full} and posible_persona_fisica = 1 group by moneda", params2)
        years = _rows(conn, f"select anio, moneda, count(distinct publicacion_id) publicaciones, count(distinct proveedor_id) proveedores, {_TOTALS}, {_SANE} "
                            f"from v_adjudicaciones where {full} group by 1,2 order by 1 desc,2", params2)
        flagged = _flagged_lines([{"monto_lineas_dudosas": None, **y} for y in years])
        listed: dict = {}
        for row in top:
            listed[row["moneda"]] = listed.get(row["moneda"], 0) + 1
        by_kind = _by_kind(list(kinds.values()), listed, masked)
        few = [k["frase"] for k in sorted(by_kind, key=lambda k: -k["empresas"]) if not k["lista_completa"]]
        coverage = _coverage(conn, (cond, params), (date_from, date_to))
        distinct = _distinct(conn, full, params2)
        every = _every_year(years)
        others = {"buyer_otras_unidades": _other_units(conn, apart, " and ".join(["es_venta = 0", *dates]), dparams)} if apart else {}
        said = _partial_awards([first, largest], distinct, every)
        return {
            **({"aviso_lista": said.pop("aviso_lista")} if "aviso_lista" in said else {}),
            "buyer_matches": matched, "buyer_matches_total": matched_total, **_scope(read_as, apart), **others,
            "totals_all_years": every, "totals": _only_when_dubious(years), "lineas_dudosas_por_anio": flagged,
            **({"aviso_proveedores": " ".join(few)} if few else {}), "proveedores_por_moneda": by_kind,
            "top_suppliers_by_currency": top, **({"top_suppliers_resto": top_rest} if top_rest else {}), "suppliers_total_by_currency": suppliers_total, "natural_persons": people,
            **said,
            "largest_awards": first, "largest_awards_total": largest_total, "awards_returned": len(first), "awards_total": largest_total, "largest": largest,
            "note": f"{cut}{_COVERAGE_NOTE}. {_DISTINCT_NOTE}. {_LIST_NOTE}. {_MAIN_NOTE}{added}", "coverage": coverage,
            "publicaciones_distintas": distinct,
        }
    finally:
        conn.close()


def _with_rest(rows: list[dict], most: int, name: str, one: str, many: str, *adds: str) -> list[dict]:
    """The first `most` rows, and one more with what the others add up to: a list cut without it was added up, and came out short."""
    rest = rows[most:]
    if not rest:
        return rows
    return rows[:most] + [{name: one if len(rest) == 1 else many.format(_n(len(rest))), "es_resto": True, "cantidad": len(rest), **{k: round(sum(row[k] or 0 for row in rest), 2) for k in adds}}]


def _by_buyer_sentence(rows: list[dict], total: int) -> str:
    """The agencies of a search in a sentence whose parts add up to the total."""
    parts = [f"{row['inciso'] or _NO_BUYER}: {_n(row['n'])}" for row in _with_rest(rows, SEARCH_NAMED, "inciso", "otro comprador", "otros {} compradores", "n")]
    return f"Por comprador: {'; '.join(parts)} (en total, {_n(total)} publicaciones)." if rows else ""


def _parts_of_a_search(groups: list[dict]) -> tuple[list[dict], list[dict]]:
    """Its total by status and by agency with its units, over every match: one agency's were counted on a list of 30 of 38."""
    states, agencies = {}, {}
    for g in groups:
        states[g["clase"], g["estado"]] = states.get((g["clase"], g["estado"]), 0) + g["n"]
        # the Junta Departamental, which the source files under its Intendencia, is a buyer of its own here as in the other tools
        apart = norm(g["inciso"] or "").startswith("INTENDENCIA DE ") and norm(g["unidad_ejecutora"] or "").startswith("JUNTA DEPARTAMENTAL")
        name = g["unidad_ejecutora"] if apart else g["inciso"]
        units = agencies.setdefault(norm(name or ""), (name, {}))[1]
        unit = units.setdefault(norm(g["unidad_ejecutora"] or ""), {"unidad_ejecutora": g["unidad_ejecutora"], "n": 0})
        unit["n"] += g["n"]
    by_state = [{"clase": clase, "estado": estado, "n": n} for (clase, estado), n in sorted(states.items(), key=lambda s: (-s[1], s[0][0] or "", s[0][1] or ""))]
    by_buyer = [{"inciso": name, "n": sum(u["n"] for u in units.values()), "unidades": _with_rest(sorted(units.values(), key=lambda u: (-u["n"], u["unidad_ejecutora"] or "")), SEARCH_UNITS, "unidad_ejecutora", "otra unidad", "otras {} unidades", "n"),
                 "unidades_total": len(units)} for name, units in agencies.values()]
    return by_state, _say_no_buyer(sorted(by_buyer, key=lambda b: (-b["n"], b["inciso"] or "")))


_FOUND = ("puesto", "publicacion_id", "cita", "empate_con", "enlaces_empate", "empates_total", "inciso", "comprador_nota", "moneda", "total_sin_impuestos", "lineas_dudosas", "total_sin_impuestos_sin_dudosas", "rubro_principal", "aviso_lineas_repetidas", "que")


def _largest_found(conn, source: str, cond: str, params, awarded: int) -> tuple[list[dict], str]:
    """The largest purchases of a search over every match, and the sentence on them: 'the largest' were taken from a list by relevance. Asked last: it may use up the time."""
    if not awarded:
        return [], ""
    if awarded <= SEARCH_LARGEST:
        try:
            found = _purchases(conn, "inciso", f"publicacion_id in (select p.id from {source} where {cond} and p.estado like 'adjudicada%') and es_venta = 0", params, "publicacion_id", 0, lines=("es_venta = 0", []))[1]
            return [{k: row[k] for k in _FOUND if row.get(k) is not None} for row in found], (
                f"largest: the {LARGEST} largest awards of each currency over every match, without taxes and without the state's sales: 'las mayores' are these, in the order of puesto, skipping none, and never the first of publications, which goes by relevance or date. "
                "empate_con: purchases of the same amount, to be cited too. ")
        except (ToolError, sqlite3.Error):        # no time or no temporary space left
            pass
    return [], ("largest is empty because these matches are too many to rank in time, not because there is none: do not say which are the largest from publications. Narrow the search (dates, subject), take largest of rupe_buyer_awards for one buyer, or for the whole State read the table mayores_compras. ")


def search_publications(query: str = "", buyer: str | None = None, clase: str | None = None, estado: str | None = None,
                        date_from: str | None = None, date_to: str | None = None, limit: int = 20, *, db_path=None) -> dict:
    where, params = _dates(date_from, date_to, "p.fecha")
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    read_as, apart = None, []
    try:
        for column, value in (("p.clase", clase), ("p.estado", estado)):
            if value:
                where.append(f"{column} = ?")
                params.append(value)
        source, order, snippet = "compras p", "p.fecha desc, p.pid desc", "null"
        if query.strip():
            # plain words are quoted, so punctuation cannot break the query; operators are passed through
            if not re.search(r'["*()]|\b(?:AND|OR|NOT|NEAR)\b', query):
                query = " ".join(f'"{w}"' for w in query.split())
            source += " join compras_fts on compras_fts.rowid = p.pid"
            where.append("compras_fts match ?")
            params.append(query)
            order, snippet = "bm25(compras_fts, 4.0, 1.0, 1.0), p.fecha desc", "snippet(compras_fts, -1, '[', ']', ' … ', 14)"
        rest, rest_params = " and ".join(where) or "1=1", list(params)
        if buyer:
            sql, words, read_as, apart = _buyer(conn, buyer, "p.")
            where.append(sql)
            params += words
        cond = " and ".join(where) or "1=1"
        try:
            groups = _rows(conn, f"select p.clase, p.estado, max(p.inciso) as inciso, max(p.unidad_ejecutora) as unidad_ejecutora, count(*) as n from {source} where {cond} group by p.clase, p.estado, p.inciso_norm, p.unidad_norm", params)
            by_state, by_buyer = _parts_of_a_search(groups)
            total = sum(row["n"] for row in by_state)
            found = _rows(conn, f"select p.id as publicacion_id, p.fecha, p.fuente, p.clase, p.estado, p.tipo_procedimiento, p.numero, "
                                f"p.inciso, p.unidad_ejecutora, substr(p.objeto, 1, 400) as objeto, p.articulos, p.recepcion_ofertas, p.monto_total, p.moneda, p.monto_total_con_impuestos, "
                                f"{snippet} as donde, p.source_url from {source} where {cond} order by {order} limit ?", [*params, _limit(limit)])
        except sqlite3.OperationalError as exc:
            raise _sql_error(exc, SQL_TIMEOUT_SECONDS, "", db_path) from None
        _warn(_say_no_buyer(_say_no_number(found)))
        coverage = _coverage(conn, (sql.replace("p.", ""), words) if buyer else None, (date_from, date_to))         # before what may use up the time
        outcomes = [row["publicacion_id"] for row in found if row["clase"] == "resultado"]
        main = _main_items(conn, outcomes)
        amounts: dict = {}
        try:
            for a in _rows(conn, f"select publicacion_id, moneda, {_AMOUNTS} from v_adjudicaciones where publicacion_id in ({_marks(outcomes)}) group by publicacion_id, moneda", outcomes) if outcomes else []:
                amounts.setdefault(a["publicacion_id"], []).append(a)
        except ToolError:            # no time left: the list is worth more than its amounts
            pass
        for row in found:
            if each := amounts.get(row["publicacion_id"]):
                row["total_sin_impuestos_por_moneda"] = {a["moneda"] or "sin moneda": a["total_sin_impuestos"] for a in each}
                if flagged := sum(a["lineas_dudosas"] for a in each):
                    row["lineas_dudosas"] = flagged
            # an outcome without a printed total has no currency: then that of most of its items
            mine = {currency: item for (pid, currency), item in main.items() if pid == row["publicacion_id"]}
            if mine:
                currency = row["moneda"] if row["moneda"] in mine else max(mine, key=lambda m: mine[m]["rubros"])
                row |= {k: mine[currency][k] for k in ("rubro_principal", "rubro_principal_pct")} | ({"rubro_principal_moneda": currency} if len(mine) > 1 else {})
        awarded = sum(row["n"] for row in by_state if (row["estado"] or "").startswith("adjudicada"))
        others = {}
        if apart:
            try:
                others["buyer_otras_unidades"] = _rows(conn, f"select p.inciso, p.unidad_ejecutora, count(*) as publicaciones from {source} where {rest} and {buyers.in_pairs('p.')} group by p.inciso_norm, p.unidad_norm order by 3 desc",
                                                       [*rest_params, json.dumps(apart)])
            except (ToolError, sqlite3.Error):
                others["buyer_otras_unidades"] = None
        largest, said = _largest_found(conn, source, cond, params, awarded)
        return {**({"aviso_lista": _partial_list(total, "publicaciones en total")} if total > len(found) else {}), "total": total, "total_adjudicadas": awarded, "total_por_estado": by_state, "total_por_comprador_frase": _by_buyer_sentence(by_buyer, total), "total_por_comprador": _with_rest(by_buyer, SEARCH_BUYERS, "inciso", "otro comprador", "otros {} compradores", "n"), "compradores_total": len(by_buyer), "returned": len(found), **(_scope(read_as, apart) if buyer else {}), **others, "largest": largest, "publications": [_cite(row) for row in found],
                "note": f"{said}{_TAX_NOTE}. total_sin_impuestos_por_moneda: the same purchase WITHOUT taxes, from its lines. Each row is one purchase: its date, subject, buyer, amounts and cita (id, date and link, to be copied) go together, never with those of another row. {_cut('publications', len(found), total, ', by relevance or date, not by amount: count with total, total_por_estado or total_por_comprador, not with the list')}{_cut('total_por_comprador', min(len(by_buyer), SEARCH_BUYERS), len(by_buyer), ' agencies, those with most publications first, the others together in the last row (es_resto)')}total_por_comprador_frase: the count by agency, whose parts add up to total: copy it whole. {_MAIN_NOTE}".rstrip(". "), "coverage": coverage}
    finally:
        conn.close()


_LINE_DOCUMENT = "".join(f", (select v.{c} from proveedores v where v.id = proveedor_id) as {c}" for c in ("documento_tipo", "documento_numero"))
_BIDDERS_UNKNOWN = ("oferentes desconocidos: para esta publicación la fuente da solo, o casi solo, a los ganadores. No decir que hubo un solo oferente "
                    "ni cuántos se presentaron")


def get_publication(publicacion_id: str, max_items: int = 50, *, db_path=None) -> dict:
    masked = masking(db_path)
    conn = _guarded(db_path, SQL_TIMEOUT_SECONDS)
    try:
        found = _rows(conn, "select c.id as publicacion_id, c.clase, c.estado, c.fuente, c.fuente_lineas, c.tipo_procedimiento, c.numero, c.inciso, "
                            "c.unidad_ejecutora, c.objeto, c.articulos, c.fecha as fecha_publicacion, c.recepcion_ofertas, p.numero_resolucion, "
                            "p.fecha_resolucion, c.fecha_compra, c.monto_total, c.moneda, c.n_items, c.lineas_faltantes, case when c.fuente_lineas = 'pagina' then p.suma_items end as suma_items, c.cuadra, p.capturado, "
                            "c.original_id, (select o.source_url from compras o where o.id = c.original_id) as original_source_url, c.source_url, c.monto_total_con_impuestos from compras c left join publicaciones p on p.id = c.id where c.id = ?", (publicacion_id.strip(),))
        if not found:
            raise ToolError("not_found", f"no publication {publicacion_id!r}", "ids look like '1331596' or 'i416897'; use rupe_search_publications")
        [pub], n = _warn(_say_no_buyer(_say_no_number(found))), _limit(max_items, 500)
        pub = _cite(pub)
        pid = pub["publicacion_id"]
        if pub["clase"] == "resultado":
            pub["awards"] = _rows(conn, "select item_nro, descripcion, caracteristicas, proveedor_nombre as proveedor, "
                                        f"{_rut_column(masked, 'proveedor_rut', flag='(select posible_persona_fisica from proveedores v where v.id = proveedor_id)')}{'' if masked else _LINE_DOCUMENT}, cantidad, unidad, "
                                        "precio_unitario, monto_sin_impuestos, monto_con_impuestos, moneda, moneda_inferida from v_lineas "
                                        "where publicacion_id = ? order by orden limit ?", (pid, n))
            pub["totals"] = _rows(conn, "select moneda, count(*) as lineas, round(sum(monto_sin_impuestos), 2) as total_sin_impuestos, "
                                        "case when count(*) = count(monto_con_impuestos) then round(sum(monto_con_impuestos), 2) end as total_con_impuestos from v_lineas "
                                        "where publicacion_id = ? group by moneda order by moneda", (pid,))
            dubious = {row["moneda"]: row for row in _rows(conn, f"select moneda, sum(monto_dudoso) lineas_dudosas, {_SANE} from v_adjudicaciones where publicacion_id = ? group by moneda", (pid,))}
            main = _main_items(conn, [pid])
            for row in pub["totals"]:
                row |= {k: v for k, v in main.get((pid, row["moneda"]), {}).items() if k != "rubros"}
                flagged = dubious.get(row["moneda"]) or {"lineas_dudosas": 0}
                row["lineas_dudosas"] = flagged["lineas_dudosas"]
                if flagged["lineas_dudosas"]:
                    row |= {k: flagged[k] for k in ("total_sin_impuestos_sin_dudosas", "monto_lineas_dudosas")}
            if conn.execute("select 1 from v_adjudicaciones where publicacion_id = ? and es_venta = 1", (pid,)).fetchone():
                pub["es_venta"] = True
                pub["es_venta_nota"] = "venta, arrendamiento o concesión: los montos negativos son ingresos del Estado, no compras"
            suppliers = _rows(conn, f"select proveedor_id, proveedor, {_rut_column(masked)}{_document_columns(masked)}, posible_persona_fisica, moneda, count(*) as lineas, {_TOTALS}, {_SANE}, "
                                    "count(*) over () as filas_en_total from v_adjudicaciones where publicacion_id = ? group by proveedor_id, moneda "
                                    "order by moneda, abs(sum(monto_sin_impuestos)) desc limit ?", (pid, SUBLIST_MAX))
            pub["suppliers_total"] = _pop_total(suppliers)
            pub["suppliers"] = _only_when_dubious(suppliers)
            pub["participants"] = _rows(conn, f"select v.nombre, {_rut_column(masked, 'v.rut', flag='v.posible_persona_fisica')}{_document_columns(masked, 'v.')}, v.tipo_doc from participantes t join proveedores v on v.id = t.proveedor_id "
                                              "where t.publicacion_id = ? order by v.nombre limit 100", (pid,))
            pub["participants_total"] = conn.execute("select count(*) from participantes where publicacion_id = ?", (pid,)).fetchone()[0]
            if pid.startswith("i") or pub["fuente_lineas"] == "archivo":
                pub["oferentes_conocidos"] = False
                pub["oferentes_nota"] = _BIDDERS_UNKNOWN
            pub["extensions"] = _rows(conn, "select id as publicacion_id, fecha, n_items, source_url from compras where original_id = ? order by fecha limit ?", (pid, SUBLIST_MAX))
        else:
            table, columns = ("items_llamado", "item_nro, descripcion, caracteristicas, cantidad, unidad") if pub["fuente"] == "pagina" else (
                "ocds_items_llamado", "item_nro, descripcion, cantidad, unidad")
            pub["items"] = _rows(conn, f"select {columns} from {table} where publicacion_id = ? order by orden limit ?", (pid, n))
        pub["items_truncated"] = pub["n_items"] > n or bool(pub["lineas_faltantes"])
        pub["related"] = _rows(conn, "select tipo, etiqueta, relacionada_id, (select source_url from compras where id = relacionada_id) as source_url, fecha, monto, moneda, monto as monto_con_impuestos from relaciones where publicacion_id = ? limit ?", (pid, SUBLIST_MAX))
        complete = "case when count(*) = count(monto) then round(sum(monto), 2) end"
        pub["related_totals"] = _rows(conn, f"select tipo, moneda, count(*) as cantidad, {complete} as total_con_impuestos from relaciones "
                                            "where publicacion_id = ? group by tipo, moneda order by tipo, moneda", (pid,))
        if pub["clase"] == "resultado":
            pub["extensions_totals"] = _rows(conn, f"select moneda, count(distinct publicacion_id) as publicaciones, {_TOTALS} from v_adjudicaciones "
                                                   "where publicacion_id in (select id from compras where original_id = ?) group by moneda order by moneda", (pid,))
        pub["attachments"] = _rows(conn, "select tipo, nombre, tamano, 'https://www.comprasestatales.gub.uy' || url as url from adjuntos "
                                         "where publicacion_id = ? limit ?", (pid, SUBLIST_MAX))
        if not pub["attachments"] or pub["fuente_lineas"] == "archivo":
            known = {a["url"] for a in pub["attachments"]}
            pub["attachments"] += [a for a in _rows(conn, "select 'resolucion' as tipo, documento_url as url from ocds_resultados "
                                             "where publicacion_id = ? and documento_url is not null", (pid,)) if a["url"] not in known]
        pub["note"] = ("cita: the id, the date and the link of this publication, to be copied. With taxes: monto_total = monto_total_con_impuestos, suma_items, monto_con_impuestos, and related[].monto = related[].monto_con_impuestos. Without taxes: "
                       "precio_unitario, monto_sin_impuestos, and total_sin_impuestos in suppliers and totals, which adds every line stored, also those not listed when items_truncated. Say which one you give")
        if pub["numero_resolucion"]:
            pub["note"] += ". numero_resolucion is the buyer's own number: it is not one of the resoluciones database, do not look for it there"
        if pub.get("suppliers"):
            pub["note"] += f". In totals, {_MAIN_NOTE}"
            pub["note"] += (". suppliers has what each supplier was awarded, over every line, one row for each currency, and whether it may be a natural person: name a supplier only with the amount of its own row, "
                            "and do not add them yourself")
            pub["note"] += f". {_cut('suppliers', len(pub['suppliers']), pub['suppliers_total'], ' rows')}".rstrip(". ")
        if pub.get("participants_total", 0) > len(pub.get("participants", [])):
            pub["note"] += f". {_cut('participants', len(pub['participants']), pub['participants_total'], '')}".rstrip(". ")
        if pub["related_totals"] or pub.get("extensions_totals"):
            pub["note"] += (". related_totals counts and adds related by kind and currency, WITH taxes; extensions_totals adds the lines of the publications in extensions, WITHOUT taxes: "
                            "the same extensions seen twice. Both are final, over every row of this publication: copy one, never add the two nor the rows yourself, and do not query again to check")
        if any(row["rut"] is None for row in [*pub.get("awards", []), *pub.get("participants", [])]):
            pub["note"] += ". rut null: a supplier without a RUT, " + ("or a possible natural person, whose number is not given" if masked else "identified by another document: documento_tipo and documento_numero")
        if pub["lineas_faltantes"]:
            pub["note"] += ". The last lines of this purchase are missing: totals is a minimum"
        if pub["clase"] == "resultado" and not (pub["estado"] or "").startswith("adjudicada"):
            pub["note"] += ". This outcome is not an award: its lines and totals were not awarded"
        if conn.execute("select 1 from v_adjudicaciones where publicacion_id = ? and monto_dudoso = 1", (pid,)).fetchone():
            pub["note"] += ". It has an implausible amount (monto_dudoso), probably a typing error of the source: check it in the resolution"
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
_BUYER = {"type": "string", "description": "Words of the buying agency or unit, case and accents ignored (e.g. 'intendencia de montevideo', 'hospital maciel'), or a usual acronym: UTE, OSE, ANCAP, ASSE, IMM, MTOP, 'IM Canelones'."}
_LIMIT_P = {"type": "integer", "description": "How many rows to list (default 20, max 100).", "minimum": 1, "maximum": LIST_MAX}

TOOLS: list[Tool] = [
    Tool("rupe_describe_schema",
         "Call this first for questions about state purchases. Describes the local database of Uruguayan state procurement (Compras "
         "Estatales): tables and views with columns, dates covered, statuses, currencies, largest buyers, and notes for correct SQL.",
         _obj({"top_n": {"type": "integer", "description": "How many buyers / procedure types to list (default 20).", "minimum": 1, "maximum": LIST_MAX}}),
         describe_schema),
    Tool("rupe_sql_query",
         "Run ONE read-only SQLite statement on the state procurement database (NOT the resoluciones database) and get columns + rows. For exact "
         "counts, sums and rankings over compras, v_adjudicaciones, proveedores and the other v_* views; full text with `compras_fts match ?`. "
         "Limits: about 10 seconds, max_rows rows (truncated=true when more exist), cells cut at 2000 characters. Errors come back as "
         "{error: {type, message, hint}}: fix the query and retry.",
         _obj({"sql": {"type": "string", "description": "A single SQL statement; use ? or :name placeholders with params."},
               "params": {"type": ["array", "object"], "description": "A list for ?, an object for :name."},
               "max_rows": {"type": "integer", "description": "Row cap (default 200, max 2000).", "minimum": 1, "maximum": SQL_MAX_ROWS_HARD}}, ["sql"]),
         sql_query),
    Tool("rupe_find_supplier",
         f"Find state suppliers by RUT (12 digits, any punctuation){'' if settings.MASK else ', by the number of another document (C.I., passport)'} or by words of the name. Returns proveedor_id, RUT{'' if settings.MASK else ' (or documento_tipo and documento_numero)'}, the canonical name (the RUPE "
         "register's when the RUT is in it), the spellings seen, how many publications they won or took part in, first / last date and register status.",
         _obj({"text": {"type": "string", "description": "A RUT, or words that must all be in the name."}, "limit": _LIMIT_P}, ["text"]),
         find_supplier),
    Tool("rupe_supplier_awards",
         "What a company sold to the state, for \"how much did X sell / get\": totals_all_years and totals per year, by currency, its buyers, its latest awards (awards_returned of awards_total) and the largest ones, with source_url. Identify it by rut "
         "(best), proveedor_id or name.",
         _obj({"rut": {"type": "string", "description": "RUT, 12 digits."}, "name": {"type": "string", "description": "Supplier name; candidates are returned when ambiguous."},
               "proveedor_id": {"type": "integer", "description": "Id from rupe_find_supplier."}, "date_from": _FROM, "date_to": _TO, "buyer": _BUYER, "limit": _LIMIT_P}),
         supplier_awards),
    Tool("rupe_buyer_awards",
         "What a state agency bought: totals_all_years and totals per year, by currency, top suppliers by amount in each currency "
         f"({'individuals are grouped' if settings.MASK else 'posible_persona_fisica = 1 marks an individual'}), and the "
         "largest awards. `limit` is suppliers per currency.",
         _obj({"buyer": _BUYER, "date_from": _FROM, "date_to": _TO, "limit": _LIMIT_P}, ["buyer"]), buyer_awards),
    Tool("rupe_search_publications",
         "Full-text search over the object and items of calls and awards, with filters. Returns the exact total, its parts by status (total_por_estado) and by buyer (total_por_comprador), the largest awards of each currency over every match (largest), and a list by relevance with source_url. Many "
         "purchases have no objeto, only articulos (what was bought). For \"the largest\" use largest, not the list. "
         "Without query it lists the latest publications that pass the filters.",
         _obj({"query": {"type": "string", "description": "Words (all must appear), or an FTS5 expression with OR, NOT, prefix* or \"a phrase\"."},
               "buyer": _BUYER, "clase": {"type": "string", "enum": ["llamado", "resultado"], "description": "Call for offers, or outcome."},
               "estado": {"type": "string", "enum": ["llamado", "adjudicada_totalmente", "adjudicada_parcialmente", "sin_efecto", "desierta", "ofertas_rechazadas", "lista_corta_seleccionada",
                                                      "adjudicada", "sin_adjudicacion", "llamado_cancelado"],
                          "description": "Publications that come from the yearly files only have llamado and the last three; use clase to get every outcome."},
               "date_from": _FROM, "date_to": _TO, "limit": _LIMIT_P}),
         search_publications),
    Tool("rupe_get_publication",
         "One publication in full by its id: status, dates, amounts, award lines with supplier and price (or the items asked for), the amount of each supplier (suppliers), participants, "
         "extensions with their count and sum (related_totals with taxes, extensions_totals without: final, no need to check them), attachments and source_url.",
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
        elif kinds == ["integer"] and isinstance(value, str) and re.fullmatch(r"\s*-?[0-9]{1,18}\s*", value):
            value = int(value)
        if isinstance(value, bool) or not isinstance(value, tuple(_JSON_TYPES[k] for k in kinds)):
            raise ToolError("invalid_arguments", f"{name} must be of type {' or '.join(kinds)}")
        most = SQL_MAX_LENGTH if name == "sql" else TEXT_MAX_CHARS
        if isinstance(value, str) and len(value) > most:
            raise ToolError("invalid_arguments", f"{name} is longer than {most} characters")
        if isinstance(value, (list, dict)) and (len(value) > PARAMS_MAX or len(json.dumps(value, default=str)) > SQL_MAX_LENGTH):
            raise ToolError("invalid_arguments", f"{name} is too large: at most {PARAMS_MAX} values and {SQL_MAX_LENGTH} characters")
        if isinstance(value, int) and abs(value) >= 2**63:
            raise ToolError("invalid_arguments", f"{name} is out of range")
        if "enum" in spec and value not in spec["enum"]:
            raise ToolError("invalid_arguments", f"{name} must be one of {spec['enum']}")
        clean[name] = value
    return clean


_UYI = "UYI: unidad indexada, y la fuente no dice cuál (un mismo código para UR y UI). Escribir 'UYI', nunca 'UI' ni 'UR'"


def _label_uyi(value) -> bool:
    """Put `moneda_etiqueta` in every row in UYI, which a bot wrote as 'UI'. Is there any, also as the name of a field or in a cell?"""
    if isinstance(value, dict):
        found = any([_label_uyi(v) for v in value.values()]) or "UYI" in value
        if value.get("moneda") == "UYI":
            value["moneda_etiqueta"] = "UYI (unidad indexada; la fuente no dice si es UR o UI)"
        return found
    if isinstance(value, (list, tuple)):
        return any([_label_uyi(v) for v in value])
    return value == "UYI"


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
        if tool.fn is not describe_schema and _label_uyi(result):          # that one is shared between calls, and its notes say it
            result["moneda_uyi_nota"] = _UYI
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
