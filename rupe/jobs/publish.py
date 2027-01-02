"""`rupe publish`: the copy of the database that the HTTP server serves.

It is made from a snapshot, without the internal tables (documentos_personales, raw_files, raw_items, pipeline_runs),
with every C.I. number removed from the free text, without the RUT of any possible natural person, and packed again, so that no deleted page is left in the file. A query
cannot get out of it what it does not hold. With RUPE_MASK=0 the numbers and texts stay as in the full database, only the internal tables are left out,
and the suppliers without a RUT get the number of their document (`_give_documents`). Run it after each load; the file is replaced in one step.
"""
from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import time
from pathlib import Path
from urllib.parse import unquote

from rupe import db, settings
from rupe.jobs import anuales, cobertura, mayores
from rupe.tools import core, privacy
from rupe.transforms.documentos import PERSONALES
from rupe.transforms.normalize import norm

# Ids, dates, addresses of files and RUTs: a masked digit would break them, and they are not free text.
_KEPT = frozenset("""id publicacion_id relacionada_id original_id release_id rut proveedor_rut identificacion source_url doc
    sha256 capturado descargado cargado_en generado fecha hora fecha_publicacion hora_publicacion fecha_resolucion fecha_compra recepcion_ofertas
    primera_fecha ultima_fecha desde hasta actualizado cod_articulo comprador_cod codigo parser_version paquete archivo mes huecos""".split())


# Addresses of documents: a number is masked when it is a known one, also if that breaks the address.
_ADDRESSES = frozenset({"url", "documento_url"})
# Names of suppliers: no publication ids there, so a bare number of 6 or 7 digits that is a known C.I. is one. `adjuntos.nombre` is the end of an address.
_NAMES = frozenset({"nombre", "nombre_norm", "proveedor_nombre", "denominacion", "denominacion_norm"})
_FILE_NAMES = frozenset({("adjuntos", "nombre")})


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


_RUT_IN_TEXT = re.compile(r"(?<!\d)\d(?:[ ./_-]?\d){10,11}(?!\d)")           # 11 digits: one that lost its leading zero
_PIECES = re.compile(r"[^\W_]+")
_FIVE_DIGITS = re.compile(r"(?:\d\D*){5}")


def _plain(number: str) -> str:
    return re.sub(r"[\W_]", "", number).upper()


def _mask_documents(text: str, others: frozenset) -> str:
    """Mask the numbers of `others`, whole or in up to four pieces with one sign or some spaces between them: 'AB123456', 'AB 123456', 'pasaporte_AB_123456.pdf'."""
    if not others or not _FIVE_DIGITS.search(text):
        return text
    pieces, out, end, i = [m.span() for m in _PIECES.finditer(text)], [], 0, 0
    while i < len(pieces):
        joined, last = "", None
        for j in range(i, min(i + 4, len(pieces))):
            gap = text[pieces[j - 1][1]:pieces[j][0]] if j > i else " "
            if len(gap) != 1 and not (gap.isspace() and len(gap) < 4):
                break
            joined += text[slice(*pieces[j])].upper()
            if joined in others:
                last = j
        if last is None:
            i += 1
        else:
            out += [text[end:pieces[i][0]], privacy.MASK]
            end, i = pieces[last][1], last + 1
    return "".join(out) + text[end:]


def _other_documents(conn) -> frozenset:
    """Passports, foreign identity cards and the like, which `known_ci_digits` leaves out: with letters, or of more than 8 digits. Shorter than 6 characters, or
    with fewer than 5 digits, they cannot be told from any other word. A number that is also the RUT of an organisation stays."""
    found = {_plain(n) for (n,) in conn.execute("select numero from documentos_personales union select doc from proveedores "
                                                "where tipo_doc = 'RUT' and rut is null and posible_persona_fisica = 1")}
    ruts = {r for (r,) in conn.execute("select rut from proveedores where posible_persona_fisica = 0 and rut is not null "
                                       "union select rut from rupe_registro where posible_persona_fisica = 0 and rut is not null")}
    return frozenset(n for n in found if len(n) >= 6 and sum(c.isdigit() for c in n) >= 5 and (not n.isdigit() or len(n) > 8)) - ruts


def _hide_ruts(conn) -> tuple[frozenset, dict]:
    """Take the RUT of every possible natural person out of the columns that hold one, and the locality of their row of the register. Returns those RUTs,
    for the texts, and how many rows changed."""
    hidden = frozenset(r for (r,) in conn.execute("select rut from proveedores where posible_persona_fisica = 1 and rut is not null "
                                                  "union select rut from rupe_registro where posible_persona_fisica = 1 and rut is not null"))
    conn.create_function("rupe_is_hidden", 1, lambda v: v in hidden, deterministic=True)
    conn.create_function("rupe_random_id", 0, lambda: f"oculto-{secrets.token_hex(8)}")       # not in the order of the RUTs
    rows = {
        # also one that the source calls a RUT and has another length: `rut` is null and `doc` has it
        "proveedores": "update proveedores set rut = null, doc = 'oculto-' || id where rupe_is_hidden(rut) or posible_persona_fisica = 1 and tipo_doc = 'RUT'",
        "rupe_registro": "update rupe_registro set rut = null, identificacion = rupe_random_id() where rupe_is_hidden(rut)",
        **{t: f"update {t} set proveedor_rut = null where rupe_is_hidden(proveedor_rut)" for t in ("adjudicaciones", "ocds_adjudicaciones")}}
    changed = {table: conn.execute(statement).rowcount for table, statement in rows.items()}
    conn.execute("update rupe_registro set localidad = null where posible_persona_fisica = 1")
    for table in ("proveedores", "rupe_registro"):           # never filled in the full database: whatever it holds does not leave
        conn.execute(f"update {table} set documento_tipo = null, documento_numero = null where documento_tipo is not null or documento_numero is not null")
    return hidden, changed


def _give_documents(conn) -> int:
    """Only with RUPE_MASK=0, and before the internal tables go: the document of each supplier without a RUT, never in `rut`, which other databases join on.
    In the register, only for who is a supplier too: the other individuals in it keep their opaque reference. Returns how many suppliers got one."""
    kinds = ", ".join(f"'{k}'" for k in sorted(PERSONALES))
    conn.execute(f"""update proveedores set documento_tipo = tipo_doc, documento_numero = case when tipo_doc in ({kinds}) then
        (select d.numero from documentos_personales d where d.id = cast(substr(doc, 3) as integer) and d.tipo_doc = proveedores.tipo_doc and doc = 'P-' || d.id) else doc end where rut is null""")
    conn.execute("update proveedores set documento_tipo = null where documento_numero is null")
    conn.execute("""update rupe_registro set (documento_tipo, documento_numero) =
        (select p.documento_tipo, p.documento_numero from proveedores p where p.tipo_doc = rupe_registro.tipo_doc and p.doc = identificacion) where rut is null""")
    return conn.execute("select count(documento_numero) from proveedores").fetchone()[0]


def _redact(conn, known: frozenset, hidden: frozenset = frozenset(), others: frozenset = frozenset()) -> int:
    """Mask the C.I. numbers, the hidden RUTs and the other personal documents of every text column. Returns how many values changed."""
    def rut(m):
        digits = re.sub(r"\D", "", m[0])
        return privacy.MASK if digits in hidden or len(digits) == 11 and "0" + digits in hidden else m[0]

    def ruts(text):
        return _mask_documents(_RUT_IN_TEXT.sub(rut, text), others)

    def address(text, known):
        plain = unquote(text)
        return privacy.mask_address(text if ruts(plain) == plain else ruts(plain), known)

    for name, mask in (("rupe_mask", privacy.mask_text), ("rupe_mask_name", privacy.mask_name), ("rupe_mask_address", address)):
        conn.create_function(name, 1, lambda v, mask=mask: mask(ruts(v), known) if isinstance(v, str) else v, deterministic=True)
    def of_a_person(doc):
        """The number, or one inside it: the Argentine CUIT of a person (20, 23, 24 or 27) is the identity number between two others."""
        digits = re.sub(r"\D", "", doc := doc or "")
        return (digits in known or any(digits[i:i + 8] in known for i in range(len(digits) - 7)) or bool(re.fullmatch(r"2[0347]\d{9}", digits))
                or _plain(doc) in others or privacy.mask_address(ruts(doc), known) != doc)

    conn.create_function("rupe_is_known", 1, of_a_person, deterministic=True)
    # An id of a supplier that is also the number of a person: hidden, and the row stays (the ids must remain different)
    changed = conn.execute("update proveedores set doc = 'oculto-' || id where (tipo_doc <> 'RUT' or rut is null) and doc not like 'oculto-%' and rupe_is_known(doc)").rowcount
    for table in sorted(core.PUBLIC_TABLES):
        for _, column, kind, *_ in conn.execute(f"pragma table_info({_quoted(table)})").fetchall():
            if column in _KEPT or kind.lower() != "text":
                continue
            c = _quoted(column)
            mask = "rupe_mask_address" if column in _ADDRESSES or (table, column) in _FILE_NAMES else "rupe_mask_name" if column in _NAMES else "rupe_mask"
            verb = "update or replace" if table == "proveedor_nombres" else "update"          # two spellings of a name may become one
            changed += conn.execute(f"{verb} {_quoted(table)} set {c} = {mask}({c}) where {c} glob '*[0-9]*' and {mask}({c}) <> {c}").rowcount
    return changed


def _rebuild_index(conn, table: str) -> None:
    """A new full-text index from the masked text: an updated one keeps the old words."""
    ddl = conn.execute("select sql from sqlite_master where name = ?", (table,)).fetchone()[0]
    columns = [r[1] for r in conn.execute(f"pragma table_info({table})")]
    conn.execute(f"create temp table textos_publicos as select rowid as n, {', '.join(f'rupe_mask({c}) as {c}' for c in columns)} from {table}")
    conn.execute(f"drop table {table}")
    conn.execute(ddl)
    conn.execute(f"insert into {table} (rowid, {', '.join(columns)}) select n, {', '.join(columns)} from temp.textos_publicos")
    conn.execute("drop table temp.textos_publicos")


def publish(source: Path, target: Path) -> dict:
    if source.resolve() == target.resolve():
        raise SystemExit("rupe publish: the copy cannot replace the database it is made from")
    masked = settings.MASK
    known = privacy.known_ci_digits(source) if masked else frozenset()          # raises when it cannot be read: no copy is better than an unmasked one
    target.parent.mkdir(parents=True, exist_ok=True)
    # Made next to the source, never in the directory that the server sees: until the end it holds everything.
    staging = source.resolve().parent / ".publish"
    staging.mkdir(mode=0o700, exist_ok=True)
    partial = staging / target.name
    for leftover in staging.iterdir():
        leftover.unlink()
    try:
        origin = sqlite3.connect(f"file:{source.resolve()}?mode=ro", uri=True, timeout=60)
        origin.execute("vacuum into ?", (str(partial),))
        origin.close()
        conn = sqlite3.connect(partial, isolation_level=None)
        conn.create_function("rupe_norm", 1, norm, deterministic=True)
        conn.execute("pragma journal_mode = off")
        conn.execute("pragma foreign_keys = off")
        conn.execute("pragma temp_store = file")
        others = _other_documents(conn) if masked else frozenset()
        documents = 0 if masked else _give_documents(conn)
        for table in core.INTERNAL_TABLES:
            conn.execute(f"drop table if exists {table}")
        hidden, hidden_rows = _hide_ruts(conn) if masked else (frozenset(), {})
        changed = _redact(conn, known, hidden, others) if masked else 0
        conn.execute("update publicaciones set raw_path = ''")        # a path of this machine
        for table in core.PUBLIC_FTS if masked else ():
            _rebuild_index(conn, table)
        conn.row_factory = sqlite3.Row
        largest = mayores.build(conn)        # from the masked texts, and also when the database was loaded by an earlier version
        conn.row_factory = None
        months = cobertura.build(conn)
        totals = anuales.build(conn)
        unknown = [n for (n,) in conn.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'")
                   if n not in core.PUBLIC_TABLES and not core.is_index_table(n)]
        if unknown:
            raise SystemExit(f"rupe publish: tables that are neither public nor internal in rupe/tools/core.py: {', '.join(unknown)}")
        conn.execute(f"create table {core.PUBLIC_MARK} (creada text not null default (datetime('now')), enmascarada integer not null)")
        conn.execute(f"insert into {core.PUBLIC_MARK} (enmascarada) values (?)", (int(masked),))
        conn.execute("vacuum")
        conn.execute("pragma journal_mode = delete")
        if (check := conn.execute("pragma quick_check").fetchone()[0]) != "ok":
            raise SystemExit(f"rupe publish: the copy is damaged: {check}")
        conn.close()
        os.chmod(partial, 0o644)
        os.replace(partial, target)
    finally:
        for leftover in staging.iterdir():
            leftover.unlink()
        staging.rmdir()
    return {"file": str(target), "bytes": target.stat().st_size, "masking": masked, "masked_values": changed, "hidden_ruts": len(hidden), "hidden_rut_rows": hidden_rows, "documents_given": documents, "mayores_compras": largest, "cobertura_mensual": months, "totales_anuales": totals}


def _cmd(args) -> int:
    conn, started = db.connect(), time.monotonic()
    with db.pipeline_run(conn, "publish") as metrics:
        metrics.update(publish(Path(settings.DB_PATH), Path(args.to) if args.to else settings.PUBLIC_DB_PATH))
        metrics["seconds"] = round(time.monotonic() - started, 1)
    print(json.dumps(metrics, ensure_ascii=False))
    return 0


def register(subparsers) -> None:
    p = subparsers.add_parser("publish", help="make the copy that the HTTP server serves, without personal documents")
    p.add_argument("--to", metavar="FILE", help="default $RUPE_PUBLIC_DB_PATH or $RUPE_DATA_DIR/public/rupe.db")
    p.set_defaults(func=_cmd)
