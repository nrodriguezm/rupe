"""SQLite access: one local file, WAL, FTS5."""
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from rupe import settings
from rupe.transforms.normalize import norm

SCHEMA = Path(__file__).parent / "sql" / "schema.sql"


def connect(db_path=None) -> sqlite3.Connection:
    """Open the database for writing and make sure the schema exists."""
    path = Path(db_path) if db_path else settings.DB_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout = 60000")
    conn.execute("pragma journal_mode = wal")
    conn.execute("pragma synchronous = normal")
    conn.execute("pragma foreign_keys = on")
    conn.create_function("rupe_norm", 1, norm, deterministic=True)
    _migrate(conn)
    conn.executescript("begin;\n" + SCHEMA.read_text() + "\ncommit;")
    return conn


def _migrate(conn: sqlite3.Connection) -> None:
    """Bring a file made by an earlier version up to the schema. Additive, except for a register in the old
    layout, which is loaded again from its CSV."""
    def columns(table):
        return {r[1] for r in conn.execute(f"pragma table_info({table})")}

    if (cols := columns("rupe_registro")) and "tipo_doc" not in cols:
        conn.execute("drop table rupe_registro")
    for table, column, kind in (("proveedores", "en_rupe", "integer"), ("proveedores", "documento_tipo", "text"), ("proveedores", "documento_numero", "text"),
                                ("rupe_registro", "documento_tipo", "text"), ("rupe_registro", "documento_numero", "text"), ("publicaciones", "paginas_capturadas", "integer not null default 1"),
                                ("ocds_archivos", "huecos", "text"), ("compras", "monto_total_con_impuestos", "real"), ("compras", "publicacion_id", "text")):
        if (cols := columns(table)) and column not in cols:
            conn.execute(f"alter table {table} add column {column} {kind}")
            if column == "monto_total_con_impuestos":
                conn.execute("update compras set monto_total_con_impuestos = monto_total where monto_total is not null")
            if (table, column) == ("compras", "publicacion_id"):
                conn.execute("update compras set publicacion_id = id")
    conn.commit()


@contextmanager
def pipeline_run(conn: sqlite3.Connection, job_name: str):
    """Record a job run. Yields a dict; whatever the job puts in it is stored as metrics."""
    run_id = conn.execute("insert into pipeline_runs (job_name) values (?)", (job_name,)).lastrowid
    conn.commit()
    metrics: dict = {}
    status = "ok"
    try:
        yield metrics
    except BaseException as exc:
        conn.rollback()
        status, metrics["error"] = "error", repr(exc)
        raise
    finally:
        conn.execute("update pipeline_runs set finished_at = datetime('now'), status = ?, metrics = ? where id = ?",
                     (status, json.dumps(metrics, ensure_ascii=False), run_id))
        conn.commit()
