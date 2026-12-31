import pytest
from conftest import award_page, write

from rupe import cli, db, settings
from rupe.jobs import files, replay, suppliers


def one(conn, sql, *params):
    return tuple(conn.execute(sql, params).fetchone())


def test_latest_capture_wins_and_is_recorded(database):
    assert one(database, "select clase, n_capturas, raw_path from publicaciones where id='900001'") == (
        "resultado", 2, "detail/2026/04/01/900001-bbbb.html")
    assert one(database, "select count(*) from publicaciones") == (3,)
    assert one(database, "select publicacion_id, error from raw_files where error is not null") == ("900004", "no publication heading")


def test_balance(database):
    assert one(database, "select suma_items, cuadra from publicaciones where id='900001'") == (1830.0, 1)


def test_personal_document_is_kept_apart(database):
    assert one(database, "select doc, rut, posible_persona_fisica from proveedores where tipo_doc='CI'") == ("P-1", None, 1)
    assert one(database, "select numero from documentos_personales") == ("99999999",)
    assert one(database, "select count(*) from adjudicaciones where proveedor_rut like '%99999999%' and proveedor_rut not like '21%'") == (0,)


def test_idempotent_and_resumable(database, raw):
    before = list(map(tuple, database.execute("select id, pid, suma_items from publicaciones order by id")))
    assert replay.scan(database, raw, 1)["files_new"] == 0
    assert replay.parse(database, raw, 1)["pages"] == 0
    assert replay.parse(database, raw, 1, force=True)["pages"] == 4
    suppliers.build(database)
    assert before == list(map(tuple, database.execute("select id, pid, suma_items from publicaciones order by id")))
    assert one(database, "select count(*) from publicaciones_fts") == (3,)
    assert one(database, "select count(*) from adjudicaciones") == (4,)


def test_new_capture_replaces_the_old_one(database, raw):
    write(raw, "900002-ffff.html", award_page(estado="Declarada desierta", items="", total="0,00"), 5000)
    assert replay.scan(database, raw, 1)["files_new"] == 1
    assert replay.parse(database, raw, 1)["pages"] == 1
    assert one(database, "select estado, n_capturas, n_items, cuadra from publicaciones where id='900002'") == ("desierta", 2, 0, None)
    assert one(database, "select count(*) from items_llamado") == (0,)


def test_year_filter(tmp_path, raw):
    conn = db.connect(tmp_path / "y.db")
    replay.scan(conn, raw, 1)
    assert replay.parse(conn, raw, 1, year=2026)["pages"] == 2
    assert one(conn, "select min(anio), max(anio) from publicaciones") == (2026, 2026)


def test_register_csv(database, tmp_path):
    path = tmp_path / "rupe.csv"
    path.write_text("pais_prov;identificacion_prov;denominacion_social_prov;domicilio_fiscal;localidad_prov;departamento_prov;estado_prov\n"
                    "UY;219999990016;FERRETERIA INVENTADA S.A.;RUTA 0 KM 1; LOCAL 3;PUEBLO;NINGUNO;ACTIVO\nXX;ABC 1;FAKE INC;;;;ACTIVO\n")
    assert suppliers.load_register(database, path) == {"file": "rupe.csv", "rows": 2, "rows_rejected": 0}
    suppliers.build(database)
    assert one(database, "select rupe_estado, n_adjudicaciones, n_participaciones from proveedores where rut='219999990016'") == ("ACTIVO", 2, 2)
    assert one(database, "select localidad, departamento from rupe_registro where rut is not null") == ("PUEBLO", "NINGUNO")
    bad = tmp_path / "bad.csv"
    bad.write_text("pais;rut\nUY;1\n")
    with pytest.raises(SystemExit, match="unexpected columns"):
        suppliers.load_register(database, bad)


def test_files_index(database, raw):
    (raw / "attachments/2026").mkdir(parents=True)
    (raw / "attachments/2026/900001-ab.pdf").write_bytes(b"123")
    assert files.index(database, raw) == {"original": 1, "texto": 0}


def test_runs_are_logged_and_raw_is_untouched(tmp_path, raw, monkeypatch, capsys):
    monkeypatch.setattr(settings, "DB_PATH", tmp_path / "cli.db")
    listing = sorted((p, p.stat().st_mtime) for p in raw.rglob("*"))
    assert cli.main(["replay", "--raw", str(raw), "--workers", "1"]) == 0
    assert cli.main(["stats"]) == 0
    assert "Awarded by year" in capsys.readouterr().out
    conn = db.connect()
    assert [tuple(r) for r in conn.execute("select job_name, status from pipeline_runs")] == [("scan", "ok"), ("parse", "ok"), ("suppliers", "ok")]
    assert listing == sorted((p, p.stat().st_mtime) for p in raw.rglob("*"))


def test_new_path_does_not_import_the_legacy_one():
    import subprocess
    import sys
    code = ("import sys, importlib; from rupe import cli; [importlib.import_module(m) for m in cli.JOB_MODULES]; import rupe.tools.mcp_server; "
            "sys.exit(any(m.split('.')[0] in ('pipeline', 'psycopg') for m in sys.modules))")
    assert subprocess.run([sys.executable, "-c", code]).returncode == 0
