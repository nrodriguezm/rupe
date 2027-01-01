import csv

import pytest
from conftest import award_page, write

from rupe import cli, db, settings
from rupe.jobs import files, replay, suppliers
from rupe.transforms.documentos import es_organizacion
from rupe.transforms.normalize import nombre_clave


HEADER = "pais_prov;identificacion_prov;denominacion_social_prov;domicilio_fiscal;localidad_prov;departamento_prov;estado_prov\n"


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
    assert one(database, "select en_rupe, rupe_estado from proveedores where rut is not null") == (None, None)      # no register yet
    path = tmp_path / "rupe-noviembre-2026.csv"
    path.write_text(HEADER + "URUGUAY;219999990016;Ferretería Inventada Sociedad Anónima;\"RUTA 0; KM 1\nLOCAL \"\"3\"\"\";PUEBLO;NINGUNO;ACTIVO\n"
                    "URUGUAY;019999990013;OTRA INVENTADA SRL;;;;ACTIVO\nURUGUAY;19999990013;OTRA INVENTADA SRL;;;;BAJA DGI\nURUGUAY;99999999;PEREZ INEXISTENTE JUANA;CALLE 1;VILLA;NINGUNO;EN INGRESO\n"
                    "URUGUAY;999999999;ALGUIEN RARO;;;;ACTIVO\nCHILE;AB 1;FAKE INC;;;;ACTIVO\nURUGUAY;corta\n\n", encoding="utf-8")
    result = suppliers.load_register(database, path, "https://example.org/r.csv", "2027-01-01")
    assert result == {"file": path.name, "month": "2026-11", "rows": 5, "rows_rejected": 1, "rows_merged": 1, "by_type": {"RUT": 2, "CI": 1, "OTRO": 1, "EXTRANJERO": 1}}
    suppliers.build(database)
    row = one(database, "select nombre, en_rupe, rupe_estado, n_adjudicaciones, n_participaciones, posible_persona_fisica from proveedores where rut='219999990016'")
    assert row == ("Ferretería Inventada Sociedad Anónima", 1, "ACTIVO", 2, 2, 0)
    assert one(database, "select n.nombre from proveedor_nombres n join proveedores p on p.id = n.proveedor_id where rut is not null") == ("FERRETERIA INVENTADA S A",)
    assert one(database, "select localidad, departamento from rupe_registro where rut='219999990016'") == ("PUEBLO", "NINGUNO")
    assert one(database, "select count(*), estado from rupe_registro where rut='019999990013'") == (1, "ACTIVO")
    assert one(database, "select mes, source_url, descargado, filas, length(sha256) from rupe_archivos") == ("2026-11", "https://example.org/r.csv", "2027-01-01", 5, 64)
    assert one(database, "select ruts, ruts_en_rupe, total_con_rut = total_en_rupe from v_cobertura_rupe where anio=2026") == (1, 1, 1)
    assert suppliers.load_register(database, path)["rows"] == 5      # loading again replaces
    bad = tmp_path / "bad.csv"
    bad.write_text("pais;rut\nUY;1\n")
    with pytest.raises(SystemExit, match="unexpected columns"):
        suppliers.load_register(database, bad)


def test_register_individuals_are_kept_apart(database, tmp_path):
    path = tmp_path / "r.csv"
    path.write_text(HEADER + "URUGUAY;99999999;PEREZ INEXISTENTE JUANA;CALLE 1;VILLA;NINGUNO;ACTIVO\nCHILE;12.345.678-9;ROJAS FICTICIO ANA;;;;ACTIVO\n")
    suppliers.load_register(database, path)
    suppliers.build(database)
    rows = [tuple(r) for r in database.execute("select tipo_doc, rut, localidad, posible_persona_fisica from rupe_registro order by tipo_doc")]
    assert rows == [("CI", None, None, 1), ("EXTRANJERO", None, "", 1)]
    dump = "".join(str(tuple(r)) for r in database.execute("select * from rupe_registro"))
    assert "99999999" not in dump and "12.345.678-9" not in dump
    assert one(database, "select count(*) from documentos_personales where numero in ('99999999', '12.345.678-9')") == (2,)
    assert one(database, "select en_rupe from proveedores where rut='219999990016'") == (0,)     # an award RUT absent from the register


def test_old_database_is_migrated(tmp_path):
    import sqlite3
    old = sqlite3.connect(tmp_path / "old.db")
    old.executescript("create table rupe_registro (pais text, identificacion text not null, rut text, primary key (pais, identificacion)) without rowid;"
                      "create table proveedores (id integer primary key, tipo_doc text, doc text, rut text, nombre_norm text);")
    old.close()
    conn = db.connect(tmp_path / "old.db")
    assert one(conn, "select count(*) from pragma_table_info('rupe_registro') where name = 'tipo_doc'") == (1,)
    assert one(conn, "select count(*) from pragma_table_info('proveedores') where name = 'en_rupe'") == (1,)


def test_the_new_columns_are_filled_when_an_old_database_is_opened(database):
    path = database.execute("pragma database_list").fetchone()[2]
    for view in [r[0] for r in database.execute("select name from sqlite_master where type = 'view'")]:
        database.execute(f"drop view {view}")
    database.execute("alter table compras drop column monto_total_con_impuestos")
    database.execute("drop index compras_publicacion")
    database.execute("alter table compras drop column publicacion_id")
    database.execute("alter table ocds_archivos drop column huecos")
    database.commit()
    conn = db.connect(path)
    assert one(conn, "select count(*) > 0, sum(monto_total is not monto_total_con_impuestos) from compras where monto_total is not null") == (1, 0)
    assert one(conn, "select count(*) from pragma_table_info('ocds_archivos') where name = 'huecos'") == (1,)
    assert one(conn, "select count(*) > 0, sum(publicacion_id is not id) from compras") == (1, 0)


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


@pytest.mark.parametrize("names, key", [
    (("Pérez & Cía. S.A.", "PEREZ Y CIA SOCIEDAD ANONIMA", "perez y cia  s a", "PÉREZ Y CÍA, SA"), "PEREZ Y CIA SA"),
    (("Ñandú Ltda.", "ÑANDU S.R.L.", "Nandu Sociedad de Responsabilidad Limitada", "NANDU SRL LTDA"), "NANDU SRL"),
    (("Laboratorio B S.A.", "LABORATORIO B SA"), "LABORATORIO B SA"),
    (("D'Angelo S.A.S.", "DANGELO SOCIEDAD POR ACCIONES SIMPLIFICADA", "D´ANGELO SAS"), "DANGELO SAS"),
    (("A.B.C.D.", "ABCD", "A B C D"), "ABCD"), (("LA SALSA", ), "LA SALSA"), (("", None, "..."), "")])
def test_company_name_key(names, key):
    assert {nombre_clave(n) for n in names} == {key}


@pytest.mark.parametrize("nombre, organizacion", [
    ("FERRETERIA INVENTADA S.A.", True), ("INVENTADA S A DISUELTA LEY 19.288", True), ("INEXISTENTE Y CIA.", True), ("COOPERATIVA DE VIVIENDA FICTICIA", True),
    ("CLUB ATLETICO FICTICIO", True), ("CAMARA INMOBILIARIA FICTICIA", True), ("CAJA NOTARIAL FICTICIA", True),
    ("PEREZ INEXISTENTE JUANA", False), ("PEREZ INEXISTENTE JUANA Y OTROS", False), ("SUCESION DE PEREZ INEXISTENTE", False),
    ("CAMARA INEXISTENTE JUANA", False), ("PEREZ IGLESIA JUANA", False), ("CAJA PEREZ JUANA", False), ("PEREZ INEXISTENTE JUAN URUGUAY", False),
    ("CIA PEREZ JUANA", False), ("PEREZ INEXISTENTE JUAN BAUTISTA", False), ("PEREZ MERCADO JUANA", False), ("CRUZ INEXISTENTE JUANA", False), ("SÁ INEXISTENTE JUANA", False), ("DE SA INEXISTENTE JUANA", False), ("INEXISTENTE A. G.", False),
    ("PEREZ CIA", False), ("S A FICTICIA DEL SUR", True), ("SA INEXISTENTE SRL", True), ("PEREZ INEXISTENTE URUGUAYA", False), ("PEREZ INEXISTENTE R0SARI0", False), ("PEREZ", False), ("", False)])
def test_organisations_by_name(nombre, organizacion):
    assert es_organizacion(nombre) is organizacion


def test_export_ruts(database, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(settings, "DATA_DIR", tmp_path)
    with pytest.raises(SystemExit, match="not loaded"):
        cli.main(["export-ruts"])
    path = tmp_path / "r.csv"
    path.write_text(HEADER + "URUGUAY;219999990016;Ferretería \"Inventada\", S.A.;RUTA 0;;;ACTIVO\nURUGUAY;219999990017;DIGITO MALO SA;;;;ACTIVO\n"
                    "URUGUAY;99999999;PEREZ INEXISTENTE JUANA;CALLE 1;VILLA;;ACTIVO\nURUGUAY;219999990024;PEREZ INEXISTENTE JUANA;;;;ACTIVO\nCHILE;AB 1;FAKE INC;;;;ACTIVO\n", encoding="utf-8")
    suppliers.load_register(database, path)
    assert cli.main(["export-ruts"]) == 0 and cli.main(["export-ruts"]) == 0
    text = (tmp_path / "export/ruts.csv").read_bytes().decode("utf-8")
    assert list(csv.reader(text.splitlines())) == [["rut", "nombre", "estado", "nombre_norm"],
                                                   ["219999990016", 'Ferretería "Inventada", S.A.', "ACTIVO", "FERRETERIA INVENTADA SA"]]
    assert [p.name for p in (tmp_path / "export").iterdir()] == ["ruts.csv"]
