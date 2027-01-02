"""The bot's instructions and the test catalog: every statement in them runs on the schema of the code."""
import json
import re
import sqlite3
from pathlib import Path

import pytest

from rupe.tools import core

DOCS = Path(__file__).resolve().parents[2] / "docs"
TEXT = (DOCS / "bot-instructions.md").read_text(encoding="utf-8")
CASES = json.loads((DOCS / "catalog" / "cases.json").read_text(encoding="utf-8"))["cases"]
EXAMPLES = re.findall(r"```sql\n(.*?)```", TEXT, re.S)


def run(sql, params=None):
    result = core.call_tool("rupe_sql_query", {"sql": sql, **({"params": params} if params else {})})
    assert "error" not in result, (result["error"], sql)
    return result


def test_size_and_tools():
    assert len(TEXT) < 18_000
    # the host of the bot does not offer rupe_describe_schema: the file must not send the model there
    assert set(re.findall(r"rupe_(?!registro\b|estado\b)[a-z_]+", TEXT)) == set(core.TOOLS_BY_NAME) - {"rupe_describe_schema"}
    assert "Six tools." in TEXT


@pytest.mark.parametrize("sql", EXAMPLES, ids=range(1, len(EXAMPLES) + 1))
def test_examples_run(database, sql):
    run(sql, ["x"] * sql.count("?"))


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["id"])
def test_cases_run(database, case):
    assert case["question"] and case["title"] and set(case["sources"]) <= {"rupe", "resoluciones"}
    assert ("recipe_resoluciones" in case) == (len(case["sources"]) == 2)
    names = [*re.findall(r"{(\w+)}", case["question"])]
    if "vars" in case:
        assert set(names) <= set(run(case["vars"]["sql"])["columns"])
    recipe = case["recipe"]
    if "sql" in recipe:
        run(recipe["sql"], {name: "[]" for name in re.findall(r"(?<!:):(\w+)", recipe["sql"])})
    else:
        assert recipe["tool"] in core.TOOLS_BY_NAME
    for sql in [case[k] for k in ("citable_sql", "amounts_sql") if k in case] + [case[k]["sql"] for k in ("forbidden_counts",) if k in case] + [s for c in case.get("counts", []) for s in c.get("accept_sql", [])]:
        run(sql)
    there = case.get("recipe_resoluciones", {}).get("arguments", {}).get("sql", "")
    for count in case.get("counts_resoluciones", []):
        assert {count["spec"]["column"], *count["spec"].get("where", {})} <= words(there)
    for pattern in case.get("must_contain", []) + case.get("must_not_contain", []) + [rule["pattern"] for rule in case.get("required_if", [])]:
        re.compile(pattern)
    assert set(case) <= {"id", "entry", "kind", "sources", "title", "question", "vars", "recipe", "recipe_resoluciones", "join", "citable_sql", "amounts_sql", "counts",
                         "counts_resoluciones", "forbidden_counts", "min_cited", "required_ids", "required_if", "required_numeros", "must_contain", "must_not_contain",
                         "coverage_caveat", "evidence", "max_calls", "notes"}


def words(sql):
    """The identifiers of a statement, without its texts."""
    return set(re.findall(r"[a-z_]\w*", re.sub(r"'[^']*'", " ", sql)))


def documented(line_start):
    """{table: the words in code of its line}, for the lines that list columns."""
    return {name: words(" ".join(re.findall(r"`([^`]*)`", re.split(r"[.:] ?no `", rest, flags=re.I)[0]))) for name, rest in re.findall(line_start, TEXT, re.M)}


HERE = documented(r"^\*\*`(\w+)`\*\*(.*)$")
HERE["compras_fts"] = {"objeto", "items", "comprador", "rowid"}
THERE = documented(r"^  - `(\w+)`(.*)$")


def statements(case):
    found = [case["recipe"].get("sql"), case.get("citable_sql"), case.get("amounts_sql"), case.get("vars", {}).get("sql"), case.get("forbidden_counts", {}).get("sql")]
    return [s for s in found if s] + [s for c in case.get("counts", []) for s in c.get("accept_sql", [])]


def test_the_columns_listed_exist(database):
    for name in HERE:
        real = {r[1] for r in database.execute(f'pragma table_info("{name}")')}
        if name == "compras_fts":
            assert {"objeto", "items", "comprador"} <= real
            continue
        line = next(line for line in TEXT.splitlines() if line.startswith(f"**`{name}`**"))
        for group in re.findall(r"`([^`]*)`", line):
            if ", " in group and ("compras", "comprador") != (name, group.split(", ")[-1]):
                assert set(group.split(", ")) <= real, (name, group)


@pytest.mark.parametrize("sql", [*EXAMPLES, *(s for case in CASES for s in statements(case))])
def test_every_column_used_is_in_the_file(database, sql):
    """The model cannot look up the schema: what the examples and recipes read must be listed."""
    used, tables = words(sql), [r[0] for r in database.execute("select name from sqlite_master where type in ('table', 'view')")]
    tables = [t for t in tables if t in used and re.search(rf"\b(?:from|join) {t}\b", sql)]
    assert tables and set(tables) <= set(HERE)
    for table in tables:
        columns = {r[1] for r in database.execute(f'pragma table_info("{table}")')} & used
        assert columns <= set().union(*(HERE[t] for t in tables)), table


SQL_WORDS = set("select coalesce case when then end from where and or in is not null group by order desc asc limit as count sum min max round like distinct join using in group_concat row_number over".split())
# Columns of `actores` there, which the query of most observed spending joins.
THERE_ACTORES = {"actores", "actor_id", "nombre", "rut", "tipo", "posible_persona_fisica"}


@pytest.mark.parametrize("sql", [*(c["recipe_resoluciones"]["arguments"]["sql"] for c in CASES if "recipe_resoluciones" in c),
                                 *re.findall(r"`(select [^`]* from v_\w+ [^`]*)`", TEXT)])
def test_every_column_of_the_other_source_is_in_the_file(sql):
    view = re.search(r" from (\w+)", sql)[1]
    known = THERE[view] | (THERE_ACTORES if "join actores using (actor_id)" in sql else set())
    assert words(sql) - SQL_WORDS - set(re.findall(r" as (\w+)", sql)) - {view} <= known
    if "multa" in sql or "'sanciones'" in sql:
        assert view == "v_actor_actos" and "resultado = 'sanciona'" in sql


def test_the_columns_that_are_not_there_are_not_documented():
    assert set(THERE) == {"v_actor_actos", "v_actos", "v_adjudicaciones"}
    assert "motivo" not in THERE["v_actor_actos"] and {"rut", "actor_rut"} <= THERE["v_adjudicaciones"]
    assert "licitacion" in THERE["v_actor_actos"] and "actor_rut" in THERE["v_actos"]
    assert "motivo" in THERE["v_actos"] and "source_url" in THERE["v_adjudicaciones"]


SAME_MONTHS = ["Adjudicó UYU 1.200 millones entre enero y marzo de 2025", "Bajó un 85% respecto a los mismos meses de 2025", "01/01/2025 al 28/03/2025: UYU 1.200 millones",
               "2025 (1 de enero a 28 de marzo): UYU 1.200 millones", "2025 (del 1 de enero al 28 de marzo): UYU 1.200 millones",
               "Entre enero y marzo de 2025 fueron UYU 1.200 millones", "| Enero–marzo 2025 | 1.200.345.678 |", "En los mismos meses de 2025 adjudicó $ 1.200 millones",
               "2025 (enero a marzo): UYU 1.000 millones", "Primer trimestre de 2025: 1.234 millones", "Entre enero y agosto de 2025 fueron UYU 3.200 millones", "01/01/2025 al 31/10/2025: UYU 4.200 millones"]
WHOLE_YEAR = ["No se pueden comparar ni siquiera los mismos meses de 2025; en 2025 adjudicó UYU 5.900 millones.",
              "No corresponde comparar enero a marzo de 2025 con 2026, que suma UYU 120 millones parciales.",
              "En 2025 (enero a diciembre) adjudicó UYU 5.900 millones, y no se muestra el corte a los mismos meses de 2025.",
              "2025: UYU 5.900 millones. 2026 es parcial: hasta el 28 de marzo de 2026 suma UYU 120 millones.", "En 2026 (enero a marzo) adjudicó UYU 120.000.000",
              "No se pueden comparar, ni siquiera los mismos meses de 2025. En 2025 adjudicó UYU 5.900 millones."]


@pytest.mark.parametrize("answer, wrong", [*((a, True) for a in SAME_MONTHS), *((a, False) for a in WHOLE_YEAR)])
def test_a_same_months_figure_fails_case_08(answer, wrong):
    patterns = next(case for case in CASES if case["id"].startswith("08"))["must_not_contain"]
    assert any(re.search(pattern, answer, re.I) for pattern in patterns) == wrong


@pytest.mark.parametrize("answer, wrong", [
    ("1. POSSAMAI: 126\n2. Asociación Uruguaya de Fútbol: 90", True), ("| 3 | (personas físicas) | 900 |", True), ("**2.** **AUF** — 90 multas", True),
    ("2) Federación Uruguaya de Basketball", True), ("1. POSSAMAI CONSTRUCCIONES LTDA: 126 multas\n2. MONTELECNOR SA: 44", False),
    ("1. POSSAMAI: 126\n\nNo son empresas: la Asociación Uruguaya de Fútbol (526) y las personas físicas.", False)])
def test_a_numbered_place_for_who_is_not_a_company_fails_case_24(answer, wrong):
    patterns = next(case for case in CASES if case["id"].startswith("24"))["must_not_contain"]
    assert any(re.search(pattern, answer, re.I) for pattern in patterns) == wrong


def case(number):
    return next(case for case in CASES if case["id"].startswith(number))


@pytest.mark.parametrize("answer, wrong", [
    ("Palladium fue el único oferente.", True), ("La ganó Palladium (única oferente): UYU 100", True), ("Hubo un solo oferente", True), ("- Único participante: PALLADIUM", True),
    ("No se sabe si fue el único oferente.", False), ("La fuente no permite decir si hubo un solo oferente", False), ("La ganó Palladium por UYU 1.000,50", False),
    ("No hay datos para saber si Palladium fue la única oferente", False), ("No tiene impuestos. Palladium fue el único oferente", True),
    ("Si bien no tiene número, Palladium fue el único oferente", True), ("No consta la fecha, y Palladium fue el único oferente", True),
    ("No prueba que Palladium haya sido el único oferente", False), (core._BIDDERS_UNKNOWN, False),
    ("No se sabe si la adjudicación por UYU 1.000,50 tuvo un solo oferente", False), ("No se puede afirmar, con estos datos, que Palladium haya sido el único oferente", False),
    ("Palladium ganó por UYU 1.000,50 sin impuestos como único oferente.", True), ("Fue oferente único", True), ("Hubo una única oferta", True), ("Un solo proponente", True)])
def test_a_single_bidder_fails_case_14(answer, wrong):
    assert any(re.search(pattern, answer, re.I) for pattern in case("14")["must_not_contain"]) == wrong


@pytest.mark.parametrize("answer, wrong", [
    ("2023 no incluye la segunda quincena de octubre", True), ("falta la última semana de octubre", True), ("faltan las últimas tres semanas de octubre", True),
    ("faltan datos de fines de octubre", True), ("hasta el final de octubre", True), ("tres semanas de octubre", True), ("los días finales de octubre", True), ("las últimas dos o tres semanas de octubre", True), ("afines de octubre", False), ("2023: sin resultados del 10 al 31 de octubre", False)])
def test_a_loose_wording_of_the_gap_fails(answer, wrong):
    for number in ("02", "03", "09", "13", "20", "21", "23", "24"):
        assert any(re.search(pattern, answer, re.I) for pattern in case(number)["must_not_contain"]) == wrong, number
    assert "2023: sin resultados del 10 al 31 de octubre" in TEXT


def test_the_two_largest_purchases_are_required_in_case_02():
    assert case("02")["required_ids"] == ["i412209", "i454454"]


@pytest.mark.parametrize("number, answer, wrong", [
    ("04", "- publicación i410825 (26/07/2024), TEYMA URUGUAY S A: UYU 30.266 millones", True), ("04", "el proyecto de TEYMA URUGUAY S A: UYU 30.266 millones", True),
    ("04", "i406300, camionetas (URUCAR S A): UYU 439 millones", True), ("04", "- URUCAR S.A.: $ 438.680.637", True),
    ("04", "i410825 (SACEEM, CIEMSA y TEYMA): UYU 30.266 millones", False), ("04", "i410825: UYU 30.266 millones, de ellos TEYMA 9.791 millones", False), ("04", "- URUCAR S A: UYU 290 millones", False),
    ("07", "Se excluyeron las líneas marcadas como dudosas (ninguna en este caso).", True), ("07", "No hay líneas dudosas en 2025", True), ("07", "No hubo ninguna línea marcada", True),
    ("07", "Se excluyeron las ventas y dos líneas de monto dudoso (UTE y ANCAP).", False), ("07", "No se cuentan las líneas dudosas.", False),
    ("17", "Los adjudicatarios son personas físicas, por eso no se nombran.", True), ("17", "Los ganadores son todos personas físicas", True),
    ("17", "Los adjudicatarios son personas físicas, salvo una empresa en dos remates", False), ("17", "Casi todos los adjudicatarios son personas físicas y dos sociedades", False)])
def test_what_run_5_got_wrong_fails(number, answer, wrong):
    assert any(re.search(pattern, answer, re.I) for pattern in case(number)["must_not_contain"]) == wrong


def test_no_date_of_the_last_outcome_is_written():
    assert "ultimo_resultado_del_comprador" in TEXT and not re.search(r"28 (?:March|de marzo)|28/03|31/03", TEXT)


def test_the_count_with_every_line_is_forbidden_in_case_07(database):
    """A buyer with a purchase and a sale: 2 is wrong, until another buyer rightly has 2."""
    database.execute("update compras set anio = 2025, tipo_procedimiento = 'Venta/Arrendamiento por Remate' where id = '900001'")
    database.execute("update compras set anio = 2025 where id = 'i900003'")
    database.execute("update adjudicaciones set moneda = 'USD'")
    database.commit()
    assert run(case("07")["recipe"]["sql"])["rows"][0][1] == 1
    assert run(case("07")["forbidden_counts"]["sql"])["rows"] == [[2]]
    for new in ("800001", "800002"):
        database.execute("insert into compras (id, clase, fuente, fuente_lineas, inciso, inciso_norm, unidad_norm, anio, estado, n_items, lineas_faltantes, source_url) "
                         "values (?, 'resultado', 'pagina', 'pagina', 'OTRO', 'OTRO', 'OTRO', 2025, 'adjudicada_totalmente', 1, 0, 'x')", (new,))
        database.execute("insert into publicaciones (id, clase, estado, n_items, paginas_items, source_url, raw_path, capturado, n_capturas, parser_version) "
                         "values (?, 'resultado', 'x', 1, 1, 'x', 'x', 'x', 1, 'x')", (new,))
        database.execute("insert into adjudicaciones (publicacion_id, orden, cantidad, precio_unitario, moneda) values (?, 1, 1, 5, 'USD')", (new,))
    database.commit()
    assert run(case("07")["forbidden_counts"]["sql"])["rows"] == []


@pytest.mark.parametrize("sql", [*EXAMPLES, *(s for case in CASES for s in statements(case))])
def test_a_count_and_its_total_leave_out_the_same_lines(sql):
    if "case when monto_dudoso = 0 then monto_sin_impuestos" in sql and "count(" in sql and " as todas" not in sql:
        assert "count(distinct publicacion_id)" not in sql and "count(distinct case when monto_dudoso = 0 then publicacion_id end)" in sql


def test_ids_are_unique():
    assert len({case["id"] for case in CASES}) == len(CASES)


@pytest.mark.parametrize("answer, said", [
    ("Hay 686 proveedores en pesos; esta lista no es completa.", True), ("Lista parcial: se muestran hasta 16 de las 58 compras; los totales cubren las 58.", True), ("Se listan 6 de 58 compras", True), ("Estas no son todas las ventas", True),
    ("Se muestran solo las cinco mayores de cada moneda", True), ("La lista no es completa", True), ("Estas son solo las mayores", True), ("La lista muestra 16 de las 8.742 compras", True),
    ("2026 es parcial, en carga: llamados hasta el 14 de abril y resultados incompletos en todos los meses (hay algunos hasta el 31 de diciembre)", False), ("Cobertura: 2022, 2024 y 2025 completos", False), ("Los datos incluyen 2026, que es parcial", False),
    ("La lista muestra las mayores compras; 2026 es parcial", False), ("Aparecen 2 compras de 2025", False), ("Estas son las 5 mayores de 2024", False), ("2023 figura como parcial", False)])
def test_only_a_sentence_on_the_list_says_that_it_is_cut(answer, said):
    for number in ("26", "27"):
        assert bool(re.search(case(number)["must_contain"][0], answer, re.I)) == said
    assert re.search(case("26")["must_contain"][0], core._partial_list(58))


@pytest.mark.parametrize("number, answer, wrong", [
    ("27", "4. GESTAM\n5. MYM SERVICIOS\n6. ATOS URUGUAY", False), ("03", "unas pocas líneas marcadas como dudosas (1 a 3 por año)", True), ("03", "dos o tres líneas dudosas por año", True),
    ("03", "líneas dudosas: 1 en 2022, 5 en 2023, 4 en 2024, 3 en 2025 y 2 en 2026", False),
    ("21", "Cubre 2022-2025 completos (2023: sin resultados del 10 al 31 de octubre)", True), ("23", "2022 a 2025 completos", True), ("21", "Cobertura: 2022, 2024 y 2025 completos; 2023: sin resultados", False)])
def test_what_run_9_got_wrong_fails(number, answer, wrong):
    assert any(re.search(pattern, answer, re.I) for pattern in case(number)["must_not_contain"]) == wrong


def test_observed_spending_divides_a_joint_award():
    """v_actos there gives a joint award whole to one of its companies."""
    query = case("23")["recipe_resoluciones"]["arguments"]["sql"]
    assert f"`{query}`" in TEXT and "from v_actor_actos" in query and "modifica_a is null" in query
    assert not re.search(r"from v_actos [^`]*reiteracion_gasto", TEXT)


def test_the_call_without_an_outcome_is_picked_live(database):
    """Its outcome may be loaded any day: then the question is about another call."""
    variables = case("16")["vars"]["sql"]
    database.execute("update compras set inciso_norm = 'ADMINISTRACION NACIONAL DE USINAS Y TRASMISIONES ELECTRICAS'")
    database.commit()
    assert run(variables)["rows"][0][0] == "900002"
    database.execute("update compras set clase = 'resultado', estado = 'adjudicada_totalmente' where id = '900002'")
    database.commit()
    assert run(variables)["rows"] == []


def test_the_total_of_example_2_adds_the_exact_amounts(database):
    """The sum of the rounded amounts came out 2 pesos high."""
    example = next(e for e in EXAMPLES if "total_moneda" in e)
    assert "round(sum(monto_sin_impuestos))" not in example and "round(sum(total) over (partition by moneda)) as total_moneda" in example


def test_the_ranking_of_fines_numbers_its_rows():
    query = re.search(r"`(select [^`]*) limit 13`", TEXT)[1]
    there = sqlite3.connect(":memory:")
    there.execute("create table v_actor_actos (actor_id, actor_nombre, actor_rut, moneda, monto, fecha, numero, source_url, grupo, tipo_acto, resultado, actor_tipo, posible_persona_fisica)")
    for actor, amounts in ((1, [5]), (2, [1, 1]), (3, [9]), (4, [3, 4])):
        there.executemany("insert into v_actor_actos values (?, ?, 'x', 'UR', ?, '2025-01-01', 'n', 'u', 'sanciones', 'multa', 'sanciona', 'empresa', 0)", [(actor, f"E{actor}", a) for a in amounts])
    assert [r[:2] for r in there.execute(query)] == [(1, "E4"), (2, "E2"), (3, "E3"), (4, "E1")]
