"""The bot's instructions and the test catalog: every statement in them runs on the schema of the code."""
import json
import re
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
    assert set(re.findall(r"rupe_(?!registro\b|estado\b)[a-z_]+", TEXT)) == set(core.TOOLS_BY_NAME)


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
    for sql in [case[k] for k in ("citable_sql", "amounts_sql") if k in case] + [s for c in case.get("counts", []) for s in c.get("accept_sql", [])]:
        run(sql)
    for pattern in case.get("must_contain", []):
        re.compile(pattern)


def test_ids_are_unique():
    assert len({case["id"] for case in CASES}) == len(CASES)
