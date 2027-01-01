"""`rupe sql "select ..."` and `rupe tool NAME '{json}'`: the query tools from the shell.

Both go through rupe.tools, i.e. exactly what the MCP server and the chatbot run, with
the same read-only guard and limits.
"""
import json
import sys

from rupe.tools import core


def _dump(data) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2, default=str))


def _fail(result: dict) -> int:
    error = result["error"]
    print(f"error ({error['type']}): {error['message']}", file=sys.stderr)
    if error.get("hint"):
        print(f"hint: {error['hint']}", file=sys.stderr)
    return 1


def _text(value, width: int) -> str:
    if value is None:
        return ""
    text = " ".join(str(value).split())
    return text if len(text) <= width else text[: width - 1] + "…"


def _table(columns: list[str], rows: list[list], width: int) -> str:
    cells = [[_text(v, width) for v in row] for row in rows]
    widths = [max([len(c)] + [len(row[i]) for row in cells]) for i, c in enumerate(columns)]
    numeric = [
        bool(rows) and all(isinstance(row[i], (int, float)) or row[i] is None for row in rows)
        for i in range(len(columns))
    ]

    def line(values):
        parts = [v.rjust(w) if num else v.ljust(w) for v, w, num in zip(values, widths, numeric)]
        return "  ".join(parts).rstrip()

    out = [line(columns), line(["-" * w for w in widths])]
    out += [line(row) for row in cells]
    return "\n".join(out)


def _params(values: list[str]) -> list:
    out = []
    for value in values:
        try:
            out.append(json.loads(value))
        except ValueError:
            out.append(value)
    return out


def _cmd_sql(args) -> int:
    sql = sys.stdin.read() if args.sql == "-" else args.sql
    arguments = {"sql": sql, "max_rows": args.max_rows}
    if args.param:
        arguments["params"] = _params(args.param)
    result = core.call_tool("rupe_sql_query", arguments)
    if args.json:
        _dump(result)
        return 1 if "error" in result else 0
    if "error" in result:
        return _fail(result)
    print(_table(result["columns"], result["rows"], args.width))
    if getattr(args, "quiet", False):
        return 0
    notes = [f"{result['row_count']} row(s)", f"{result['query_ms']} ms"]
    if result["truncated"]:
        notes.append(f"TRUNCATED at {args.max_rows} rows (use --max-rows or aggregate)")
    if result["cells_truncated"]:
        notes.append("long cells cut")
    print("(" + ", ".join(notes) + ")", file=sys.stderr)
    return 0


def _cmd_tool(args) -> int:
    if args.name is None:
        for tool in core.TOOLS:
            required = set(tool.parameters["required"])
            names = [n if n in required else f"[{n}]" for n in tool.parameters["properties"]]
            print(f"{tool.name}({', '.join(names)})")
            print(f"    {tool.description}")
        return 0
    try:
        arguments = json.loads(args.arguments) if args.arguments else {}
    except ValueError as exc:
        print(f"tool: arguments must be a JSON object: {exc}", file=sys.stderr)
        return 2
    result = core.call_tool(args.name, arguments)
    _dump(result)
    return 1 if "error" in result else 0


def register(subparsers) -> None:
    p = subparsers.add_parser("sql", help="run one read-only SQL statement against the local DB")
    p.add_argument("sql", help="the statement, or - to read it from stdin")
    p.add_argument("-p", "--param", action="append", metavar="VALUE",
                   help="value for a ? placeholder (repeatable; parsed as JSON when possible)")
    p.add_argument("--max-rows", type=int, default=core.SQL_MAX_ROWS)
    p.add_argument("--width", type=int, default=80, help="maximum column width in table output")
    p.add_argument("--json", action="store_true", help="the raw tool result as JSON")
    p.set_defaults(func=_cmd_sql)

    p = subparsers.add_parser(
        "tool", help="call any query tool exactly as the MCP server / chatbot does (no name: list them)"
    )
    p.add_argument("name", nargs="?")
    p.add_argument("arguments", nargs="?", help="JSON object with the tool arguments")
    p.set_defaults(func=_cmd_tool)
