"""`rupe mcp`: MCP server with the query tools. stdio by default; `--http HOST:PORT` serves streamable HTTP on /mcp."""
import os


def _cmd_mcp(args) -> int:
    from rupe.tools import mcp_server   # imports the MCP SDK only when serving

    allowed = [h.strip() for h in (args.allow_host or []) + os.getenv("RUPE_MCP_ALLOWED_HOSTS", "").split(",") if h.strip()]
    return mcp_server.run(http=args.http, allowed_hosts=allowed)


def register(subparsers) -> None:
    p = subparsers.add_parser("mcp", help="run the MCP server with the query tools (stdio, or --http)")
    p.add_argument("--http", metavar="[HOST:]PORT", default=None,
                   help="serve streamable HTTP on /mcp; HOST defaults to 127.0.0.1. Any other address needs RUPE_MCP_TOKEN")
    p.add_argument("--allow-host", action="append", metavar="NAME",
                   help="extra Host header value to accept with --http; repeatable, also $RUPE_MCP_ALLOWED_HOSTS")
    p.set_defaults(func=_cmd_mcp)
