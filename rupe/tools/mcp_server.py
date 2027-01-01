"""MCP server (stdio, or streamable HTTP with `--http`) exposing exactly rupe.tools.core.TOOLS.

The low-level SDK server (MCP Python SDK v2) is used, not MCPServer, so the tool names, descriptions and input
schemas are the registry's own, byte for byte. Tool results are JSON text; a tool failure is
the registry's structured `{"error": {...}}` with isError set, so the client model can fix
its call. stdout belongs to the protocol: nothing else may print there.
"""
import hmac
import json
import os
import sys

import anyio
import mcp.types as types
from mcp.server import Server
from mcp.server.stdio import stdio_server

from rupe.tools import core

SERVER_NAME = "rupe"
LOOPBACK = ("127.0.0.1", "localhost", "::1")
INSTRUCTIONS = (
    "Uruguayan state procurement (Compras Estatales) in a local database: calls, awards and suppliers. Call "
    "rupe_describe_schema first. Use rupe_find_supplier + rupe_supplier_awards for a company, rupe_buyer_awards for "
    "an agency, rupe_search_publications for a subject, rupe_sql_query for exact numbers, rupe_get_publication "
    "before quoting one. Never add amounts in different currencies. Cite the publication number, date and source_url, "
    "and say which dates the database covers."
)


async def _list_tools(ctx, params) -> types.ListToolsResult:
    return types.ListToolsResult(
        tools=[
            types.Tool(name=tool.name, description=tool.description, input_schema=tool.parameters)
            for tool in core.TOOLS
        ]
    )


# Set by run(): over HTTP the caller is another machine, so C.I. numbers are masked in every
# result and a result has a total size cap. stdio keeps the raw registry unless RUPE_MASK_CI=1.
OPTIONS = {"mask_ci": os.getenv("RUPE_MASK_CI", "") == "1",
           "max_chars": int(os.getenv("RUPE_MCP_MAX_RESULT_CHARS", "0") or 0)}
HTTP_MAX_RESULT_CHARS = 200_000


def render_result(name: str, arguments: dict) -> tuple[str, bool]:
    """Run a tool and return (JSON text, is_error), with masking and the size cap applied."""
    result = core.call_tool(name, arguments)
    if OPTIONS["mask_ci"]:
        from rupe.tools import privacy

        result = privacy.mask_result(result, privacy.known_ci_digits())
    text = json.dumps(result, ensure_ascii=False, default=str)
    limit = OPTIONS["max_chars"]
    if limit and len(text) > limit:
        result = {"error": {
            "type": "result_too_large", "truncated": True,
            "message": f"the result is {len(text)} characters, over the limit of {limit}",
            "hint": "ask for fewer rows or columns (max_rows, limit, max_chars), aggregate with "
                    "count/group by, or page with limit/offset",
        }}
        text = json.dumps(result, ensure_ascii=False)
    return text, "error" in result


async def _call_tool(ctx, params) -> types.CallToolResult:
    # core.call_tool validates the arguments and never raises; it runs in a worker thread
    # so a slow query does not block the protocol loop.
    text, is_error = await anyio.to_thread.run_sync(render_result, params.name, params.arguments or {})
    return types.CallToolResult(content=[types.TextContent(type="text", text=text)], is_error=is_error)


def build_server() -> Server:
    return Server(
        SERVER_NAME, version="0.1.0", instructions=INSTRUCTIONS,
        on_list_tools=_list_tools, on_call_tool=_call_tool,
    )


async def _serve(server: Server) -> None:
    async with stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())


def parse_bind(value: str) -> tuple[str, int]:
    """'PORT', 'HOST:PORT' or '[::1]:PORT' -> (host, port). A bare port binds loopback."""
    host, sep, port = value.rpartition(":")
    if not sep:
        host = "127.0.0.1"
    host = host.strip("[]") or "127.0.0.1"
    return host, int(port)


class BearerAuth:
    """ASGI wrapper: every HTTP request must carry `Authorization: Bearer <token>`."""

    def __init__(self, app, token: str):
        self.app, self.expected = app, f"Bearer {token}".encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            given = dict(scope.get("headers") or []).get(b"authorization", b"")
            if not hmac.compare_digest(given, self.expected):
                body = b'{"error": {"type": "unauthorized", "message": "missing or wrong bearer token"}}'
                await send({"type": "http.response.start", "status": 401, "headers": [
                    (b"content-type", b"application/json"), (b"www-authenticate", b"Bearer"),
                    (b"content-length", str(len(body)).encode())]})
                await send({"type": "http.response.body", "body": body})
                return
        await self.app(scope, receive, send)


def http_app(server: Server, host: str, allowed_hosts: list[str] | None = None, token: str | None = None):
    """Starlette app serving the registry over streamable HTTP on /mcp. With `token`, every
    request needs `Authorization: Bearer <token>`; without one, bind loopback only.
    Requests whose Host header is not the bind address, loopback or an explicitly allowed
    name are rejected (DNS-rebinding protection)."""
    from mcp.server.transport_security import TransportSecuritySettings

    names = ["127.0.0.1", "localhost", "[::1]", f"[{host}]" if ":" in host else host, *(allowed_hosts or [])]
    names = list(dict.fromkeys(n for n in names if n and n not in ("0.0.0.0", "[::]")))
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=[f"{n}:*" for n in names] + names,
        allowed_origins=[f"http://{n}:*" for n in names] + [f"http://{n}" for n in names],
    )
    # Stateless + JSON responses: every request stands alone, so a restart of this server
    # or of the client never leaves a dead session behind.
    app = server.streamable_http_app(
        streamable_http_path="/mcp", host=host, stateless_http=True, json_response=True,
        transport_security=security,
    )
    return BearerAuth(app, token) if token else app


def run(http: str | None = None, allowed_hosts: list[str] | None = None) -> int:
    if http:
        import uvicorn

        host, port = parse_bind(http)
        token = os.getenv("RUPE_MCP_TOKEN", "").strip()
        if host not in LOOPBACK and len(token) < 24:
            print(f"rupe mcp: refusing to bind {host} without authentication: set RUPE_MCP_TOKEN "
                  "(24 characters or more) or bind loopback", file=sys.stderr)
            return 2
        OPTIONS["mask_ci"] = os.getenv("RUPE_MASK_CI", "1") != "0"
        OPTIONS["max_chars"] = OPTIONS["max_chars"] or HTTP_MAX_RESULT_CHARS
        print(f"rupe mcp: serving {len(core.TOOLS)} tools on http://{host}:{port}/mcp (streamable HTTP, "
              f"{'bearer token' if token else 'no auth, loopback'}, C.I. masking "
              f"{'on' if OPTIONS['mask_ci'] else 'OFF'}, result cap {OPTIONS['max_chars']} chars)", file=sys.stderr)
        uvicorn.run(http_app(build_server(), host, allowed_hosts, token or None), host=host, port=port, log_level="warning")
        return 0
    print(f"rupe mcp: serving {len(core.TOOLS)} tools on stdio", file=sys.stderr)
    anyio.run(_serve, build_server())
    return 0
