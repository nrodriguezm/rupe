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
from dataclasses import dataclass

import anyio
import mcp.types as types
from mcp.server import Server
from mcp.server.stdio import stdio_server

from rupe import settings
from rupe.tools import core, privacy

SERVER_NAME = "rupe"
LOOPBACK = ("127.0.0.1", "localhost", "::1")
INSTRUCTIONS = (
    "Uruguayan state procurement (Compras Estatales) in a local database: calls, awards and suppliers. Call "
    "rupe_describe_schema first, unless your instructions already give the tables and columns. Use rupe_find_supplier + rupe_supplier_awards for a company, rupe_buyer_awards for "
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


@dataclass(frozen=True)
class Options:
    """What applies to every result of one server."""
    mask_ci: bool = True
    max_chars: int = 0                 # 0 = no cap
    public_only: bool = False          # answer only from the copy made by `rupe publish`


HTTP_MAX_RESULT_CHARS = 200_000
MIN_TOKEN = 24
MAX_CONCURRENT_TOOLS = 3
MAX_CONNECTIONS = 32
MAX_BODY_BYTES = 128_000


def _env_max_chars() -> int:
    return int(os.getenv("RUPE_MCP_MAX_RESULT_CHARS", "0") or 0)


def stdio_options() -> Options:
    """The caller is this machine: the raw registry unless RUPE_MASK_CI=1."""
    return Options(mask_ci=settings.MASK and os.getenv("RUPE_MASK_CI", "") == "1", max_chars=_env_max_chars())


def http_options() -> Options:
    """The caller is another machine. No variable turns the cap or the public copy off, and only RUPE_MASK=0 the masking."""
    return Options(mask_ci=settings.MASK, max_chars=_env_max_chars() or HTTP_MAX_RESULT_CHARS, public_only=True)


_UNMASKED_COPY = "this copy was published with RUPE_MASK=0, and this server has the masking on"


def render_result(name: str, arguments: dict, options: Options) -> tuple[str, bool]:
    """Run a tool and return (JSON text, is_error), with masking and the size cap applied."""
    try:
        if options.public_only and not core.is_public_copy():
            raise core.ToolError("not_published", "this server only answers from the copy without personal documents",
                                 "run `rupe publish` and point RUPE_DB_PATH at its file")
        if options.public_only and settings.MASK and core.is_unmasked_copy():
            raise core.ToolError("not_published", _UNMASKED_COPY, "run `rupe publish` again, without RUPE_MASK=0")
        known = privacy.known_ci_digits() if options.mask_ci else frozenset()      # before the query: no list, no answer
        result = core.call_tool(name, arguments)
        text, limit = json.dumps(result, ensure_ascii=False, default=str), options.max_chars
        if options.mask_ci and not (limit and len(text) > limit):       # what is too long is not sent, so it is not masked either
            result = privacy.mask_result(result, known)
            text = json.dumps(result, ensure_ascii=False, default=str)
    except core.ToolError as exc:
        result = exc.to_dict()
        text, limit = json.dumps(result, ensure_ascii=False), options.max_chars
    if limit and len(text) > limit:
        result = {"error": {
            "type": "result_too_large", "truncated": True,
            "message": f"the result is {len(text)} characters, over the limit of {limit}",
            "hint": "ask for fewer rows or columns (max_rows, limit, max_items), or aggregate with count / group by",
        }}
        text = json.dumps(result, ensure_ascii=False)
    return text, "error" in result


def build_server(options: Options) -> Server:
    slots = anyio.CapacityLimiter(MAX_CONCURRENT_TOOLS)

    async def call_tool(ctx, params) -> types.CallToolResult:
        # core.call_tool validates the arguments and never raises; it runs in a worker thread
        # so a slow query does not block the protocol loop.
        text, is_error = await anyio.to_thread.run_sync(render_result, params.name, params.arguments or {}, options, limiter=slots)
        return types.CallToolResult(content=[types.TextContent(type="text", text=text)], is_error=is_error)

    return Server(SERVER_NAME, version="0.1.0", instructions=INSTRUCTIONS, on_list_tools=_list_tools, on_call_tool=call_tool)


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


async def _refuse(send, status: int, kind: str, message: str, *headers) -> None:
    body = json.dumps({"error": {"type": kind, "message": message}}).encode()
    await send({"type": "http.response.start", "status": status, "headers": [
        (b"content-type", b"application/json"), (b"content-length", str(len(body)).encode()), *headers]})
    await send({"type": "http.response.body", "body": body})


class BodyLimit:
    """ASGI wrapper: reads the request before anything parses it, and stops at MAX_BODY_BYTES."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        body, more = b"", True
        while more:
            message = await receive()
            if message["type"] != "http.request":          # the client went away
                return None
            body, more = body + message.get("body", b""), message.get("more_body", False)
            if len(body) > MAX_BODY_BYTES:
                return await _refuse(send, 413, "request_too_large", f"the request is over {MAX_BODY_BYTES} bytes")
        sent = False

        async def replay():
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        return await self.app(scope, replay, send)


class BearerAuth:
    """ASGI wrapper: every HTTP request must carry `Authorization: Bearer <token>`."""

    def __init__(self, app, token: str):
        self.app, self.expected = app, token.encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "websocket":       # nothing here speaks it
            await send({"type": "websocket.close", "code": 1008})
            return
        if scope["type"] == "http":
            given = [v for k, v in scope.get("headers") or [] if k.lower() == b"authorization"]
            scheme, _, value = given[0].partition(b" ") if len(given) == 1 else (b"", b"", b"")
            if not hmac.compare_digest(value.strip(), self.expected) or scheme.lower() != b"bearer":
                return await _refuse(send, 401, "unauthorized", "missing or wrong bearer token", (b"www-authenticate", b"Bearer"))
        await self.app(scope, receive, send)


def http_app(host: str, allowed_hosts: list[str] | None = None, token: str | None = None):
    """Starlette app serving the registry over streamable HTTP on /mcp, always with `http_options`. With `token`, every
    request needs `Authorization: Bearer <token>`; without a long one, loopback only.
    Requests whose Host header is not the bind address, loopback or an explicitly allowed
    name are rejected (DNS-rebinding protection)."""
    from mcp.server.transport_security import TransportSecuritySettings

    token = (token or "").strip()
    if token and len(token) < MIN_TOKEN or not token and host not in LOOPBACK:
        raise ValueError(f"refusing to bind {host} without authentication: set RUPE_MCP_TOKEN ({MIN_TOKEN} characters or more) or bind loopback")
    names = ["127.0.0.1", "localhost", "::1", host, *(allowed_hosts or [])]
    names = [f"[{n}]" if ":" in n and not n.startswith("[") and n.count(":") > 1 else n for n in names]
    names = list(dict.fromkeys(n for n in names if n and n not in ("0.0.0.0", "[::]")))
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=[f"{n}:*" for n in names] + names,
        allowed_origins=[f"{scheme}://{n}{port}" for scheme in ("http", "https") for n in names for port in (":*", "")],
    )
    # Stateless + JSON responses: every request stands alone, so a restart of this server
    # or of the client never leaves a dead session behind.
    app = build_server(http_options()).streamable_http_app(
        streamable_http_path="/mcp", host=host, stateless_http=True, json_response=True,
        transport_security=security,
    )
    app = BodyLimit(app)
    return BearerAuth(app, token) if token else app


def run(http: str | None = None, allowed_hosts: list[str] | None = None) -> int:
    if http:
        import uvicorn

        host, port = parse_bind(http)
        token = os.getenv("RUPE_MCP_TOKEN", "").strip()
        try:
            app = http_app(host, allowed_hosts, token or None)
            if not core.is_public_copy():
                raise ValueError(f"{settings.DB_PATH} holds personal documents: run `rupe publish` and point RUPE_DB_PATH at its file")
            if settings.MASK and core.is_unmasked_copy():
                raise ValueError(f"{settings.DB_PATH}: {_UNMASKED_COPY}. Run `rupe publish` again, without RUPE_MASK=0")
        except (ValueError, core.ToolError) as exc:
            print(f"rupe mcp: {exc}", file=sys.stderr)
            return 2
        print(f"rupe mcp: serving {len(core.TOOLS)} tools on http://{host}:{port}/mcp (streamable HTTP, "
              f"{'bearer token' if token else 'no auth, loopback'}, masking {'on' if settings.MASK else 'off (RUPE_MASK=0)'}, result cap {http_options().max_chars} chars)", file=sys.stderr)
        uvicorn.run(app, host=host, port=port, log_level="warning", limit_concurrency=MAX_CONNECTIONS)
        return 0
    print(f"rupe mcp: serving {len(core.TOOLS)} tools on stdio", file=sys.stderr)
    anyio.run(_serve, build_server(stdio_options()))
    return 0
