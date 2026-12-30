"""``/mcp``: the MCP server of ``torca mcp``, served over HTTP by the gateway (``docs/mcp.md``).

The SDK's streamable HTTP transport runs stateless, so each request stands alone and no session or
earlier request can stand in for the check. Every request needs ``Authorization: Bearer <agent
token>``; a missing, wrong, revoked or host token gets a 401 without a body. A request with an
``Origin`` header of another origin is refused (403), as the MCP specification asks. The body is
limited. The tools are the ones of stdio, from the same :func:`torca.mcp.server.build`.

The access log names the token's *name*, never the token, the arguments or ticket text.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from urllib.parse import urlsplit

from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.types import Message, Receive, Scope, Send

from torca.gateway.tokens import AgentIdentity

__all__ = ["MAX_BODY_BYTES", "PATH", "Authorize", "McpEndpoint", "build_endpoint"]

PATH = "/mcp"
MAX_BODY_BYTES = 1_000_000
"""A story file or any other call is far smaller; a bigger body is refused with 413."""

Authorize = Callable[[str], Awaitable[AgentIdentity | None]]

log = logging.getLogger("torca.gateway")


def origin_allowed(headers: Headers, extra: Iterable[str]) -> bool:
    """No ``Origin`` header (not a browser), the gateway's own origin, or one of ``extra``."""
    origin = headers.get("origin")
    if origin is None:
        return True
    if origin.rstrip("/") in {e.rstrip("/") for e in extra}:
        return True
    parts = urlsplit(origin)
    # The scheme may differ behind a TLS proxy; the host and port must be the one asked for.
    return bool(parts.netloc) and parts.netloc == headers.get("host") and parts.path in ("", "/")


class McpEndpoint:
    """The ASGI app of ``/mcp``: the guard, around the SDK's stateless HTTP app."""

    def __init__(
        self,
        sdk_app: Starlette,
        authorize: Authorize,
        bearer: Callable[[Headers], str | None],
        origins: Iterable[str] = (),
    ) -> None:
        self._sdk_app = sdk_app
        self._authorize = authorize
        self._bearer = bearer
        self._origins = tuple(origins)

    @contextlib.asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        """Run the SDK's session manager for as long as the gateway runs."""
        async with self._sdk_app.router.lifespan_context(self._sdk_app):
            yield

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        from torca.mcp.common import current_agent

        if scope["type"] != "http":
            await Response(status_code=404)(scope, receive, send)
            return
        method, headers = scope["method"], Headers(scope=scope)
        if not origin_allowed(headers, self._origins):
            log.info("MCP %s %s 403 agent=-", method, PATH)
            await Response(status_code=403)(scope, receive, send)
            return
        token = self._bearer(headers)
        agent: AgentIdentity | None = None if token is None else await self._authorize(token)
        if agent is None:
            log.info("MCP %s %s 401 agent=-", method, PATH)
            await Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})(
                scope, receive, send
            )
            return
        status = 0

        async def watch(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        reset = current_agent.set(agent)
        try:
            await self._sdk_app(scope, receive, watch)
        finally:
            current_agent.reset(reset)
            log.info("MCP %s %s %d agent=%s", method, PATH, status, agent.name)


def build_endpoint(
    config_path: str | None,
    authorize: Authorize,
    bearer: Callable[[Headers], str | None],
    origins: Iterable[str] = (),
) -> McpEndpoint:
    """The endpoint, with the tools of :func:`torca.mcp.server.build`.

    Raises :class:`torca.mcp.server.SdkMissing` without the ``mcp`` extra.
    """
    from mcp.server.transport_security import TransportSecuritySettings

    from torca.mcp import server

    sdk_app = server.build(config_path).streamable_http_app(
        streamable_http_path=PATH,
        json_response=True,
        stateless_http=True,
        max_request_body_size=MAX_BODY_BYTES,
        # The Origin check is the guard's; the Host of a gateway behind a proxy is any name.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )
    return McpEndpoint(sdk_app, authorize, bearer, origins)
