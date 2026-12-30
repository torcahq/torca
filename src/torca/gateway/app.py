"""The gateway: one ASGI app that checks a host token and forwards the Prefect API (SPEC §10.1, R9).

``/api/...`` requests and websockets need ``Authorization: Bearer <token>`` (a token of
:mod:`torca.gateway.tokens`) and go to the Prefect server; ``/metrics`` needs the
same token; ``/healthz`` needs nothing. ``POST /torca/v1/github-token`` lends a job a GitHub
token (:mod:`torca.gateway.github_token`). A missing
or wrong token gets a 401 without a body. The token and the ``Authorization`` header are never
logged; access log lines (logger ``torca.gateway``) name the host the token belongs to.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import httpx
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket

from torca.gateway import github_token, proxy, tokens
from torca.gateway.metrics_route import metrics_endpoint
from torca.store import Store

if TYPE_CHECKING:
    from torca.gateway.mcp_route import Authorize, McpEndpoint

__all__ = [
    "TOKEN_CACHE_S",
    "TokenCache",
    "bearer_token",
    "create_app",
    "store_agent_verifier",
    "store_verifier",
]

TOKEN_CACHE_S = 10.0
"""A verified token is trusted this long without asking the store again, so a revoked token
stops working within one worker poll interval."""

MCP_PATH = "/mcp"
_CACHE_ENTRIES = 1024
_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]

log = logging.getLogger("torca.gateway")


def bearer_token(headers: Headers) -> str | None:
    """The token of an ``Authorization: Bearer <token>`` header, if there is exactly one."""
    values = headers.getlist("authorization")
    if len(values) != 1:
        return None
    scheme, _, token = values[0].partition(" ")
    token = token.strip()
    return token if scheme.lower() == "bearer" and token else None


def store_verifier(store: Store) -> Callable[[str], str | None]:
    """:func:`torca.gateway.tokens.verify` against ``store``."""

    def verify(token: str) -> str | None:
        return tokens.verify(store, token)

    return verify


def store_agent_verifier(store: Store) -> Callable[[str], tokens.AgentIdentity | None]:
    """:func:`torca.gateway.tokens.verify_agent` against ``store``, for a :class:`TokenCache`."""

    def verify(token: str) -> tokens.AgentIdentity | None:
        return tokens.verify_agent(store, token)

    return verify


class TokenCache[T]:
    """Verified tokens, kept for at most ``ttl`` seconds; refused tokens are not kept.

    A host token maps to its host name, an agent token to its identity.

    Entries are keyed by a SHA-256 of the token, so the cache holds no token.
    """

    def __init__(
        self,
        verify: Callable[[str], T | None],
        *,
        ttl: float = TOKEN_CACHE_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._verify = verify
        self._ttl = ttl
        self._clock = clock
        self._entries: dict[bytes, tuple[T, float]] = {}

    async def host(self, token: str) -> T | None:
        """What ``token`` verifies to (its host), or None if it is unknown, wrong or revoked."""
        key = hashlib.sha256(token.encode("utf-8")).digest()
        now = self._clock()
        hit = self._entries.get(key)
        if hit is not None and now < hit[1]:
            return hit[0]
        self._entries.pop(key, None)
        # scrypt and SQLite block: off the event loop.
        host = await run_in_threadpool(self._verify, token)
        if host is None:
            return None
        if len(self._entries) >= _CACHE_ENTRIES:
            self._entries = {k: v for k, v in self._entries.items() if now < v[1]}
            if len(self._entries) >= _CACHE_ENTRIES:
                self._entries.clear()
        self._entries[key] = (host, now + self._ttl)
        return host


def _unauthorized() -> Response:
    return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})


def create_app(
    verify: Callable[[str], str | None],
    prefect_url: str,
    *,
    clock: Callable[[], float] = time.monotonic,
    http_timeout_s: float = proxy.HTTP_TIMEOUT_S,
    ws_idle_timeout_s: float = proxy.WS_IDLE_TIMEOUT_S,
    max_body_bytes: int = proxy.MAX_BODY_BYTES,
    metrics: Callable[[], str] | None = None,
    claims: Store | None = None,
    lender: github_token.Lender | None = None,
    mcp: Callable[[Authorize], McpEndpoint] | None = None,
    agent_verify: Callable[[str], tokens.AgentIdentity | None] | None = None,
) -> Starlette:
    """The gateway app, forwarding to ``prefect_url`` (the Prefect API URL, ending in ``/api``).

    ``verify`` maps a token to its host, or None (:func:`store_verifier` in production);
    ``clock`` times the token and metrics caches; ``metrics`` gives the text of ``/metrics``.
    With ``claims``, the store records which host took each
    job run (a host's accepted move to Pending); ``lender`` answers
    ``POST /torca/v1/github-token`` (404 without one). ``mcp`` makes the MCP endpoint at ``/mcp``
    from the agent-token check (with ``agent_verify``); without it ``/mcp`` is not served.
    """
    cache = TokenCache(verify, clock=clock)
    endpoint: McpEndpoint | None = None
    if mcp is not None:
        assert agent_verify is not None  # noqa: S101 - the two come together
        endpoint = mcp(TokenCache(agent_verify, clock=clock).host)
    clients: list[httpx.AsyncClient] = []

    @asynccontextmanager
    async def lifespan(_: Starlette) -> AsyncIterator[None]:
        client = httpx.AsyncClient(
            timeout=http_timeout_s,
            follow_redirects=False,
            trust_env=False,  # the server is local; no proxy from the environment
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )
        clients.append(client)
        try:
            if endpoint is None:
                yield
            else:
                async with endpoint.lifespan():
                    yield
        finally:
            clients.remove(client)
            await client.aclose()

    async def healthz(_: Request) -> Response:
        return PlainTextResponse("ok")

    async def authorize(request: Request) -> str | None:
        token = bearer_token(request.headers)
        return None if token is None else await cache.host(token)

    async def forward(request: Request) -> Response:
        host = await authorize(request)
        if host is None:
            log.info("%s %s 401 host=-", request.method, request.url.path)
            return _unauthorized()
        observe = None
        if claims is not None and request.method == "POST":
            length = request.headers.get("content-length")
            if length is not None and length.isdigit() and int(length) <= max_body_bytes:
                path = request.url.path
                run_id = (
                    github_token.claim_request("POST", path, await request.body())
                    if github_token.is_claim_path(path)
                    else None
                )
                if run_id is not None:
                    observe = github_token.observe_claim(claims, run_id, host)
        response = await proxy.forward_http(
            clients[0], request, prefect_url, max_body=max_body_bytes, observe=observe
        )
        log.info("%s %s %d host=%s", request.method, request.url.path, response.status_code, host)
        return response

    async def forward_ws(websocket: WebSocket) -> None:
        token = bearer_token(websocket.headers)
        host = None if token is None else await cache.host(token)
        path = websocket.url.path
        if host is None:
            log.info("WS %s 401 host=-", path)
            await proxy.deny_websocket(websocket, 401)
            return
        log.info("WS %s open host=%s", path, host)
        try:
            await proxy.forward_websocket(
                websocket,
                prefect_url,
                idle_timeout=ws_idle_timeout_s,
                max_message=max_body_bytes,
            )
        finally:
            log.info("WS %s closed host=%s", path, host)

    mcp_routes = [] if endpoint is None else [Route(MCP_PATH, endpoint)]
    return Starlette(
        routes=[
            *mcp_routes,
            Route("/healthz", healthz, methods=["GET", "HEAD"]),
            Route("/metrics", metrics_endpoint(authorize, metrics, clock=clock), methods=["GET"]),
            Route(
                github_token.PATH,
                github_token.endpoint(authorize, lender, clock=clock),
                methods=["POST"],
            ),
            Route("/api/{path:path}", forward, methods=_METHODS),
            WebSocketRoute("/api/{path:path}", forward_ws),
        ],
        lifespan=lifespan,
    )
