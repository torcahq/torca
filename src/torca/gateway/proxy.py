"""Forward one request or one websocket to the Prefect server (SPEC §10.1, ``docs/gateway.md``).

Nothing here looks at or logs the ``Authorization`` header: :mod:`torca.gateway.app` checks it,
and :func:`request_headers` drops it before anything goes upstream.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import Any

import httpx
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse
from starlette.websockets import WebSocket, WebSocketDisconnect
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus
from websockets.typing import Subprotocol

__all__ = [
    "HOP_BY_HOP",
    "HTTP_TIMEOUT_S",
    "MAX_BODY_BYTES",
    "OBSERVED_BYTES",
    "WS_IDLE_TIMEOUT_S",
    "BodyTooLarge",
    "Observer",
    "deny_websocket",
    "forward_http",
    "forward_websocket",
    "request_headers",
    "response_headers",
    "websocket_url",
]

MAX_BODY_BYTES = 10 * 1024 * 1024
"""A request body (or one websocket message) may be this big."""
HTTP_TIMEOUT_S = 60.0
"""How long the gateway waits for the Prefect server: to connect, and between two reads."""
WS_IDLE_TIMEOUT_S = 300.0
"""A websocket with no message either way for this long is closed."""

HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)
"""Headers of one connection (RFC 9110 §7.6.1), never forwarded."""

# Never sent upstream: the caller's token, and what httpx and websockets set themselves.
_REQUEST_DROP = frozenset({"authorization", "host"})
_WEBSOCKET_DROP = frozenset(
    {
        "sec-websocket-key",
        "sec-websocket-version",
        "sec-websocket-extensions",
        "sec-websocket-protocol",
        "sec-websocket-accept",
        "user-agent",
        "content-length",
    }
)
# What the websocket upgrade answer may not carry on (RFC 6455 §7.4.1: a reserved code).
_ABNORMAL = {1005, 1006, 1015}


class BodyTooLarge(Exception):
    """The request body is larger than :data:`MAX_BODY_BYTES`."""


def _filtered(headers: Iterable[tuple[str, str]], drop: frozenset[str]) -> list[tuple[str, str]]:
    pairs = list(headers)
    named = {
        name.strip().lower()
        for key, value in pairs
        if key.lower() == "connection"
        for name in value.split(",")
    }
    skip = HOP_BY_HOP | drop | named
    return [(key, value) for key, value in pairs if key.lower() not in skip]


def request_headers(headers: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    """A caller's headers as sent to the Prefect server: no hop-by-hop, no ``Authorization``."""
    return _filtered(headers, _REQUEST_DROP)


def response_headers(headers: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    """What of the Prefect server's answer headers goes back to the caller."""
    return _filtered(headers, frozenset())


async def _limited(stream: AsyncIterator[bytes], limit: int) -> AsyncIterator[bytes]:
    seen = 0
    async for chunk in stream:
        seen += len(chunk)
        if seen > limit:
            raise BodyTooLarge
        if chunk:
            yield chunk


def _upstream_path(scope: Mapping[str, Any]) -> str:
    """The request's path as sent (still percent-encoded), with its query string."""
    raw = scope.get("raw_path") or scope["path"].encode("utf-8")
    path: str = raw.decode("latin-1")
    query: bytes = scope.get("query_string", b"")
    return f"{path}?{query.decode('latin-1')}" if query else path


def _target(base: str, scope: Mapping[str, Any]) -> str:
    """``base`` (the Prefect API URL, ending in ``/api``) joined with an ``/api/...`` path."""
    return base.rstrip("/") + _upstream_path(scope).removeprefix("/api")


Observer = Callable[[int, Mapping[str, str], bytes], Awaitable[None]]
"""Called with the answer's status, headers and body before the client gets any of it. Not called
for a body over :data:`OBSERVED_BYTES`."""

OBSERVED_BYTES = 1024 * 1024


async def forward_http(
    client: httpx.AsyncClient,
    request: Request,
    api_url: str,
    *,
    max_body: int = MAX_BODY_BYTES,
    observe: Observer | None = None,
) -> Response:
    """Send ``request`` to ``api_url`` and stream the answer back.

    413 for a body over ``max_body``, 504 when the server does not answer in time, 502 when it
    cannot be reached; none of them has a body. With ``observe``, the answer is read and handed to
    it before the client gets any of it (the claim records of :mod:`torca.gateway.github_token`):
    a client hangs up once it has the body, and that cancels whatever is left to do here.
    """
    length = request.headers.get("content-length")
    if length is not None and (not length.isdigit() or int(length) > max_body):
        return Response(status_code=413)
    has_body = length not in (None, "0") or "transfer-encoding" in request.headers
    upstream_request = client.build_request(
        request.method,
        _target(api_url, request.scope),
        headers=request_headers(request.headers.items()),
        content=_limited(request.stream(), max_body) if has_body else None,
    )
    try:
        upstream = await client.send(upstream_request, stream=True)
    except BodyTooLarge:
        return Response(status_code=413)
    except httpx.TimeoutException:
        return Response(status_code=504)
    except httpx.TransportError:
        return Response(status_code=502)

    chunks = upstream.aiter_raw()
    read: list[bytes] = []
    if observe is not None:
        size = 0
        try:
            async for chunk in chunks:
                read.append(chunk)
                size += len(chunk)
                if size > OBSERVED_BYTES:
                    break
            else:
                await observe(upstream.status_code, upstream.headers, b"".join(read))
        except httpx.TimeoutException:
            await upstream.aclose()
            return Response(status_code=504)
        except httpx.TransportError:
            await upstream.aclose()
            return Response(status_code=502)
        except BaseException:
            await upstream.aclose()
            raise

    async def body() -> AsyncIterator[bytes]:
        try:
            for chunk in read:
                yield chunk
            async for chunk in chunks:
                yield chunk
        finally:
            await upstream.aclose()

    response = StreamingResponse(
        body(), status_code=upstream.status_code, background=BackgroundTask(upstream.aclose)
    )
    response.raw_headers = [
        (key.encode("latin-1"), value.encode("latin-1"))
        for key, value in response_headers(
            (k.decode("latin-1"), v.decode("latin-1")) for k, v in upstream.headers.raw
        )
    ]
    return response


def websocket_url(api_url: str, scope: Mapping[str, Any]) -> str:
    """The Prefect server's websocket URL for a ``/api/...`` websocket ``scope``."""
    target = _target(api_url, scope)
    if target.startswith("https://"):
        return "wss://" + target.removeprefix("https://")
    return "ws://" + target.removeprefix("http://")


async def deny_websocket(websocket: WebSocket, status: int) -> None:
    """Refuse a websocket before it is accepted: an HTTP ``status`` when the server can send one."""
    if "websocket.http.response" in websocket.scope.get("extensions", {}):
        await websocket.send_denial_response(Response(status_code=status))
    else:
        await websocket.close(code=1008)


async def _client_to_upstream(
    websocket: WebSocket, upstream: ClientConnection, touch: Callable[[], None]
) -> None:
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            return
        touch()
        if message.get("text") is not None:
            await upstream.send(message["text"])
        elif message.get("bytes") is not None:
            await upstream.send(message["bytes"])


async def _upstream_to_client(
    websocket: WebSocket, upstream: ClientConnection, touch: Callable[[], None]
) -> None:
    with contextlib.suppress(ConnectionClosed):
        async for data in upstream:
            touch()
            if isinstance(data, str):
                await websocket.send_text(data)
            else:
                await websocket.send_bytes(data)


async def _idle(last: list[float], timeout: float, clock: Callable[[], float]) -> None:
    while (left := last[0] + timeout - clock()) > 0:
        await asyncio.sleep(left)


async def forward_websocket(
    websocket: WebSocket,
    api_url: str,
    *,
    idle_timeout: float = WS_IDLE_TIMEOUT_S,
    max_message: int = MAX_BODY_BYTES,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Connect to the Prefect server, accept ``websocket`` and pass messages both ways.

    The upstream connection is opened first, so the caller gets the server's subprotocol, or a
    502 when the server refuses or cannot be reached. Either side closing closes the other; so
    does ``idle_timeout`` without a message (close code 1001).
    """
    headers = _filtered(websocket.headers.items(), _REQUEST_DROP | _WEBSOCKET_DROP)
    offered = [Subprotocol(p) for p in websocket.scope.get("subprotocols", [])]
    agent = websocket.headers.get("user-agent")
    extra: dict[str, Any] = {} if agent is None else {"user_agent_header": agent}
    try:
        upstream = await connect(
            websocket_url(api_url, websocket.scope),
            additional_headers=headers,
            subprotocols=offered or None,
            **extra,
            open_timeout=HTTP_TIMEOUT_S,
            max_size=max_message,
            proxy=None,
        )
    except (InvalidStatus, InvalidHandshake, OSError, TimeoutError) as error:
        status = error.response.status_code if isinstance(error, InvalidStatus) else 502
        await deny_websocket(websocket, status if 400 <= status < 500 else 502)
        return
    try:
        await websocket.accept(subprotocol=upstream.subprotocol)
        last = [clock()]

        def touch() -> None:
            last[0] = clock()

        tasks = [
            asyncio.ensure_future(_client_to_upstream(websocket, upstream, touch)),
            asyncio.ensure_future(_upstream_to_client(websocket, upstream, touch)),
            asyncio.ensure_future(_idle(last, idle_timeout, clock)),
        ]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        if tasks[2] in done:
            code = 1001
        else:
            code = upstream.close_code or 1000
            code = 1000 if code in _ABNORMAL else code
        with contextlib.suppress(RuntimeError, WebSocketDisconnect, OSError):
            await websocket.close(code=code)
    finally:
        await upstream.close()
