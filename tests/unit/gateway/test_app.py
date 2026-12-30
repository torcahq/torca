"""The gateway app: token check, HTTP and websocket forwarding, limits, logs.

The upstream is a small fake Prefect API served by uvicorn on a free loopback port, so the
gateway's real httpx and websockets clients are what is tested.
"""

import asyncio
import json
import logging
import threading
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.testclient import TestClient, WebSocketDenialResponse
from starlette.websockets import WebSocket, WebSocketDisconnect

from torca.gateway import tokens
from torca.gateway.app import TOKEN_CACHE_S, create_app, store_verifier
from torca.store import DB_NAME, Store

# --------------------------------------------------------------------------------- fake upstream


async def _seen(request: Request) -> Response:
    body = await request.body()
    return JSONResponse(
        {
            "method": request.method,
            "path": request.url.path,
            "query": request.url.query,
            "headers": dict(request.headers),
            "body": body.decode("utf-8", "replace"),
        },
        headers={"X-Upstream": "yes", "Set-Cookie": "a=1"},
    )


async def _stream(_: Request) -> Response:
    async def chunks() -> AsyncIterator[bytes]:
        for i in range(3):
            yield f"chunk{i}\n".encode()
            await asyncio.sleep(0.01)

    return StreamingResponse(chunks(), media_type="text/plain")


async def _slow(_: Request) -> Response:
    await asyncio.sleep(2)
    return Response("late")


async def _echo_ws(websocket: WebSocket) -> None:
    await websocket.accept(subprotocol="prefect" if websocket.scope["subprotocols"] else None)
    await websocket.send_json({"headers": dict(websocket.headers), "query": websocket.url.query})
    try:
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                return
            if message.get("text") == "bye":
                await websocket.close(code=4001)
                return
            if message.get("text") is not None:
                await websocket.send_text("echo:" + message["text"])
            else:
                await websocket.send_bytes(b"echo:" + message["bytes"])
    except WebSocketDisconnect:
        return


async def _silent_ws(websocket: WebSocket) -> None:
    await websocket.accept()
    try:
        while (await websocket.receive())["type"] != "websocket.disconnect":
            pass
    except WebSocketDisconnect:
        return


UPSTREAM = Starlette(
    routes=[
        Route("/api/stream", _stream),
        Route("/api/slow", _slow),
        Route("/api/{path:path}", _seen, methods=["GET", "POST", "PUT", "PATCH", "DELETE"]),
        WebSocketRoute("/api/silent", _silent_ws),
        WebSocketRoute("/api/{path:path}", _echo_ws),
    ]
)


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    config = uvicorn.Config(
        UPSTREAM, host="127.0.0.1", port=0, log_level="warning", timeout_graceful_shutdown=1
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "fake upstream did not start"
        time.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}/api"
    server.should_exit = True
    thread.join(5)


# ------------------------------------------------------------------------------------- gateway


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME, clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))


@pytest.fixture
def token(store: Store) -> str:
    return tokens.issue(store, "worker-1", "cli:octo-maintainer")[0]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(store: Store, upstream_url: str, clock: Clock) -> Iterator[TestClient]:
    app = create_app(store_verifier(store), upstream_url, clock=clock)
    with TestClient(app) as test_client:
        yield test_client


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_token_required(client: TestClient, token: str) -> None:
    for headers in (
        {},
        {"Authorization": "Bearer torca_h_wrong"},
        {"Authorization": "Bearer " + token[:-1] + ("A" if token[-1] != "A" else "B")},
        {"Authorization": f"Basic {token}"},
        {"Authorization": "Bearer"},
    ):
        response = client.get("/api/flow_runs", headers=headers)
        assert response.status_code == 401, headers
        assert response.content == b""
    assert client.get("/api/flow_runs", headers=_auth(token)).status_code == 200
    assert client.get("/api/flow_runs", headers={"authorization": f"bearer {token}"}).is_success
    assert client.get("/elsewhere", headers=_auth(token)).status_code == 404


def test_revoked_token_refused_within_10s(
    client: TestClient, store: Store, token: str, clock: Clock
) -> None:
    assert client.get("/api/flow_runs", headers=_auth(token)).status_code == 200
    store.revoke_host_tokens(host="worker-1")
    # Still trusted from the cache, for at most TOKEN_CACHE_S seconds.
    clock.now += TOKEN_CACHE_S - 1
    assert client.get("/api/flow_runs", headers=_auth(token)).status_code == 200
    clock.now += 1
    assert client.get("/api/flow_runs", headers=_auth(token)).status_code == 401
    with pytest.raises(WebSocketDenialResponse) as denied:
        client.websocket_connect("/api/events/in", headers=_auth(token)).__enter__()
    assert denied.value.status_code == 401


def test_agent_token_refused_on_api_and_host_token_refused_for_agent(
    client: TestClient, store: Store, token: str, clock: Clock
) -> None:
    from torca.gateway.app import TokenCache, store_agent_verifier

    agent, _ = tokens.issue_agent(store, "planner", ["api"], "cli:octo-maintainer")
    assert client.get("/api/flow_runs", headers=_auth(agent)).status_code == 401
    assert client.get("/metrics", headers=_auth(agent)).status_code == 401
    with pytest.raises(WebSocketDenialResponse):
        client.websocket_connect("/api/events/in", headers=_auth(agent)).__enter__()

    cache = TokenCache(store_agent_verifier(store), clock=clock)
    assert asyncio.run(cache.host(token)) is None  # a host token is not an agent token
    found = asyncio.run(cache.host(agent))
    assert found is not None
    assert (found.name, found.repos) == ("planner", ("api",))
    # Revoked: still trusted from the cache for TOKEN_CACHE_S seconds, then refused.
    store.revoke_agent_tokens(name="planner")
    clock.now += TOKEN_CACHE_S - 1
    assert asyncio.run(cache.host(agent)) is not None
    clock.now += 1
    assert asyncio.run(cache.host(agent)) is None


def test_forward_get_post_stream(client: TestClient, token: str) -> None:
    got = client.get("/api/flows/a%2Fb?limit=5&x=%20", headers=_auth(token))
    assert got.status_code == 200
    seen = got.json()
    assert (seen["method"], seen["path"], seen["query"]) == (
        "GET",
        "/api/flows/a/b",
        "limit=5&x=%20",
    )
    assert got.headers["x-upstream"] == "yes"
    assert got.headers.get_list("set-cookie") == ["a=1"]

    payload = {"flows": {"name": {"any_": ["x"]}}}
    posted = client.post("/api/flow_runs/filter", json=payload, headers=_auth(token))
    assert posted.status_code == 200
    assert json.loads(posted.json()["body"]) == payload
    assert posted.json()["method"] == "POST"

    def chunks() -> Iterator[bytes]:
        yield b"part1-"
        yield b"part2"

    chunked = client.put("/api/blocks/1", content=chunks(), headers=_auth(token))
    assert chunked.json()["body"] == "part1-part2"

    with client.stream("GET", "/api/stream", headers=_auth(token)) as streamed:
        assert streamed.status_code == 200
        assert list(streamed.iter_lines()) == ["chunk0", "chunk1", "chunk2"]


def test_authorization_not_forwarded(client: TestClient, token: str) -> None:
    headers = {
        **_auth(token),
        "Connection": "keep-alive, X-Drop-Me",
        "X-Drop-Me": "1",
        "Proxy-Authorization": "Basic secret",
        "X-Kept": "1",
    }
    seen = client.get("/api/flow_runs", headers=headers).json()["headers"]
    assert "authorization" not in seen
    assert "proxy-authorization" not in seen
    assert "x-drop-me" not in seen
    assert seen["x-kept"] == "1"
    assert token not in json.dumps(seen)


def test_websocket_forwarding(client: TestClient, token: str) -> None:
    with client.websocket_connect(
        "/api/events/in?since=1", headers=_auth(token), subprotocols=["prefect"]
    ) as ws:
        assert ws.accepted_subprotocol == "prefect"
        hello = ws.receive_json()
        assert "authorization" not in hello["headers"]
        assert token not in json.dumps(hello)
        assert hello["query"] == "since=1"
        ws.send_text('{"type": "auth", "token": null}')
        assert ws.receive_text() == 'echo:{"type": "auth", "token": null}'
        ws.send_bytes(b"\x00\x01")
        assert ws.receive_bytes() == b"echo:\x00\x01"
        ws.send_text("bye")
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_text()
        assert closed.value.code == 4001

    for path in ("/api/events/out", "/api/logs/out", "/api/some/other"):
        with client.websocket_connect(path, headers=_auth(token)) as ws:
            assert ws.receive_json()["headers"]
            ws.send_text("x")
            assert ws.receive_text() == "echo:x"

    with pytest.raises(WebSocketDenialResponse) as denied:
        client.websocket_connect("/api/events/out").__enter__()
    assert denied.value.status_code == 401


def test_websocket_idle_timeout(store: Store, upstream_url: str, token: str) -> None:
    app = create_app(store_verifier(store), upstream_url, ws_idle_timeout_s=0.3)
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/silent", headers=_auth(token)) as ws,
        pytest.raises(WebSocketDisconnect) as closed,
    ):
        ws.receive_text()
    assert closed.value.code == 1001


def test_limits(store: Store, upstream_url: str, token: str) -> None:
    app = create_app(store_verifier(store), upstream_url, http_timeout_s=0.3, max_body_bytes=100)
    with TestClient(app) as client:
        assert client.post("/api/x", content=b"a" * 100, headers=_auth(token)).status_code == 200
        too_big = client.post("/api/x", content=b"a" * 101, headers=_auth(token))
        assert (too_big.status_code, too_big.content) == (413, b"")

        def chunks() -> Iterator[bytes]:
            for _ in range(5):
                yield b"a" * 30

        assert client.post("/api/x", content=chunks(), headers=_auth(token)).status_code == 413
        assert client.get("/api/slow", headers=_auth(token)).status_code == 504


def test_upstream_down(store: Store, token: str) -> None:
    app = create_app(store_verifier(store), "http://127.0.0.1:9/api")
    with TestClient(app) as client:
        assert client.get("/api/flow_runs", headers=_auth(token)).status_code == 502
        with pytest.raises(WebSocketDenialResponse) as denied:
            client.websocket_connect("/api/events/in", headers=_auth(token)).__enter__()
        assert denied.value.status_code == 502


def test_no_token_in_logs(
    client: TestClient,
    token: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Other tests may have changed the ``torca`` loggers: catch ours directly.
    gateway_logger = logging.getLogger("torca.gateway")
    monkeypatch.setattr(gateway_logger, "disabled", False)
    monkeypatch.setattr(gateway_logger, "propagate", False)  # caplog's handler is added below
    monkeypatch.setattr(gateway_logger, "handlers", [caplog.handler])
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="torca.gateway")
    client.get("/api/flow_runs", headers=_auth(token))
    client.get("/api/flow_runs", headers={"Authorization": "Bearer torca_h_notarealtoken"})
    client.post("/api/flow_runs/filter", json={}, headers=_auth(token))
    with client.websocket_connect("/api/events/in", headers=_auth(token)) as ws:
        ws.receive_json()
    text = caplog.text + "".join(repr(r.args) for r in caplog.records)
    assert token not in text
    assert token[len(tokens.TOKEN_PREFIX) :] not in text
    assert "torca_h_notarealtoken" not in text
    assert "Bearer" not in text
    gateway = [r.getMessage() for r in caplog.records if r.name == "torca.gateway"]
    assert "GET /api/flow_runs 200 host=worker-1" in gateway
    assert "GET /api/flow_runs 401 host=-" in gateway
    assert "WS /api/events/in open host=worker-1" in gateway


def test_healthz_no_auth(client: TestClient) -> None:
    response = client.get("/healthz")
    assert (response.status_code, response.text) == (200, "ok")
    assert client.get("/api/health").status_code == 401
