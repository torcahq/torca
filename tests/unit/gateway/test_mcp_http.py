"""``/mcp`` of the gateway, with the SDK's HTTP client against a running server (MCP-HTTP)."""

import json
import logging
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import anyio
import httpx
import httpx2
import pytest
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp
from typer.testing import CliRunner

from torca.cli.main import app as cli
from torca.gateway import tokens
from torca.gateway.app import bearer_token, create_app, store_agent_verifier, store_verifier
from torca.gateway.mcp_route import build_endpoint
from torca.mcp import server
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why", "What to build", "Tests"]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""

BODY = "## Why\n\nSECRET-BODY-TEXT\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


@pytest.fixture(autouse=True)
def bridge(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG)
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return Store.in_data_dir(str(tmp_path / "data"))


def document(*repos: str) -> str:
    return json.dumps(
        {
            "schema": "torca.tickets/1",
            "tickets": [
                {"ref": f"t-{r}", "title": f"Do {r}", "project": r, "body": BODY} for r in repos
            ],
        }
    )


@contextmanager
def serve(app: ASGIApp) -> Iterator[str]:
    """Run ``app`` with uvicorn on a free port; the base URL."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    config = uvicorn.Config(app, log_config=None, access_log=False, lifespan="on")
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=lambda: srv.run(sockets=[sock]), daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not srv.started:
        assert time.monotonic() < deadline, "server did not start"
        time.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    finally:
        srv.should_exit = True
        thread.join(10)
        sock.close()


async def _pong(_: Request) -> Response:
    return PlainTextResponse("pong")


@contextmanager
def gateway(
    store: Store, *, mcp: bool = True, clock: Callable[[], float] | None = None, **kw: Any
) -> Iterator[str]:
    upstream = Starlette(routes=[Route("/api/ping", _pong)])
    with serve(upstream) as up:
        extra: dict[str, Any] = {} if clock is None else {"clock": clock}
        gw = create_app(
            store_verifier(store),
            up + "/api",
            mcp=(lambda authorize: build_endpoint(None, authorize, bearer_token, **kw))
            if mcp
            else None,
            agent_verify=store_agent_verifier(store) if mcp else None,
            **extra,
        )
        with serve(gw) as url:
            yield url


def mcp_client(url: str, token: str) -> Client:
    http = httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"})
    return Client(streamable_http_client(url + "/mcp", http_client=http))


def agent(store: Store, name: str, *repos: str) -> str:
    return tokens.issue_agent(store, name, repos or ["api", "web"], "test")[0]


def test_list_validate_add_and_read_back(bridge: Store) -> None:
    token = agent(bridge, "planner")

    async def main(url: str) -> None:
        async with mcp_client(url, token) as client:
            names = {t.name for t in (await client.list_tools()).tools}
            assert {"tickets_validate", "tickets_add", "ticket_show", "changes_since"} <= names
            ok = await client.call_tool("tickets_validate", {"story_file": document("api")})
            assert ok.structured_content["valid"] is True
            assert bridge.list_tickets() == []
            added = await client.call_tool("tickets_add", {"story_file": document("api", "web")})
            assert not added.is_error, added.content
            data = added.structured_content
            assert data["added"] is True
            assert data["state"] == "held"
            assert data["created"] == 2
            shown = await client.call_tool("ticket_show", {"ticket_id": data["tickets"]["t-api"]})
            assert shown.structured_content["state"] == "held"
            assert shown.structured_content["title"] == "Do api"

    with gateway(bridge) as url:
        anyio.run(main, url)
    rows = bridge.list_tickets()
    assert {r.state for r in rows} == {ItemState.HELD}
    assert {r.created_by for r in rows} == {"mcp:planner"}


def post(url: str, token: str | None = None, **headers: str) -> httpx.Response:
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return httpx.post(
        url + "/mcp",
        content=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
        headers={"Content-Type": "application/json", "Accept": "application/json", **headers},
    )


def test_missing_wrong_revoked_and_host_tokens_get_401_without_a_body(bridge: Store) -> None:
    good = agent(bridge, "planner")
    revoked = agent(bridge, "old")
    bridge.revoke_agent_tokens(name="old")
    host = tokens.issue(bridge, "worker-1", "test")[0]
    with gateway(bridge) as url:
        for token in (None, good[:-1] + "x", revoked, host, "nonsense"):
            reply = post(url, token)
            assert (reply.status_code, reply.content) == (401, b"")
        assert post(url, good).status_code != 401
        # a session header, or an earlier good request, replaces nothing
        reply = post(url, None, **{"Mcp-Session-Id": "abc"})
        assert (reply.status_code, reply.content) == (401, b"")
        assert httpx.get(url + "/mcp").status_code == 401


def test_a_token_revoked_while_the_gateway_runs_stops_within_the_cache_time(
    bridge: Store,
) -> None:
    now = [0.0]
    token = agent(bridge, "planner")
    with gateway(bridge, clock=lambda: now[0]) as url:
        assert post(url, token).status_code != 401
        bridge.revoke_agent_tokens(name="planner")
        now[0] += 11
        assert post(url, token).status_code == 401


def test_a_foreign_origin_is_refused_and_the_gateways_own_is_not(bridge: Store) -> None:
    token = agent(bridge, "planner")
    with gateway(bridge, origins=["https://console.example.org"]) as url:
        host = url.removeprefix("http://")
        for origin in ("https://evil.example", "null", f"http://{host}.evil.example"):
            assert post(url, token, Origin=origin).status_code == 403
        assert post(url, token, Origin=f"http://{host}").status_code == 200
        assert post(url, token, Origin="https://console.example.org").status_code == 200
        assert post(url, token).status_code == 200  # no Origin: not a browser


def test_a_body_over_the_limit_is_refused(bridge: Store) -> None:
    token = agent(bridge, "planner")
    with gateway(bridge) as url:
        reply = httpx.post(
            url + "/mcp",
            content=b"x" * 2_000_000,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        )
        assert reply.status_code == 413


def test_a_limited_token_adds_nothing_from_a_file_with_another_repository(bridge: Store) -> None:
    token = agent(bridge, "web-only", "web")

    async def main(url: str) -> None:
        async with mcp_client(url, token) as client:
            for tool in ("tickets_validate", "tickets_add"):
                reply = await client.call_tool(tool, {"story_file": document("web", "api")})
                data = reply.structured_content
                assert data.get("valid", data.get("added")) is False
                (error,) = data["errors"]
                assert error["ref"] == "t-api"
                assert "--repo" in error["message"]
            assert bridge.list_tickets() == []
            ok = await client.call_tool("tickets_add", {"story_file": document("web")})
            assert ok.structured_content["created"] == 1
            # reading is not limited
            found = await client.call_tool("tickets_find", {"repo": "api"})
            assert found.structured_content["total"] == 0

    with gateway(bridge) as url:
        anyio.run(main, url)
    assert len(bridge.list_tickets()) == 1


def test_twenty_waits_do_not_hold_up_other_paths(bridge: Store) -> None:
    names = [agent(bridge, f"p{i}") for i in range(4)]
    done: list[str] = []

    async def wait(url: str, token: str, results: list[bool]) -> None:
        async with mcp_client(url, token) as client:
            reply = await client.call_tool("changes_since", {"wait_s": 3})
            results.append(bool(reply.is_error))
            done.append("x")

    async def main(url: str) -> None:
        results: list[bool] = []
        async with anyio.create_task_group() as tg:
            for token in names:
                for _ in range(5):
                    tg.start_soon(wait, url, token, results)
            await anyio.sleep(1.5)
            assert not done  # all 20 are still waiting
            async with httpx2.AsyncClient() as http:
                for path in ("/healthz", "/api/ping"):
                    started = time.monotonic()
                    reply = await http.get(url + path, headers={"Authorization": "Bearer x"})
                    assert time.monotonic() - started < 0.5
                    assert reply.status_code in (200, 401)
                host = tokens.issue(bridge, "worker-1", "test")[0]
                started = time.monotonic()
                reply = await http.get(
                    url + "/api/ping", headers={"Authorization": f"Bearer {host}"}
                )
                assert (reply.status_code, reply.text) == (200, "pong")
                assert time.monotonic() - started < 0.5
        assert results == [False] * 20

    with gateway(bridge) as url:
        anyio.run(main, url)


def test_one_token_cannot_hold_more_than_its_share_of_waits(bridge: Store) -> None:
    token = agent(bridge, "greedy")

    async def wait(url: str, results: list[bool]) -> None:
        async with mcp_client(url, token) as client:
            reply = await client.call_tool("changes_since", {"wait_s": 2})
            results.append(bool(reply.is_error))

    async def main(url: str) -> None:
        results: list[bool] = []
        async with anyio.create_task_group() as tg:
            for _ in range(7):
                tg.start_soon(wait, url, results)
        assert results.count(True) == 2  # 5 may wait, the other 2 are told what to do
        async with mcp_client(url, token) as client:  # and the slots come back
            assert not (await client.call_tool("changes_since", {"wait_s": 1})).is_error

    with gateway(bridge) as url:
        anyio.run(main, url)


def test_mcp_off_serves_nothing_at_mcp_and_the_rest_works(bridge: Store) -> None:
    token = agent(bridge, "planner")
    with gateway(bridge, mcp=False) as url:
        assert post(url, token).status_code == 404
        assert httpx.get(url + "/healthz").text == "ok"
        host = tokens.issue(bridge, "worker-1", "test")[0]
        assert httpx.get(url + "/api/ping", headers={"Authorization": f"Bearer {host}"}).text == (
            "pong"
        )


def test_gateway_run_without_the_extra_says_so_and_does_not_serve(
    bridge: Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / "config" / "torca.toml"
    config.write_text(CONFIG + "\n[gateway]\nmcp = true\n")
    seen: list[dict[str, Any]] = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: seen.append(kw))
    created: list[dict[str, Any]] = []
    from torca.gateway import app as gateway_app

    real = gateway_app.create_app

    def spy(*args: Any, **kw: Any) -> Any:
        created.append(kw)
        return real(*args, **kw)

    monkeypatch.setattr(gateway_app, "create_app", spy)

    runner = CliRunner()
    result = runner.invoke(cli, ["gateway", "run"])
    assert result.exit_code == 0, result.output
    assert "/mcp is not served" not in result.output
    assert created[-1]["mcp"] is not None

    def missing() -> Any:
        raise server.SdkMissing("no")

    monkeypatch.setattr(server, "_sdk", missing)
    result = runner.invoke(cli, ["gateway", "run"])
    assert result.exit_code == 0, result.output
    assert "`mcp` extra" in result.output
    assert "/mcp is not served" in result.output
    assert created[-1]["mcp"] is None
    assert created[-1]["agent_verify"] is None
    assert len(seen) == 2


def test_the_access_log_names_the_token_and_nothing_else(
    bridge: Store, caplog: pytest.LogCaptureFixture
) -> None:
    token = agent(bridge, "planner")

    async def main(url: str) -> None:
        async with mcp_client(url, token) as client:
            await client.call_tool("tickets_add", {"story_file": document("api")})

    caplog.set_level(logging.INFO, logger="torca.gateway")
    with gateway(bridge) as url:
        anyio.run(main, url)
        post(url, "torca_a_" + "z" * 43)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "MCP POST /mcp 200 agent=planner" in text
    assert "MCP POST /mcp 401 agent=-" in text
    for secret in (token, token[8:], "z" * 43, "SECRET-BODY-TEXT", "Do api", "tickets_add"):
        assert secret not in text


def test_setup_line_for_http_keeps_the_token_out() -> None:
    result = CliRunner().invoke(cli, ["mcp", "setup-line", "--url", "https://bridge.example.org"])
    assert result.exit_code == 0, result.output
    assert result.output.strip() == (
        "claude mcp add --transport http torca https://bridge.example.org/mcp "
        "--header 'Authorization: Bearer ${TORCA_MCP_TOKEN}'"
    )
    other = CliRunner().invoke(
        cli, ["mcp", "setup-line", "--url", "http://10.0.0.5:4220/mcp", "--token-env", "MY_TOKEN"]
    )
    assert "http://10.0.0.5:4220/mcp --header 'Authorization: Bearer ${MY_TOKEN}'" in other.output


@pytest.mark.parametrize(
    "args",
    [
        ["--url", "ftp://bridge.example.org"],
        ["--url", "https://user:pw@bridge.example.org/mcp"],
        ["--url", "https://bridge.example.org/mcp?token=abc"],
        ["--url", "https://bridge.example.org", "--token-env", "A B; rm"],
        ["--url", "https://bridge.example.org", "--on", "bridge"],
    ],
)
def test_setup_line_for_http_refuses_what_cannot_work(args: list[str]) -> None:
    result = CliRunner().invoke(cli, ["mcp", "setup-line", *args])
    assert result.exit_code == 2
    assert "error:" in result.output
