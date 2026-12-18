"""The gateway in front of a real Prefect server: a worker-side client reads through it.

Also records what the pinned Prefect client sends (``docs/gateway.md``): ``PREFECT_API_KEY``
becomes ``Authorization: Bearer`` on HTTP, but not on websockets to a self-hosted server.
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import uvicorn
from prefect import flow
from prefect.client.orchestration import get_client
from prefect.exceptions import PrefectHTTPStatusError
from prefect.settings import (
    PREFECT_API_KEY,
    PREFECT_API_URL,
    PREFECT_CLIENT_CUSTOM_HEADERS,
    temporary_settings,
)
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from torca.gateway import tokens
from torca.gateway.app import create_app, store_verifier
from torca.store import DB_NAME, Store
from torca.testing.prefect_harness import PrefectServer, free_port, scaled


@flow(name="gateway-probe")
def _probe() -> None:
    """Never run: only registered so that a flow run exists."""


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Store:
    return Store(Path(tmp_path_factory.mktemp("gateway")) / DB_NAME)


@pytest.fixture(scope="module")
def gateway_url(prefect_server: PrefectServer, store: Store) -> Iterator[str]:
    port = free_port()
    app = create_app(store_verifier(store), prefect_server.api_url)
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + scaled(15)
    while not server.started:
        assert time.monotonic() < deadline, "gateway did not start"
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}/api"
    server.should_exit = True
    thread.join(10)


def test_worker_client_reads_flow_runs(
    prefect_server: PrefectServer, gateway_url: str, store: Store
) -> None:
    with get_client(sync_client=True) as direct:  # the Bridge side, straight to the server
        run = direct.create_flow_run(_probe)
    token, _ = tokens.issue(store, "worker-1", "cli:octo-maintainer")

    with (
        temporary_settings(updates={PREFECT_API_URL: gateway_url, PREFECT_API_KEY: token}),
        get_client(sync_client=True) as worker,
    ):
        assert run.id in {r.id for r in worker.read_flow_runs()}
        assert worker.read_flow_run(run.id).name == run.name

    with (
        temporary_settings(
            updates={PREFECT_API_URL: gateway_url, PREFECT_API_KEY: "torca_h_" + "x" * 43}
        ),
        get_client(sync_client=True) as stranger,
        pytest.raises(PrefectHTTPStatusError) as refused,
    ):
        stranger.read_flow_runs()
    assert refused.value.response.status_code == 401


async def _subscribe(url: str, headers: dict[str, str]) -> dict[str, object]:
    async with connect(url, additional_headers=headers, subprotocols=["prefect"]) as ws:  # type: ignore[list-item]
        await ws.send(json.dumps({"type": "auth", "token": None}))
        answer: dict[str, object] = json.loads(await asyncio.wait_for(ws.recv(), 30))
        return answer


def test_websocket_through_gateway(gateway_url: str, store: Store) -> None:
    token, _ = tokens.issue(store, "worker-2", "cli:octo-maintainer")
    url = gateway_url.replace("http://", "ws://") + "/events/out"
    answer = asyncio.run(_subscribe(url, {"Authorization": f"Bearer {token}"}))
    assert answer["type"] == "auth_success"
    with pytest.raises(InvalidStatus) as refused:
        asyncio.run(_subscribe(url, {}))
    assert refused.value.response.status_code == 401


def test_prefect_websocket_clients_need_custom_header(gateway_url: str, store: Store) -> None:
    """With only PREFECT_API_KEY, Prefect's events client sends no token on its websocket."""
    from prefect.events.clients import PrefectEventsClient

    token, _ = tokens.issue(store, "worker-3", "cli:octo-maintainer")

    async def emit() -> None:
        async with PrefectEventsClient(api_url=gateway_url, reconnection_attempts=0):
            pass

    with (
        temporary_settings(updates={PREFECT_API_KEY: token}),
        pytest.raises(InvalidStatus) as refused,
    ):
        asyncio.run(emit())
    assert refused.value.response.status_code == 401
    headers = {"Authorization": f"Bearer {token}"}
    with temporary_settings(
        updates={PREFECT_API_KEY: token, PREFECT_CLIENT_CUSTOM_HEADERS: headers}
    ):
        asyncio.run(emit())
