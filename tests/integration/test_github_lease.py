"""GH-LEASE end to end: a worker borrows GitHub tokens through the real gateway app.

A real Prefect server holds the job's run; the worker moves it to Pending and Running through the
gateway with its host token, as a Prefect worker does, and the gateway records that this host took
it. The Bridge's GitHub App talks to the GitHub API emulator; nothing reaches the network.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
import uvicorn
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from prefect import flow
from prefect.client.orchestration import get_client
from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL, temporary_settings
from prefect.states import Completed, Pending, Running

from tests.support.github_api import GithubEmulator
from torca import prefect_io
from torca.config.schema import PublisherConfig, TorcaConfig
from torca.gateway import tokens
from torca.gateway.app import create_app, store_verifier
from torca.gateway.github_token import Lender
from torca.plugins import PublisherError
from torca.publishers.bridge_tokens import BridgeTokens
from torca.publishers.github_app import (
    CONTEXT_PERMISSIONS,
    PROJECT_PERMISSIONS,
    AppNotInstalled,
    GithubApp,
)
from torca.store import DB_NAME, Store
from torca.testing.prefect_harness import PrefectServer, free_port, scaled

APP_ID = 4242
JOB = "torca:a1b2:tickets:42:r1"
REPO = "https://github.com/example-org/web.git"
DOCS = "https://github.com/example-org/docs"
UNINSTALLED_REPO = "https://github.com/example-org/secret"


@flow(name="job")
def _job(spec: dict[str, Any]) -> None:
    """Never run: only registered so that a run of the ``job`` flow can exist."""


@pytest.fixture(scope="module")
def github(
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[GithubEmulator, Path, respx.MockRouter]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    key_file = Path(tmp_path_factory.mktemp("app")) / "app.pem"
    key_file.write_text(pem)
    key_file.chmod(0o600)
    router = respx.MockRouter(assert_all_called=False)
    emulator = GithubEmulator(router)
    for slug in ("example-org/web", "example-org/docs", "example-org/secret"):
        emulator.add_repo(slug, private=True)
    emulator.add_app(APP_ID, pem)
    emulator.install_app(APP_ID, "example-org", ["web", "docs"])
    return emulator, key_file, router


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer,
    github: tuple[GithubEmulator, Path, respx.MockRouter],
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[str, Store, dict[str, str]]]:
    _, key_file, router = github
    root = Path(tmp_path_factory.mktemp("lease"))
    store = Store(root / DB_NAME)
    config = TorcaConfig.model_validate(
        {
            "publishers": {
                "gh": {
                    "type": "github",
                    "auth": "app",
                    "app_id": APP_ID,
                    "private_key": f"file:{key_file}",
                }
            },
            "projects": {
                "web": {
                    "repo": REPO,
                    "publisher": "gh",
                    "context_repos": [
                        {"url": DOCS, "dest": "ctx/docs"},
                        {"url": UNINSTALLED_REPO, "dest": "ctx/secret"},
                    ],
                }
            },
        }
    )
    transport = httpx.MockTransport(router.handler)  # GitHub: the emulator only
    app = GithubApp(
        app_id=APP_ID, private_key=f"file:{key_file}", client=httpx.Client(transport=transport)
    )

    def app_for(_publisher: PublisherConfig) -> GithubApp:
        return app

    lender = Lender(config, store, find_run=prefect_io.find_job_run, app_for=app_for)
    gateway = create_app(store_verifier(store), prefect_server.api_url, claims=store, lender=lender)
    port = free_port()
    server = uvicorn.Server(
        uvicorn.Config(gateway, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + scaled(15)
    while not server.started:
        assert time.monotonic() < deadline, "gateway did not start"
        time.sleep(0.05)
    # The Bridge's own Prefect calls go to the server directly.
    prefect_io.configure(prefect_server.api_url, root / "prefect-client", state_dir=root / "state")
    hosts = {name: tokens.issue(store, name, "cli:test")[0] for name in ("worker-1", "worker-2")}
    try:
        yield f"http://127.0.0.1:{port}", store, hosts
    finally:
        prefect_io.reset()
        server.should_exit = True
        thread.join(10)


def _bridge_submits(api_url: str, store: Store, job: str = JOB) -> str:
    """What intake does: the run, keyed by the job key, and the project in the store."""
    with get_client(sync_client=True) as direct:
        flow_id = direct.create_flow(_job)
    created = httpx.post(
        f"{api_url}/flow_runs/",
        json={
            "flow_id": str(flow_id),
            "name": "web:42:r1",
            "idempotency_key": job,
            "parameters": {"spec": {}},
            "state": {"type": "SCHEDULED", "name": "Scheduled"},
        },
        timeout=30,
    )
    created.raise_for_status()
    store.append_event(
        "item.claimed", job_key=job, dedup_key=f"intake.claim:{job}", data={"project": "web"}
    )
    return str(created.json()["id"])


def _worker_moves(gateway: str, token: str, run_id: str, state: Any) -> None:
    with (
        temporary_settings(updates={PREFECT_API_URL: f"{gateway}/api", PREFECT_API_KEY: token}),
        get_client(sync_client=True) as worker,
    ):
        worker.set_flow_run_state(run_id, state)


def test_worker_borrows_tokens_only_for_its_own_running_job(
    prefect_server: PrefectServer,
    stack: tuple[str, Store, dict[str, str]],
    github: tuple[GithubEmulator, Path, respx.MockRouter],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="torca.gateway")
    gateway, store, hosts = stack
    emulator = github[0]
    run_id = _bridge_submits(prefect_server.api_url, store)

    def lease(host: str) -> BridgeTokens:
        return BridgeTokens(gateway, hosts[host], JOB, sleep=lambda _s: None)

    # Before any host took the run, nobody gets a token.
    with pytest.raises(PublisherError, match="403"):
        lease("worker-1").token(REPO)

    # worker-1 takes the run through the gateway, as its Prefect worker and flow engine do.
    _worker_moves(gateway, hosts["worker-1"], run_id, Pending())
    _worker_moves(gateway, hosts["worker-1"], run_id, Running())
    assert store.run_claim(run_id) == "worker-1"

    mine = lease("worker-1")
    write = mine.token(REPO).get_secret_value()
    read = mine.token(DOCS).get_secret_value()
    assert write.startswith("ghs_")
    assert read.startswith("ghs_")
    assert write != read
    asked = [
        json.loads(r.body) if isinstance(r.body, str) else r.body
        for r in emulator.requests
        if r.path.endswith("/access_tokens")
    ]
    assert asked == [
        {"repositories": ["web"], "permissions": dict(PROJECT_PERMISSIONS)},
        {"repositories": ["docs"], "permissions": dict(CONTEXT_PERMISSIONS)},
    ]

    # Another host, a foreign repository, a context repo the app cannot reach.
    with pytest.raises(PublisherError, match="403"):
        lease("worker-2").token(REPO)
    with pytest.raises(PublisherError, match="403"):
        mine.token("https://github.com/example-org/other")
    with pytest.raises(AppNotInstalled, match="installations/new"):
        mine.token(UNINSTALLED_REPO)

    # Every lend is logged with job, host, repository and access; never the token.
    assert f"lent job={JOB} host=worker-1 repo=example-org/web access=write" in caplog.text
    assert f"lent job={JOB} host=worker-1 repo=example-org/docs access=read" in caplog.text
    assert "refused" in caplog.text
    assert write not in caplog.text
    assert read not in caplog.text

    # The job finishes: no more tokens, even for its own host.
    with get_client(sync_client=True) as direct:
        direct.set_flow_run_state(run_id, Completed(), force=True)
    with pytest.raises(PublisherError, match="403"):
        lease("worker-1").token(REPO)


def test_a_run_taken_outside_the_gateway_cannot_be_claimed_while_it_runs(
    prefect_server: PrefectServer,
    stack: tuple[str, Store, dict[str, str]],
) -> None:
    gateway, store, hosts = stack
    job = JOB + "0"
    run_id = _bridge_submits(prefect_server.api_url, store, job)
    # A worker that talks to Prefect directly takes and starts the run; the gateway sees nothing.
    with get_client(sync_client=True) as direct:
        direct.set_flow_run_state(run_id, Pending())
        direct.set_flow_run_state(run_id, Running())

    # Prefect accepts another move to Running, refuses one to Pending; neither is a claim.
    _worker_moves(gateway, hosts["worker-2"], run_id, Running())
    _worker_moves(gateway, hosts["worker-2"], run_id, Pending())
    assert store.run_claim(run_id) is None
    with pytest.raises(PublisherError, match="403"):
        BridgeTokens(gateway, hosts["worker-2"], job, sleep=lambda _s: None).token(REPO)
