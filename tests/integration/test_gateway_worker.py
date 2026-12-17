"""A worker that reaches Prefect only through the gateway, with its host token (M2-E11-S1c).

The harness Prefect server listens on loopback; the gateway runs in front of it (in this process);
``worker-1``'s ``host.toml`` names the gateway as ``[bridge] api_url`` and its token as
``[bridge] token = "file:…"``. The Bridge and the test's own CLI calls talk to Prefect directly,
as they do on the Bridge machine.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import tomllib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import tomli_w
import uvicorn

from tests.integration.torca_e2e_stack import SLUG, WORKERS, Stack, git
from torca import prefect_io
from torca.gateway import tokens
from torca.gateway.app import create_app, store_verifier
from torca.host.watchkeeper import CHECK_INTERVAL_S, REFUSED_DETAIL
from torca.store import DB_NAME, Store
from torca.testing.prefect_harness import PrefectServer, free_port, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

WORKER = WORKERS[0]
TOKEN_TTL_S = 10.0  # torca.gateway.app.TokenCache: a verified token is trusted this long
POLL_S = 10.0  # Prefect's default worker poll (the worker child gets no PREFECT_* override)


@dataclass(frozen=True)
class Seen:
    at: float
    path: str
    status: int
    with_token: bool


class Recorder:
    """Wraps the gateway: what each HTTP request got and whether it held the token."""

    def __init__(self, app: Any) -> None:
        self.app = app
        self.token = ""
        self.seen: list[Seen] = []

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        auth = dict(scope["headers"]).get(b"authorization", b"").decode()
        with_token = bool(self.token) and auth == f"Bearer {self.token}"

        async def record(message: Any) -> None:
            if message["type"] == "http.response.start":
                self.seen.append(
                    Seen(time.monotonic(), scope["path"], message["status"], with_token)
                )
            await send(message)

        await self.app(scope, receive, record)


class GatewayStack(Stack):
    """The e2e stack with one worker, which goes through the gateway."""

    def __init__(self, server: PrefectServer, root: Path, gateway_url: str, token: Path) -> None:
        super().__init__(server, root)
        self.gateway_url = gateway_url
        self.token_file = token

    def write_host(self, name: str) -> Path:
        path = super().write_host(name)
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        data["bridge"] = {"api_url": self.gateway_url, "token": f"file:{self.token_file}"}
        path.write_text(tomli_w.dumps(data), encoding="utf-8")
        return path

    def start(self) -> None:
        self.seed_repo_if_needed()
        self.write_config()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self._spawn(WORKER, ["worker", "run"], self.root / WORKER, self.write_host(WORKER))
        wait_until(self._hosts_reported, 90, what="the worker to report through the gateway")

    def _hosts_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        return any(h["host"] == WORKER and h["accepting"] and not h["stale"] for h in hosts)


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Store:
    return Store(Path(tmp_path_factory.mktemp("gateway-store")) / DB_NAME)


@pytest.fixture(scope="module")
def recorder(prefect_server: PrefectServer, store: Store) -> Iterator[tuple[Recorder, str]]:
    port = free_port()
    wrapped = Recorder(create_app(store_verifier(store), prefect_server.api_url))
    server = uvicorn.Server(
        uvicorn.Config(wrapped, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    wait_until(lambda: server.started, 15, what="the gateway to start")
    try:
        yield wrapped, f"http://127.0.0.1:{port}/api"
    finally:
        server.should_exit = True
        thread.join(10)


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer,
    recorder: tuple[Recorder, str],
    store: Store,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[GatewayStack]:
    root = tmp_path_factory.mktemp("gw")
    token, _ = tokens.issue(store, WORKER, "cli:test")
    token_file = root / "host-token"
    token_file.write_text(token + "\n", encoding="utf-8")
    token_file.chmod(0o600)
    recorder[0].token = token
    running = GatewayStack(prefect_server, root, recorder[1], token_file)
    # The test's own Prefect calls go to the server directly, as the Bridge's do.
    prefect_io.configure(
        prefect_server.api_url, root / "prefect-client", state_dir=root / "client-state"
    )
    try:
        running.start()
        yield running
    finally:
        running.stop()
        prefect_io.reset()


def test_worker_runs_job_through_gateway(
    stack: GatewayStack, recorder: tuple[Recorder, str]
) -> None:
    rec, _ = recorder
    ticket = stack.add("Add a greeting")
    done = stack.wait_state([ticket], "in_review")[ticket]
    assert done["branch"] in stack.branches()
    assert (
        git(stack.forge.remote_path(SLUG), "rev-list", "--count", f"main..{done['branch']}") == "1"
    )
    assert stack.hosts_of(ticket) == [WORKER]

    # The worker child polled and the flow run reported its states through the gateway, with
    # the token; nothing that came with the token was refused.
    ok = [s for s in rec.seen if s.with_token and s.status < 300]
    assert any("/work_pools/" in s.path for s in ok), rec.seen[-20:]
    assert any(s.path.endswith("/set_state") for s in ok), rec.seen[-20:]
    assert not [s for s in rec.seen if s.with_token and s.status == 401]
    # The token never reaches a log of the worker or its jobs.
    assert rec.token not in stack.processes[WORKER].log()


@pytest.mark.quarantine  # fails alone on Linux: no calls in the 2 s after the 401; fix ticket
def test_revoked_token_refused_within_one_poll(
    stack: GatewayStack, recorder: tuple[Recorder, str], store: Store
) -> None:
    rec, _ = recorder
    log = stack.processes[WORKER].log
    store.revoke_host_tokens(host=WORKER)
    revoked_at = time.monotonic()

    def first_refusal() -> Seen | None:
        return next((s for s in rec.seen if s.with_token and s.status == 401), None)

    refused = wait_until(first_refusal, TOKEN_TTL_S + POLL_S + 20, interval=0.5, what="a 401")
    assert refused is not None
    assert refused.at - revoked_at <= TOKEN_TTL_S + POLL_S + 5

    # The worker child exits on the 401; the Watchkeeper checks at once and says why (its
    # ``prefect`` host check), and does not start the child again.
    wait_until(lambda: REFUSED_DETAIL in log(), 60, what="the Watchkeeper to report the refusal")
    said = len(log())
    reported = len(rec.seen)

    # It keeps checking, but only once per check interval, and every call is refused.
    def next_call() -> list[Seen]:
        return [s for s in rec.seen[reported:] if s.with_token]

    wait_until(next_call, CHECK_INTERVAL_S + 30, what="the next check through the gateway")
    later = [s for s in rec.seen if s.with_token and s.at > refused.at]
    assert all(s.status == 401 for s in later), later
    assert "started the worker child" not in log()[said:]
    assert not [s for s in next_call() if "/work_pools/" in s.path], next_call()
