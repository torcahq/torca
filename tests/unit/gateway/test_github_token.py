"""GH-LEASE on the Bridge: who may borrow a GitHub token, the endpoint, and claim records."""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.testclient import TestClient

from torca import merger_store
from torca.config.schema import PublisherConfig, TorcaConfig
from torca.config.secrets import SecretValue
from torca.gateway import github_token
from torca.gateway.app import create_app
from torca.gateway.github_token import Lender, Refused, claim_request, repo_id
from torca.merger_model import LaneState, MergerEventType, RunKind, RunState
from torca.merger_store import MergerEvent
from torca.plugins import PublisherError
from torca.prefect_io import PrefectUnavailable, RunInfo, StateInfo, StateType
from torca.publishers.github_app import CONTEXT_PERMISSIONS, PROJECT_PERMISSIONS, AppNotInstalled
from torca.store import DB_NAME, Store

JOB = "torca:a1b2:tickets:42:r1"
RUN_ID = "0b6b2f4e-1111-4222-8333-944455556666"
REPO = "https://github.com/example-org/web.git"
CONTEXT = "https://github.com/example-org/docs"
LENT = "ghs_FAKE_lent_" + "A" * 24
EXPIRES = datetime(2030, 1, 1, 12, tzinfo=UTC).timestamp()


def config(merger: dict[str, Any] | None = None, **publisher: Any) -> TorcaConfig:
    gh = {"type": "github", "auth": "app", "app_id": 7, "private_key": "file:/k.pem", **publisher}
    return TorcaConfig.model_validate(
        {
            "publishers": {
                "gh": gh,
                "tok": {"type": "github", "token": "env:GH_TOKEN"},
                "merging": {"type": "github", "auth": "app", "app_id": 8, "private_key": "file:/m"},
            },
            "projects": {
                "web": {
                    "repo": REPO,
                    "publisher": "gh",
                    "context_repos": [
                        {"url": CONTEXT, "dest": "ctx/docs"},
                        {"url": "https://git.example.org/team/notes.git", "dest": "ctx/notes"},
                    ],
                    **({"merger": merger} if merger else {}),
                },
                "api": {"repo": "https://github.com/example-org/api", "publisher": "tok"},
            },
        }
    )


class FakeApp:
    """Stands in for :class:`GithubApp`: records what was lent."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.lent: list[tuple[str, str, dict[str, str]]] = []

    def lend(
        self, owner: str, repo: str, permissions: Mapping[str, str]
    ) -> tuple[SecretValue, float]:
        if self.error is not None:
            raise self.error
        self.lent.append((owner, repo, dict(permissions)))
        return SecretValue(LENT, "test"), EXPIRES


def run_info(state: StateType | None = StateType.RUNNING, run_id: str = RUN_ID) -> RunInfo:
    return RunInfo(
        id=run_id,
        name="web:42:r1",
        state=None if state is None else StateInfo(type=state, name=state.value.title()),
        idempotency_key=JOB,
    )


@pytest.fixture
def store(tmp_path: Path) -> Store:
    store = Store(tmp_path / DB_NAME)
    store.append_event(
        "item.claimed", job_key=JOB, dedup_key=f"intake.claim:{JOB}", data={"project": "web"}
    )
    store.claim_run(RUN_ID, "worker-1")
    return store


def lender(
    store: Store,
    *,
    run: RunInfo | Callable[[str], RunInfo | None] | None = None,
    app: FakeApp | None = None,
    cfg: TorcaConfig | None = None,
) -> tuple[Lender, FakeApp]:
    fake = app or FakeApp()
    find: Callable[[str], RunInfo | None]
    if callable(run):
        find = run
    else:
        found = run_info() if run is None else run

        def find(key: str) -> RunInfo | None:
            return found if key == JOB else None

    def app_for(_publisher: PublisherConfig) -> Any:
        return fake

    return Lender(cfg or config(), store, find_run=find, app_for=app_for), fake


# ---------------------------------------------------------------------------------- the rules


def test_project_repo_gets_contents_and_pull_requests_write(store: Store) -> None:
    lend, app = lender(store)
    lent = lend.lend("worker-1", JOB, REPO)
    assert (lent.token, lent.repo, lent.access) == (LENT, "example-org/web", "write")
    assert app.lent == [("example-org", "web", dict(PROJECT_PERMISSIONS))]
    assert "workflows" not in PROJECT_PERMISSIONS
    assert PROJECT_PERMISSIONS["contents"] == PROJECT_PERMISSIONS["pull_requests"] == "write"


@pytest.mark.parametrize("url", [CONTEXT, "https://github.com/Example-Org/Docs.git"])
def test_context_repo_gets_contents_read_only(store: Store, url: str) -> None:
    lend, app = lender(store)
    lent = lend.lend("worker-1", JOB, url)
    assert lent.access == "read"
    assert app.lent == [("example-org", "docs", {"contents": "read", "metadata": "read"})]
    assert app.lent[0][2] == dict(CONTEXT_PERMISSIONS)


def test_a_test_run_of_the_merger_may_only_read(tmp_path: Path) -> None:
    """No claimed item: the project comes from the run's row, the publisher is the merger's."""
    store = Store(tmp_path / DB_NAME)
    now = datetime.now(UTC)
    lane = merger_store.Lane(project="web", state=LaneState.UNTESTED, head_sha="a" * 40)
    merger_store.save_lane(store, lane, MergerEvent(MergerEventType.SEEN, "lane", subject="lane"))
    run = merger_store.Run(
        project="web",
        kind=RunKind.HEAD,
        sha="a" * 40,
        state=RunState.QUEUED,
        queued_at=now,
        job_key=JOB,
    )
    run = merger_store.save_run(store, run, MergerEvent(MergerEventType.RUN_QUEUED, JOB)).row
    store.claim_run(RUN_ID, "worker-1")
    lend, app = lender(store)
    assert lend.lend("worker-1", JOB, REPO).access == "read"
    assert app.lent == [("example-org", "web", dict(CONTEXT_PERMISSIONS))]
    with pytest.raises(Refused, match="another host"):
        lend.lend("worker-2", JOB, REPO)
    done = replace(run, state=RunState.LOST)
    merger_store.save_run(store, done, MergerEvent(MergerEventType.RUN_FINISHED, JOB))
    with pytest.raises(Refused, match="finished"):
        lend.lend("worker-1", JOB, REPO)


def test_wrong_host_is_refused(store: Store) -> None:
    lend, app = lender(store)
    with pytest.raises(Refused, match="another host"):
        lend.lend("worker-2", JOB, REPO)
    assert app.lent == []


def test_run_no_host_was_seen_taking_is_refused(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    store.append_event("item.claimed", job_key=JOB, data={"project": "web"})
    lend, _ = lender(store)
    with pytest.raises(Refused, match="no host was seen"):
        lend.lend("worker-1", JOB, REPO)


@pytest.mark.parametrize(
    "state",
    [
        StateType.COMPLETED,
        StateType.FAILED,
        StateType.CRASHED,
        StateType.CANCELLED,
        StateType.SCHEDULED,
        None,
    ],
)
def test_finished_or_not_started_job_is_refused(store: Store, state: StateType | None) -> None:
    lend, app = lender(store, run=run_info(state))
    with pytest.raises(Refused, match="the run is"):
        lend.lend("worker-1", JOB, REPO)
    assert app.lent == []


def test_job_the_bridge_recorded_as_finished_is_refused(store: Store) -> None:
    store.append_event("job.finished", job_key=JOB, data={})
    lend, _ = lender(store)  # even while Prefect still says Running
    with pytest.raises(Refused, match="finished"):
        lend.lend("worker-1", JOB, REPO)


def test_job_without_a_run_is_refused(store: Store) -> None:
    lend, _ = lender(store, run=lambda _key: None)
    with pytest.raises(Refused, match="no run"):
        lend.lend("worker-1", JOB, REPO)


@pytest.mark.parametrize(
    "url",
    [
        "https://github.com/example-org/api",  # another project's repository
        "https://github.com/someone/else.git",
        "https://git.example.org/team/notes.git",  # a context repo, but not on the app's GitHub
        "https://github.com/example-org",
        "not a url",
    ],
)
def test_foreign_repository_is_refused(store: Store, url: str) -> None:
    lend, app = lender(store)
    with pytest.raises(Refused):
        lend.lend("worker-1", JOB, url)
    assert app.lent == []


def test_job_of_unknown_key_is_refused(store: Store) -> None:
    lend, _ = lender(store)
    with pytest.raises(Refused, match="no project"):
        lend.lend("worker-1", "torca:a1b2:tickets:43:r1", REPO)


def test_project_comes_from_the_store_not_the_run(store: Store, tmp_path: Path) -> None:
    """A host that rewrites its run's parameters cannot move the job to another project."""
    other = Store(tmp_path / "other.db")
    other.append_event("item.claimed", job_key=JOB, data={"project": "api"})
    other.claim_run(RUN_ID, "worker-1")
    lend, _ = lender(other)
    with pytest.raises(Refused):
        lend.lend("worker-1", JOB, REPO)  # api's publisher is a token one, web's repo is foreign


def test_token_publisher_project_is_refused(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    store.append_event("item.claimed", job_key=JOB, data={"project": "api"})
    store.claim_run(RUN_ID, "worker-1")
    lend, _ = lender(store)
    with pytest.raises(Refused, match="not a GitHub App"):
        lend.lend("worker-1", JOB, "https://github.com/example-org/api")


def test_enterprise_app_lends_only_on_its_server(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    store.append_event("item.claimed", job_key=JOB, data={"project": "web"})
    store.claim_run(RUN_ID, "worker-1")
    lend, _ = lender(store, cfg=config(api_url="https://ghe.example.org/api/v3"))
    with pytest.raises(Refused, match="app's GitHub"):
        lend.lend("worker-1", JOB, REPO)


def test_repo_id() -> None:
    assert repo_id("https://github.com/Org/Repo.git/") == ("github.com", "org", "repo")
    assert repo_id("git@github.com:org/repo.git") == ("github.com", "org", "repo")
    assert repo_id("https://github.com/org/repo/extra") is None
    assert repo_id("") is None


# ------------------------------------------------------------------------------------- claims


def test_first_host_keeps_the_claim(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    assert store.claim_run("r1", "worker-1") == "worker-1"
    assert store.claim_run("r1", "worker-2") == "worker-1"
    assert store.run_claim("r1") == "worker-1"
    assert store.run_claim("r2") is None


def test_claim_request_reads_pending_only() -> None:
    path = f"/api/flow_runs/{RUN_ID}/set_state"

    def body(kind: str, force: object = False) -> bytes:
        return json.dumps({"state": {"type": kind}, "force": force}).encode()

    assert claim_request("POST", path, body("PENDING")) == RUN_ID
    assert claim_request("POST", path, body("RUNNING")) is None
    assert claim_request("POST", path, body("COMPLETED")) is None
    assert claim_request("POST", path, b'{"state": {"type": "PENDING"}}') == RUN_ID
    for forced in (True, 1, "true", "1", "yes", "on", "t", None, 0, "false"):
        assert claim_request("POST", path, body("PENDING", force=forced)) is None, forced
    assert claim_request("GET", path, body("PENDING")) is None
    assert claim_request("POST", "/api/flow_runs/x/set_state", body("PENDING")) is None
    assert claim_request("POST", path, b"{not json") is None
    assert github_token.is_claim_path(path)
    assert not github_token.is_claim_path(f"/api/task_runs/{RUN_ID}/set_state")


# ------------------------------------------------------------------------- through the gateway


TOKENS = {"torca_h_one": "worker-1", "torca_h_two": "worker-2"}


class Upstream:
    """A fake Prefect API: answers ``set_state`` with ``status`` and records nothing else."""

    def __init__(self) -> None:
        self.status = "ACCEPT"
        self.gzip = False

    def app(self) -> Starlette:
        async def set_state(request: Request) -> Response:
            asked = json.loads(await request.body())["state"]["type"]
            data = {"status": self.status, "state": {"type": asked}, "details": {}}
            raw = json.dumps(data).encode()
            if self.gzip:
                return Response(
                    gzip.compress(raw),
                    status_code=201,
                    headers={"content-encoding": "gzip", "content-type": "application/json"},
                )
            return JSONResponse(data, status_code=201 if self.status == "ACCEPT" else 200)

        route = Route("/api/flow_runs/{id}/set_state", set_state, methods=["POST"])
        return Starlette(routes=[route])


@pytest.fixture
def upstream() -> Upstream:
    return Upstream()


def gateway(
    store: Store, upstream: Upstream, lend: Lender | None, monkeypatch: pytest.MonkeyPatch
) -> TestClient:
    import httpx

    real = httpx.AsyncClient

    def patched(**kwargs: Any) -> httpx.AsyncClient:
        return real(transport=httpx.ASGITransport(app=upstream.app()), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", patched)
    app = create_app(TOKENS.get, "http://prefect.invalid/api", claims=store, lender=lend)
    return TestClient(app)


def auth(bearer: str = "torca_h_one") -> dict[str, str]:
    return {"Authorization": f"Bearer {bearer}"}


@pytest.mark.parametrize("gzipped", [False, True])
def test_gateway_records_the_host_whose_claim_prefect_accepted(
    tmp_path: Path, upstream: Upstream, monkeypatch: pytest.MonkeyPatch, gzipped: bool
) -> None:
    upstream.gzip = gzipped
    store = Store(tmp_path / DB_NAME)
    path = f"/api/flow_runs/{RUN_ID}/set_state"
    with gateway(store, upstream, None, monkeypatch) as client:
        answer = client.post(path, json={"state": {"type": "PENDING"}}, headers=auth())
        assert answer.status_code == 201
        assert store.run_claim(RUN_ID) == "worker-1"
        # A second host's move later does not take the run over.
        client.post(path, json={"state": {"type": "PENDING"}}, headers=auth("torca_h_two"))
    assert store.run_claim(RUN_ID) == "worker-1"


def test_claim_is_recorded_before_the_worker_has_the_answer(
    tmp_path: Path, upstream: Upstream, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client hangs up once it has the whole body, which cancels what is left of the answer."""
    store = Store(tmp_path / DB_NAME)
    app = gateway(store, upstream, None, monkeypatch).app
    body = json.dumps({"state": {"type": "PENDING"}}).encode()
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": f"/api/flow_runs/{RUN_ID}/set_state",
        "raw_path": f"/api/flow_runs/{RUN_ID}/set_state".encode(),
        "query_string": b"",
        "headers": [
            (b"authorization", b"Bearer torca_h_one"),
            (b"content-length", str(len(body)).encode()),
        ],
    }
    seen: list[str | None] = []

    async def call() -> None:
        gone = asyncio.Event()
        asked = False

        async def receive() -> dict[str, Any]:
            nonlocal asked
            if not asked:
                asked = True
                return {"type": "http.request", "body": body, "more_body": False}
            await gone.wait()
            return {"type": "http.disconnect"}

        async def send(message: Any) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                seen.append(store.run_claim(RUN_ID))
                gone.set()
                await asyncio.sleep(0)

        async with app.router.lifespan_context(app):  # type: ignore[attr-defined]
            await app(scope, receive, send)

    asyncio.run(call())
    assert seen == ["worker-1"]
    assert store.run_claim(RUN_ID) == "worker-1"


def test_gateway_ignores_rejected_claims(
    tmp_path: Path, upstream: Upstream, monkeypatch: pytest.MonkeyPatch
) -> None:
    upstream.status = "ABORT"
    store = Store(tmp_path / DB_NAME)
    with gateway(store, upstream, None, monkeypatch) as client:
        client.post(
            f"/api/flow_runs/{RUN_ID}/set_state",
            json={"state": {"type": "PENDING"}},
            headers=auth(),
        )
    assert store.run_claim(RUN_ID) is None


def _ask(client: TestClient, bearer: str = "torca_h_one", **body: Any) -> Any:
    data = {"job_key": JOB, "repo": REPO, **body}
    return client.post(github_token.PATH, json=data, headers=auth(bearer))


def test_endpoint_lends_and_logs_without_the_token(
    store: Store, upstream: Upstream, monkeypatch: pytest.MonkeyPatch, caplog: Any
) -> None:
    caplog.set_level(logging.INFO, logger="torca.gateway")
    lend, _ = lender(store)
    with gateway(store, upstream, lend, monkeypatch) as client:
        answer = _ask(client)
    assert answer.status_code == 200
    assert answer.headers["cache-control"] == "no-store"
    data = answer.json()
    assert data["token"] == LENT
    assert data["access"] == "write"
    assert data["repo"] == "example-org/web"
    assert datetime.fromisoformat(data["expires_at"]).timestamp() == EXPIRES
    assert f"lent job={JOB} host=worker-1 repo=example-org/web access=write" in caplog.text
    assert LENT not in caplog.text


@pytest.mark.parametrize(
    ("token", "body"),
    [
        ("torca_h_two", {}),  # wrong host
        ("torca_h_one", {"repo": "https://github.com/someone/else"}),  # foreign repository
        ("torca_h_one", {"job_key": "torca:a1b2:tickets:43:r1"}),  # unknown job
    ],
)
def test_endpoint_refusals_all_look_the_same(
    store: Store,
    upstream: Upstream,
    monkeypatch: pytest.MonkeyPatch,
    caplog: Any,
    token: str,
    body: dict[str, str],
) -> None:
    caplog.set_level(logging.INFO, logger="torca.gateway")
    lend, _ = lender(store)
    with gateway(store, upstream, lend, monkeypatch) as client:
        answer = _ask(client, token, **body)
    assert answer.status_code == 403
    assert answer.json() == {"error": "forbidden"}
    assert "github-token refused" in caplog.text  # the reason stays on the Bridge


def test_endpoint_without_token_or_lender(
    store: Store, upstream: Upstream, monkeypatch: pytest.MonkeyPatch
) -> None:
    with gateway(store, upstream, None, monkeypatch) as client:
        assert client.post(github_token.PATH, json={}).status_code == 401
        assert _ask(client, "torca_h_nope").status_code == 401
        assert _ask(client).status_code == 404


@pytest.mark.parametrize(
    "body", [b"{", b"[]", b'{"job_key": "x"}', b'{"job_key": 1, "repo": "r"}', b"x" * 5000]
)
def test_endpoint_bad_body(
    store: Store, upstream: Upstream, monkeypatch: pytest.MonkeyPatch, body: bytes
) -> None:
    lend, _ = lender(store)
    with gateway(store, upstream, lend, monkeypatch) as client:
        answer = client.post(github_token.PATH, content=body, headers=auth())
    assert answer.status_code == 400


@pytest.mark.parametrize(
    ("error", "status", "word"),
    [
        (AppNotInstalled("example-org/web", "https://github.com/apps/t/installations/new"), 409,
         "app_not_installed"),
        (PublisherError("GitHub is unreachable: ConnectError"), 502, "github_unavailable"),
        (PrefectUnavailable("down"), 503, "bridge_unavailable"),
    ],
)  # fmt: skip
def test_endpoint_errors(
    store: Store,
    upstream: Upstream,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    status: int,
    word: str,
) -> None:
    if isinstance(error, PrefectUnavailable):

        def down(_key: str) -> RunInfo | None:
            raise error

        lend, _ = lender(store, run=down)
    else:
        lend, _ = lender(store, app=FakeApp(error))
    with gateway(store, upstream, lend, monkeypatch) as client:
        answer = _ask(client)
    assert answer.status_code == status
    assert answer.json()["error"] == word
    if status == 409:
        assert answer.json()["install_url"].endswith("/installations/new")


def test_endpoint_rate_limit_per_host(
    store: Store, upstream: Upstream, monkeypatch: pytest.MonkeyPatch
) -> None:
    lend, _ = lender(store)
    real = github_token.endpoint

    def limited(*args: Any, **kwargs: Any) -> Any:
        return real(*args, **{**kwargs, "per_minute": 3})

    monkeypatch.setattr(github_token, "endpoint", limited)
    with gateway(store, upstream, lend, monkeypatch) as client:
        codes = [_ask(client).status_code for _ in range(4)]
        other = _ask(client, "torca_h_two").status_code
    assert codes == [200, 200, 200, 429]
    assert other == 403  # another host has its own budget (and is not entitled)


def test_a_test_run_borrows_from_the_project_not_from_the_merger_publisher(tmp_path: Path) -> None:
    """``[projects.web.merger] publisher`` is for merging: a test run of the merger reads with
    the project's own app, as its jobs do."""
    cfg = config(merger={"publisher": "merging"})
    store = Store(tmp_path / DB_NAME)
    store.append_event(
        "item.claimed", job_key=JOB, dedup_key=f"intake.claim:{JOB}", data={"project": "web"}
    )
    store.claim_run(RUN_ID, "worker-1")
    used: list[int | None] = []
    fake = FakeApp()

    def app_for(publisher: PublisherConfig) -> Any:
        used.append(publisher.app_id)
        return fake

    def find(key: str) -> RunInfo | None:
        return run_info() if key == JOB else None

    lend = Lender(cfg, store, find_run=find, app_for=app_for)
    assert lend.lend("worker-1", JOB, REPO).access == "write"
    assert used == [7]

    test_job = "torca:merger:web:head:1"
    lane = merger_store.Lane(project="web", state=LaneState.UNTESTED, head_sha="a" * 40)
    merger_store.save_lane(store, lane, MergerEvent(MergerEventType.SEEN, "lane", subject="lane"))
    run = merger_store.Run(
        project="web",
        kind=RunKind.HEAD,
        sha="a" * 40,
        state=RunState.QUEUED,
        queued_at=datetime.now(UTC),
        job_key=test_job,
    )
    merger_store.save_run(store, run, MergerEvent(MergerEventType.RUN_QUEUED, test_job))
    other = "1b6b2f4e-1111-4222-8333-944455556666"
    store.claim_run(other, "worker-1")
    lend = Lender(
        cfg,
        store,
        find_run=lambda key: run_info(run_id=other) if key == test_job else None,
        app_for=app_for,
    )
    assert lend.lend("worker-1", test_job, REPO).access == "read"
    assert used == [7, 7]
