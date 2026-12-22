"""PUBLISH-RATE-LIMIT: a forge that cannot serve now delays the publish, it does not fail the job.

The job runs for real (fake runner, real git, real verify) against a local bare repository; the
GitHub REST API is mocked with respx. A fake clock: no test really waits.
"""

import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from tests.unit.core.test_job_publish import Ports, _git, make_spec, run
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import RepoRef
from torca.core.job import (
    PUBLISH_BACKOFF_S,
    PUBLISH_JITTER_S,
    PUBLISH_WAIT_MAX_S,
    JobFenced,
    RunnerSetup,
    default_runner_factory,
)
from torca.host.workspace import TransientGitError, Workspace
from torca.model import JobPhase, Outcome
from torca.plugins import RunContext, RunnerRequest, RunnerResult
from torca.publishers.github import GithubPublisher
from torca.testing.fake_publisher import FakePublisher

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

SLUG = "example-org/web"
API = "https://api.github.com"
PULLS = f"{API}/repos/acme/web/pulls"
LABELS = f"{API}/repos/acme/web/issues/7/labels"
PR_URL = "https://github.com/acme/web/pull/7"
WALL = 1_800_000_000.0
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
VERIFY = "echo verified-ok"
JITTER_MAX = PUBLISH_JITTER_S[1]


class Clock:
    """A monotonic clock that moves only when the job sleeps; ``on_sleep`` runs after each."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []
        self.on_sleep: Callable[[], None] = lambda: None

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        self.on_sleep()

    @property
    def slept(self) -> float:
        return sum(self.sleeps)


class Gh(GithubPublisher):
    """The real GitHub publisher; its repository on the API is acme/web wherever git pushes."""

    @staticmethod
    def _owner_repo(repo: RepoRef) -> tuple[str, str]:
        return "acme", "web"


class CountingRunner:
    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.runs = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        self.runs += 1
        return self.inner.run(req, ctx)


@pytest.fixture
def forge(tmp_path: Path) -> FakePublisher:
    """A bare repository with ``main`` that the job clones from and pushes to."""
    pub = FakePublisher(tmp_path / "forge")
    pub.create_repo(SLUG)
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "push", "-q", pub.remote_url(SLUG), "main")
    return pub


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "user-home"
    home.mkdir()
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "HOME": str(home)}


@pytest.fixture
def pushes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The commit of every real ``git push`` the job made."""
    done: list[str] = []
    real = Workspace.push

    def push(self: Workspace, *args: Any, **kw: Any) -> str:
        commit = real(self, *args, **kw)
        done.append(commit)
        return commit

    monkeypatch.setattr(Workspace, "push", push)
    return done


class Job:
    """One job run with the real GitHub publisher and a fake clock."""

    def __init__(self, tmp_path: Path, forge: FakePublisher, env: dict[str, str]) -> None:
        self.tmp_path, self.forge, self.env = tmp_path, forge, env
        self.clock = Clock()
        self.runner: CountingRunner | None = None
        secret = tmp_path / "token"
        secret.write_text(TOKEN + "\n")
        secret.chmod(0o600)
        self.publisher = Gh(token=f"file:{secret}", clock=lambda: WALL)
        self.count = tmp_path / "verify-count"
        self.spec = make_spec(forge, verify={"commands": [f"{VERIFY}; echo x >> {self.count}"]})

    def factory(self, setup: RunnerSetup) -> object:
        self.runner = CountingRunner(default_runner_factory(setup))
        return self.runner

    def run(self, ports: Ports | None = None) -> JobResult:
        self.ports = ports or Ports()
        return run(
            self.spec,
            self.ports,
            self.publisher,
            self.tmp_path,
            self.env,
            runner_factory=self.factory,
            sleep=self.clock.sleep,
            clock=self.clock,
        )

    @property
    def verify_runs(self) -> int:
        return len(self.count.read_text().splitlines()) if self.count.exists() else 0


@pytest.fixture
def job(tmp_path: Path, forge: FakePublisher, env: dict[str, str]) -> Job:
    return Job(tmp_path, forge, env)


def used_up(reset_in: float = 600) -> httpx.Response:
    return httpx.Response(
        403,
        headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": str(int(WALL + reset_in))},
        json={"message": "API rate limit exceeded for user ID 1."},
    )


def created() -> httpx.Response:
    return httpx.Response(201, json={"number": 7, "html_url": PR_URL})


def mock_api(
    lists: list[httpx.Response] | None = None, posts: list[httpx.Response] | None = None
) -> tuple[respx.Route, respx.Route]:
    """GET /pulls answers ``lists`` in order (then an empty list); POST /pulls answers ``posts``
    (then 201)."""
    queue_get = list(lists or [])
    queue_post = list(posts or [])
    get = respx.get(PULLS).mock(
        side_effect=lambda _r: queue_get.pop(0) if queue_get else httpx.Response(200, json=[])
    )
    post = respx.post(PULLS).mock(
        side_effect=lambda _r: queue_post.pop(0) if queue_post else created()
    )
    respx.post(LABELS).mock(return_value=httpx.Response(200, json=[]))
    return get, post


def assert_published_once(
    job: Job, result: JobResult, pushes: list[str], post: respx.Route
) -> None:
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.pr_url == PR_URL
    assert job.runner is not None
    assert job.runner.runs == 1
    assert job.verify_runs == 1
    assert result.verify.ran
    assert result.verify.passed
    assert pushes == [result.commit]
    assert sum(1 for c in post.calls if c.response.status_code == 201) == 1
    assert job.ports.phases.count(JobPhase.PUBLISHING) == 1
    assert [r.outcome for r in job.ports.reports] == [Outcome.SUCCESS]


# ------------------------------------------------------------------------------------------ tests


@respx.mock
def test_used_up_limit_waits_for_the_reset_then_publishes(job: Job, pushes: list[str]) -> None:
    # The incident: the lookup right after the push hit the used-up limit.
    get, post = mock_api(lists=[used_up(600)])
    result = job.run()

    assert_published_once(job, result, pushes, post)
    assert 600 + PUBLISH_JITTER_S[0] <= job.clock.slept <= 600 + JITTER_MAX
    assert get.call_count == 3  # the 403, the lookup tried again, the pull request's lookup


@respx.mock
def test_limit_before_the_push_waits_and_pushes_once(
    job: Job, pushes: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[int] = []
    pushing = Workspace.push  # the counting one

    def flaky(self: Workspace, *args: Any, **kw: Any) -> str:
        calls.append(1)
        if len(calls) == 1:
            raise TransientGitError("git push failed (network): Could not resolve host")
        return pushing(self, *args, **kw)

    monkeypatch.setattr(Workspace, "push", flaky)
    _, post = mock_api()
    result = job.run()

    assert_published_once(job, result, pushes, post)
    assert job.clock.slept == PUBLISH_BACKOFF_S


@respx.mock
def test_limit_on_the_pull_request_after_the_push(job: Job, pushes: list[str]) -> None:
    _get, post = mock_api(lists=[httpx.Response(200, json=[]), used_up(120)])
    result = job.run()

    assert_published_once(job, result, pushes, post)
    assert 120 < job.clock.slept <= 120 + JITTER_MAX
    # The push is not tried again: fenced before the push, the pull request, and its retry.
    assert job.ports.fence_calls == 1 + 1 + 1 + 1  # the job's, Workspace.push's, PR, PR again


@respx.mock
def test_existing_pull_request_is_reused_after_the_wait(job: Job, pushes: list[str]) -> None:
    pr = {"number": 7, "state": "open", "html_url": PR_URL, "head": {"ref": job.spec.branch}}
    _get, post = mock_api(
        lists=[httpx.Response(200, json=[]), used_up(60), httpx.Response(200, json=[pr])]
    )
    result = job.run()

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.pr_url == PR_URL
    assert post.call_count == 0
    assert len(pushes) == 1


@respx.mock
def test_secondary_limit_on_429_uses_retry_after(job: Job, pushes: list[str]) -> None:
    secondary = httpx.Response(
        429, headers={"retry-after": "30"}, json={"message": "secondary rate limit"}
    )
    _, post = mock_api(posts=[secondary])
    result = job.run()

    assert_published_once(job, result, pushes, post)
    assert post.call_count == 2
    assert 30 < job.clock.slept <= 30 + JITTER_MAX


@respx.mock
def test_server_errors_back_off_then_publish(job: Job, pushes: list[str]) -> None:
    _, post = mock_api(lists=[httpx.Response(502), httpx.Response(502)])
    result = job.run()

    assert_published_once(job, result, pushes, post)
    assert job.clock.slept == PUBLISH_BACKOFF_S * 3  # 30 s, then 60 s


@respx.mock
def test_a_limit_that_never_ends_is_infra_failure_after_the_longest_wait(
    job: Job, pushes: list[str]
) -> None:
    respx.get(PULLS).mock(return_value=used_up(3600))
    post = respx.post(PULLS).mock(return_value=created())
    start = job.clock()
    result = job.run()

    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail.startswith("publish failed: GitHub answered 403 for GET")
    assert "gave up after" in result.detail
    assert job.clock() - start == pytest.approx(PUBLISH_WAIT_MAX_S)
    assert post.call_count == 0
    assert job.runner is not None
    assert job.runner.runs == 1
    assert job.verify_runs == 1
    assert len(pushes) == 1


@respx.mock
def test_cancel_during_the_wait_ends_it_at_once(job: Job, pushes: list[str]) -> None:
    _, post = mock_api(lists=[used_up(3000)])
    ports = Ports()
    job.clock.on_sleep = ports.cancel.set
    result = job.run(ports)

    assert result.outcome is Outcome.CANCELLED
    assert len(job.clock.sleeps) == 1  # one step of the wait, not 3000 s
    assert job.clock.slept <= 15
    assert post.call_count == 0


class LosingPorts(Ports):
    def __init__(self) -> None:
        super().__init__()
        self.held = True

    def fence(self) -> bool:
        self.fence_calls += 1
        return self.held


@respx.mock
def test_lost_fence_during_the_wait_publishes_nothing(job: Job, pushes: list[str]) -> None:
    get, post = mock_api(lists=[used_up(60)])
    ports = LosingPorts()

    def lose() -> None:
        ports.held = False

    job.clock.on_sleep = lose
    with pytest.raises(JobFenced):
        job.run(ports)

    assert post.call_count == 0
    assert get.call_count == 1
    assert ports.reports == []


@respx.mock
@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(401, json={"message": "Bad credentials"}),
        httpx.Response(403, json={"message": "Resource not accessible by personal access token"}),
    ],
)
def test_rejected_token_is_auth_expired_at_once(
    job: Job, pushes: list[str], answer: httpx.Response
) -> None:
    _, post = mock_api(lists=[answer])
    result = job.run()

    assert result.outcome is Outcome.AUTH_EXPIRED
    assert result.detail.startswith("publisher auth:")
    assert job.clock.sleeps == []
    assert post.call_count == 0
