"""GH-LEASE on the worker: borrowing tokens, refreshing them, errors, and the job's publisher."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from torca.config.schema import HostConfig
from torca.contracts.jobspec import JobSpec, RepoRef
from torca.flows.job import bridge_tokens, publisher_factory
from torca.plugins import PublisherAuthError, PublisherError
from torca.publishers.bridge_tokens import PATH, REFRESH_MARGIN_S, TRIES, BridgeTokens
from torca.publishers.github import GithubPublisher
from torca.publishers.github_app import AppNotInstalled
from torca.redact import Redactor

GATEWAY = "https://bridge.example.org"
HOST_TOKEN = "torca_h_FAKE_" + "h" * 30
JOB = "torca:a1b2:tickets:42:r1"
REPO = "https://github.com/example-org/web.git"
NOW = datetime(2030, 1, 1, 12, tzinfo=UTC).timestamp()


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> float:
        return self.now


class Bridge:
    """A fake gateway: answers lend requests from a script, records them."""

    def __init__(self, *answers: httpx.Response | Exception) -> None:
        self.answers = list(answers)
        self.asked: list[dict[str, Any]] = []
        self.minted = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == PATH
        assert request.headers["authorization"] == f"Bearer {HOST_TOKEN}"
        self.asked.append(json.loads(request.content))
        answer = self.answers.pop(0) if self.answers else self.lend()
        if isinstance(answer, Exception):
            raise answer
        return answer

    def lend(self, life_s: float = 3600) -> httpx.Response:
        self.minted += 1
        expires = datetime.fromtimestamp(NOW + life_s, UTC).isoformat()
        token = f"ghs_FAKE_{self.minted:04d}" + "B" * 24
        return httpx.Response(
            200,
            json={"token": token, "expires_at": expires, "repo": "x/y", "access": "write"},
        )


def tokens(
    bridge: Bridge, clock: Clock | None = None, redactor: Redactor | None = None
) -> tuple[BridgeTokens, list[float]]:
    sleeps: list[float] = []
    client = httpx.Client(transport=httpx.MockTransport(bridge))
    lent = BridgeTokens(
        GATEWAY,
        HOST_TOKEN,
        JOB,
        client=client,
        clock=clock or Clock(),
        sleep=sleeps.append,
        redactor=redactor or Redactor(),
    )
    return lent, sleeps


def test_borrows_once_and_reuses_while_fresh() -> None:
    bridge = Bridge()
    redactor = Redactor()
    lent, _ = tokens(bridge, redactor=redactor)
    first = lent.token(REPO)
    assert lent.token(REPO) is first
    assert bridge.asked == [{"job_key": JOB, "repo": REPO}]
    assert redactor.redact(f"x {first.get_secret_value()} y") == "x [REDACTED] y"


def test_each_repository_has_its_own_token() -> None:
    bridge = Bridge()
    lent, _ = tokens(bridge)
    a = lent.token(REPO)
    b = lent.token("https://github.com/example-org/docs")
    assert a.get_secret_value() != b.get_secret_value()
    assert [x["repo"] for x in bridge.asked] == [REPO, "https://github.com/example-org/docs"]


def test_expiry_during_a_long_job_asks_again() -> None:
    """A two-hour job: the clone's token is gone by the push, so the push borrows a new one."""
    bridge = Bridge()
    clock = Clock()
    lent, _ = tokens(bridge, clock)
    clone = lent.token(REPO)
    clock.now += 3600 - REFRESH_MARGIN_S - 1  # still enough life left
    assert lent.token(REPO) is clone
    clock.now += 2  # within the margin now
    push = lent.token(REPO)
    assert push.get_secret_value() != clone.get_secret_value()
    clock.now = NOW + 2 * 3600  # the pull request, at the end of a two-hour job
    pr = lent.token(REPO)
    assert len({clone.get_secret_value(), push.get_secret_value(), pr.get_secret_value()}) == 3
    assert len(bridge.asked) == 3


def test_forbidden_is_an_infra_error_without_detail() -> None:
    lent, sleeps = tokens(Bridge(httpx.Response(403, json={"error": "forbidden"})))
    with pytest.raises(PublisherError, match=r"did not lend .* \(403\)") as caught:
        lent.token(REPO)
    assert type(caught.value) is PublisherError  # infra_failure, not auth_expired
    assert sleeps == []  # not retried


def test_app_not_installed_names_the_install_link() -> None:
    link = "https://github.com/apps/torca-test/installations/new"
    answer = httpx.Response(
        409, json={"error": "app_not_installed", "repo": "example-org/web", "install_url": link}
    )
    lent, _ = tokens(Bridge(answer))
    with pytest.raises(AppNotInstalled) as caught:
        lent.token(REPO)
    assert link in str(caught.value)
    assert "example-org/web" in str(caught.value)


@pytest.mark.parametrize(
    "failure",
    [httpx.ConnectError("refused"), httpx.Response(503), httpx.Response(502)],
    ids=["unreachable", "503", "502"],
)
def test_unreachable_bridge_is_retried_then_infra(failure: Any) -> None:
    bridge = Bridge(*[failure] * TRIES)
    lent, sleeps = tokens(bridge)
    with pytest.raises(PublisherError, match=f"{TRIES} tries") as caught:
        lent.token(REPO)
    assert type(caught.value) is PublisherError
    assert len(sleeps) == TRIES - 1
    assert len(bridge.asked) == TRIES


def test_a_passing_outage_is_ridden_out() -> None:
    limited = httpx.Response(429, headers={"retry-after": "7"})
    bridge = Bridge(httpx.ConnectError("refused"), limited)
    lent, sleeps = tokens(bridge)
    assert lent.token(REPO).get_secret_value().startswith("ghs_FAKE_")
    assert sleeps[1] == 7.0


@pytest.mark.parametrize(
    ("status", "words"),
    [(401, "refused this host's token"), (404, "upgrade the Bridge"), (400, "answered 400")],
)
def test_other_answers(status: int, words: str) -> None:
    lent, _ = tokens(Bridge(httpx.Response(status)))
    with pytest.raises(PublisherError, match=words):
        lent.token(REPO)


def test_unreadable_answer() -> None:
    lent, _ = tokens(Bridge(httpx.Response(200, json={"token": "x"})))
    with pytest.raises(PublisherError, match="cannot read"):
        lent.token(REPO)


# --------------------------------------------------------------------------------- publisher


def test_publisher_borrows_for_its_repo_and_github_context_repos_only() -> None:
    bridge = Bridge()
    lent, _ = tokens(bridge)
    publisher = GithubPublisher(lease=lent)
    repo = RepoRef(url=REPO, base_branch="main")
    assert publisher.git_auth(repo) is not None
    assert publisher.context_auth is not None
    assert publisher.context_auth("https://github.com/example-org/docs") is not None
    assert publisher.context_auth("https://git.example.org/team/notes.git") is None
    assert [x["repo"] for x in bridge.asked] == [REPO, "https://github.com/example-org/docs"]


def test_token_publisher_has_no_context_auth() -> None:
    publisher = GithubPublisher(token="env:GH_TOKEN")  # noqa: S106 - a reference
    assert publisher.context_auth is None


def _spec(credentials: str | None) -> JobSpec:
    publish: dict[str, Any] = {"publisher": "gh", "type": "github"}
    if credentials is not None:
        publish["credentials"] = credentials
    return JobSpec.model_validate(
        {
            "schema": "torca.jobspec/1",
            "installation": "a1b2",
            "job_key": JOB,
            "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
            "run": 1,
            "project": "web",
            "route": "default",
            "repo": {"url": REPO, "base_branch": "main"},
            "branch": "torca/42-fix-login/r1",
            "prompt": "Fix the login.",
            "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
            "publish": publish,
        }
    )


def test_factory_without_gateway_token_says_so(tmp_path: Path) -> None:
    build = publisher_factory(HostConfig.model_validate({"name": "w"}), tmp_path)
    with pytest.raises(PublisherError, match=r"no \[bridge\] token"):
        build(_spec("bridge"))


def test_factory_borrows_with_the_hosts_gateway_token(tmp_path: Path) -> None:
    token_file = tmp_path / "host-token"
    token_file.write_text(HOST_TOKEN)
    token_file.chmod(0o600)
    host = HostConfig.model_validate(
        {
            "name": "w",
            "bridge": {"api_url": f"{GATEWAY}/api", "token": f"file:{token_file}"},
            "secrets": {"gh": "env:SHOULD_NOT_BE_USED"},
        }
    )
    publisher = publisher_factory(host, tmp_path)(_spec("bridge"))
    assert isinstance(publisher, GithubPublisher)
    assert publisher._lease is not None
    assert publisher._lease.job_key == JOB
    assert publisher._lease._url == f"{GATEWAY}{PATH}"
    assert publisher._token_ref == ""
    lease = bridge_tokens(host, JOB)
    assert lease._url == f"{GATEWAY}{PATH}"


def test_factory_keeps_host_secrets_without_bridge_credentials(tmp_path: Path) -> None:
    host = HostConfig.model_validate({"name": "w", "secrets": {"gh": "env:GH_TOKEN"}})
    publisher = publisher_factory(host, tmp_path)(_spec(None))
    assert isinstance(publisher, GithubPublisher)
    assert publisher._lease is None
    assert publisher._token_ref == "env:GH_TOKEN"  # noqa: S105 - a reference


def test_a_worker_without_a_token_says_what_to_add(tmp_path: Path) -> None:
    host = HostConfig.model_validate({"name": "w1"})
    publisher = publisher_factory(host, tmp_path)(_spec(None))
    assert isinstance(publisher, GithubPublisher)
    with pytest.raises(PublisherAuthError) as raised:
        publisher._write_secret(RepoRef(url=REPO, base_branch="main"))
    text = str(raised.value)
    assert text.startswith("publisher auth: no token")
    assert "the worker w1 has no GitHub token" in text
    assert 'github_token = "file:..."' in text
    assert "[secrets]" in text
    assert "host.toml" in text
    assert "torca resume repo:web" in text


def test_a_token_the_worker_cannot_read_names_its_entry(tmp_path: Path) -> None:
    host = HostConfig.model_validate({"name": "w1", "secrets": {"github_token": "env:NOPE_X"}})
    publisher = publisher_factory(host, tmp_path)(_spec(None))
    assert isinstance(publisher, GithubPublisher)
    for read in (publisher._write_secret, publisher._read_secret):
        with pytest.raises(PublisherAuthError) as raised:
            read(RepoRef(url=REPO, base_branch="main"))
        text = str(raised.value)
        assert text.startswith("publisher auth: no token: the worker w1 cannot read")
        assert "check github_token under [secrets]" in text
        assert "torca resume repo:web" in text
