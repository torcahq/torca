"""The GitHub open pull request snapshot on its own (BRIDGE-GITHUB-READS)."""

from __future__ import annotations

import json

import httpx
import pytest

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.plugins import OpenPullsReader, PublisherError, PublisherUnavailable
from torca.publishers.github import GithubPublisher
from torca.publishers.github_snapshot import (
    LOW_REMAINING,
    SLOW_INTERVAL_S,
    graphql_url,
    shared_limits,
)

REPO = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")
NOW = 1_800_000_000.0
REF = "env:GH_TOKEN"


def _publisher(handler: httpx.MockTransport, monkeypatch: pytest.MonkeyPatch) -> GithubPublisher:
    monkeypatch.setenv("GH_TOKEN", "ghp_" + "FAKE" + "x")
    return GithubPublisher(
        read_token=REF, client=httpx.Client(transport=handler), clock=lambda: NOW
    )


def test_graphql_url_of_github_and_enterprise() -> None:
    assert graphql_url("https://api.github.com") == "https://api.github.com/graphql"
    assert graphql_url("https://ghe.example.org/api/v3/") == "https://ghe.example.org/api/graphql"


def test_the_publisher_reads_snapshots() -> None:
    assert isinstance(GithubPublisher(read_token=REF), OpenPullsReader)


def test_a_used_up_graphql_limit_is_not_now_not_a_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        headers = {"x-ratelimit-remaining": "0", "x-ratelimit-reset": str(int(NOW + 60))}
        return httpx.Response(403, json={"message": "API rate limit exceeded"}, headers=headers)

    publisher = _publisher(httpx.MockTransport(handle), monkeypatch)
    with pytest.raises(PublisherUnavailable) as caught:
        publisher.open_pulls(REPO)
    assert seen == ["/graphql"]
    assert caught.value.retry_after_s == 60
    with pytest.raises(PublisherUnavailable):  # and no call until the reset
        publisher.open_pulls(REPO)
    assert seen == ["/graphql"]


def test_other_graphql_errors_fail_the_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": None, "errors": [{"message": "boom"}]})

    with pytest.raises(PublisherError, match="boom"):
        _publisher(httpx.MockTransport(handle), monkeypatch).open_pulls(REPO)


def test_few_calls_left_reads_every_repository_in_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    """The slow interval counts per repository: one repository must not use up the turn of the
    others that share its token."""
    now = NOW
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content)["variables"]["name"])
        page = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": []}
        headers = {
            "x-ratelimit-remaining": str(LOW_REMAINING - 1),
            "x-ratelimit-reset": str(int(NOW + 3600)),
            "x-ratelimit-resource": "graphql",
        }
        body = {"data": {"repository": {"pullRequests": page}}}
        return httpx.Response(200, json=body, headers=headers)

    monkeypatch.setenv("GH_TOKEN", "ghp_" + "FAKE" + "x")
    publisher = GithubPublisher(
        read_token=REF,
        client=httpx.Client(transport=httpx.MockTransport(handle)),
        clock=lambda: now,
    )
    api = RepoRef(url="https://github.com/example-org/api.git", base_branch="main")
    for _ in range(3):
        for repo in (REPO, api):
            publisher.open_pulls(repo)
            with pytest.raises(PublisherUnavailable):  # its next read is 5 minutes away
                publisher.open_pulls(repo)
        now += SLOW_INTERVAL_S
    assert seen == ["web", "api"] * 3


def test_an_app_has_a_limit_per_installation() -> None:
    """A used-up limit of one owner's installation does not stop the reads of another owner."""
    left = {"example-org": 0, "other-org": 4000}
    seen: list[str] = []

    class App:
        app_id = 7

        def token(self, owner: str, repo: str) -> SecretValue:
            return SecretValue("ghs_" + "FAKE" + owner, ref="app:7")

    def handle(request: httpx.Request) -> httpx.Response:
        owner = json.loads(request.content)["variables"]["owner"]
        seen.append(owner)
        page = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": []}
        headers = {
            "x-ratelimit-remaining": str(left[owner]),
            "x-ratelimit-reset": str(int(NOW + 3600)),
            "x-ratelimit-resource": "graphql",
        }
        body = {"data": {"repository": {"pullRequests": page}}}
        return httpx.Response(200, json=body, headers=headers)

    publisher = GithubPublisher(
        app=App(),  # type: ignore[arg-type]
        client=httpx.Client(transport=httpx.MockTransport(handle)),
        clock=lambda: NOW,
    )
    other = RepoRef(url="https://github.com/other-org/api.git", base_branch="main")
    publisher.open_pulls(REPO)
    publisher.open_pulls(other)
    with pytest.raises(PublisherUnavailable):
        publisher.open_pulls(REPO)
    publisher.open_pulls(other)
    assert seen == ["example-org", "other-org", "other-org"]
    calls, summary = publisher.calls_made()
    assert calls == 3
    assert summary == "example-org: graphql 0 left; other-org: graphql 4000 left"


def test_a_repository_the_token_cannot_see_does_not_switch_to_rest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"data": {"repository": None}})

    publisher = _publisher(httpx.MockTransport(handle), monkeypatch)
    for _ in range(2):
        with pytest.raises(PublisherError, match="shows no repository"):
            publisher.open_pulls(REPO)
    assert seen == ["/graphql", "/graphql"]


def test_limits_are_kept_per_token() -> None:
    a = shared_limits("https://api.github.com", "env:A")
    assert shared_limits("https://api.github.com/", "env:A") is a
    assert shared_limits("https://api.github.com", "env:B") is not a
