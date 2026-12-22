"""The GitHub open pull request snapshot on its own (BRIDGE-GITHUB-READS)."""

from __future__ import annotations

import json

import httpx
import pytest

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


def test_limits_are_kept_per_token() -> None:
    a = shared_limits("https://api.github.com", "env:A")
    assert shared_limits("https://api.github.com/", "env:A") is a
    assert shared_limits("https://api.github.com", "env:B") is not a
