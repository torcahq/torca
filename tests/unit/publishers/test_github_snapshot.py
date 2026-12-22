"""The GitHub open pull request snapshot on its own (BRIDGE-GITHUB-READS)."""

from __future__ import annotations

import json

import httpx
import pytest

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.forges import PullCommits, PullCommitsReader
from torca.plugins import OpenPullsReader, PublisherError, PublisherUnavailable
from torca.publishers.github import GithubPublisher
from torca.publishers.github_snapshot import (
    COMMITS_QUERY,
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


def _node(n: int) -> dict[str, object]:
    return {
        "number": n,
        "url": f"https://github.com/example-org/web/pull/{n}",
        "title": f"Change {n}\nwith a second line",
        "headRefName": f"torca/T-{n}-x/r1",
        "headRefOid": f"{n:040x}",
        "baseRefName": "stage",
        "isDraft": n == 2,
        "isCrossRepository": False,
        "mergeable": "MERGEABLE" if n % 2 else "UNKNOWN",
        "updatedAt": "2026-12-01T00:00:00Z",
        "reviewDecision": ["APPROVED", "CHANGES_REQUESTED", "REVIEW_REQUIRED", None][n % 4],
        "author": {"login": "torca-bot"} if n != 3 else None,
        "labels": {"nodes": [{"name": "agent"}, {"name": f"n{n}"}]},
        "statusCheckRollup": [
            {"state": "SUCCESS"},
            {"state": "FAILURE"},
            {"state": "PENDING"},
            None,
            {"state": "ERROR"},
        ][n % 5],
        "baseRef": {"target": {"oid": "b" * 40}},
    }


def test_a_snapshot_over_several_pages_has_every_field(monkeypatch: pytest.MonkeyPatch) -> None:
    afters: list[object] = []

    def handle(request: httpx.Request) -> httpx.Response:
        query = json.loads(request.content)
        assert "reviewDecision" in query["query"]
        after = query["variables"]["after"]
        afters.append(after)
        page = {None: (range(1, 3), True, "c1"), "c1": (range(3, 5), True, "c2")}.get(
            after, (range(5, 6), False, None)
        )
        conn = {
            "pageInfo": {"hasNextPage": page[1], "endCursor": page[2]},
            "nodes": [_node(n) for n in page[0]],
        }
        return httpx.Response(200, json={"data": {"repository": {"pullRequests": conn}}})

    snapshot = _publisher(httpx.MockTransport(handle), monkeypatch).open_pulls(REPO)
    assert afters == [None, "c1", "c2"]
    assert [p.number for p in snapshot.pulls] == [1, 2, 3, 4, 5]
    assert snapshot.base_heads == {"stage": "b" * 40}
    by = {p.number: p for p in snapshot.pulls}
    assert by[1].title == "Change 1 with a second line"
    assert by[1].author == "torca-bot"
    assert by[3].author == ""
    assert by[1].labels == ["agent", "n1"]
    assert by[2].draft
    assert [by[n].review_decision for n in (1, 2, 3, 4)] == [
        "changes_requested",
        "review_required",
        "none",
        "approved",
    ]
    assert [by[n].checks for n in (1, 2, 3, 4, 5)] == ["red", "pending", "none", "red", "green"]
    assert by[1].mergeable == "clean"
    assert by[2].mergeable == "unknown"
    assert by[4].head_sha == f"{4:040x}"


def _denied(index: int, name: str) -> dict[str, object]:
    return {
        "type": "FORBIDDEN",
        "path": ["repository", "pullRequests", "nodes", index, name],
        "message": "Resource not accessible by integration",
    }


def _answer(nodes: list[dict[str, object]], errors: list[dict[str, object]]) -> httpx.Response:
    conn = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": nodes}
    data = {"repository": {"pullRequests": conn}}
    return httpx.Response(200, json={"data": data, "errors": errors})


def test_checks_the_app_may_not_read_are_unknown_and_the_rest_is_used(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.path)
        nodes = [_node(1) | {"statusCheckRollup": None}, _node(3)]
        nodes[1] |= {"reviewDecision": None}
        return _answer(nodes, [_denied(0, "statusCheckRollup"), _denied(1, "reviewDecision")])

    publisher = _publisher(httpx.MockTransport(handle), monkeypatch)
    snapshot = publisher.open_pulls(REPO)
    assert snapshot.mergeable_known
    assert snapshot.base_heads == {"stage": "b" * 40}
    first, second = snapshot.pulls
    assert (first.checks, first.review_decision) == ("unknown", "changes_requested")
    # null without an error is "none"; null with one is not
    assert (second.checks, second.review_decision) == ("none", "unknown")
    publisher.open_pulls(REPO)
    assert asked == ["/graphql", "/graphql"]  # GraphQL is not marked refused


def test_an_error_about_anything_else_still_fails_the_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    boom: dict[str, object] = {"message": "boom", "path": ["repository", "pullRequests"]}

    def handle(_request: httpx.Request) -> httpx.Response:
        return _answer([_node(1)], [_denied(0, "statusCheckRollup"), boom])

    with pytest.raises(PublisherError, match="boom"):
        _publisher(httpx.MockTransport(handle), monkeypatch).open_pulls(REPO)


def test_the_rest_fallback_gives_titles_and_labels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def item(n: int) -> dict[str, object]:
        repo = {"full_name": "example-org/web"}
        return {
            "number": n,
            "html_url": f"https://github.com/example-org/web/pull/{n}",
            "title": "x" * 500,
            "user": {"login": "torca-bot"},
            "labels": [{"name": "agent"}],
            "head": {"ref": f"torca/T-{n}/r1", "sha": f"{n:040x}", "repo": repo},
            "base": {"ref": "stage", "sha": "b" * 40, "repo": repo},
        }

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/graphql":
            return httpx.Response(403, json={"message": "Resource not accessible by integration"})
        page = int(request.url.params["page"])
        items = [item(n) for n in range(1, 101)] if page == 1 else [item(101)]
        return httpx.Response(200, json=items)

    snapshot = _publisher(httpx.MockTransport(handle), monkeypatch).open_pulls(REPO)
    assert len(snapshot.pulls) == 101
    assert not snapshot.mergeable_known
    assert snapshot.base_heads == {}  # base.sha of a listing may lag: read as before
    first = snapshot.pulls[0]
    assert first.author == "torca-bot"
    assert first.labels == ["agent"]
    assert len(first.title) == 200
    assert first.checks == "unknown"
    assert first.review_decision == "unknown"


# ----------------------------------------------------------------- commit e-mails (MERGER-AUTHORS)

PR_URL = "https://github.com/example-org/web/pull/7"
HEAD = "c" * 40


def _commits(*pairs: tuple[str | None, str | None], total: int | None = None) -> dict[str, object]:
    nodes = [{"commit": {"author": {"email": a}, "committer": {"email": c}}} for a, c in pairs]
    return {"totalCount": len(nodes) if total is None else total, "nodes": nodes}


def _read_commits(
    monkeypatch: pytest.MonkeyPatch, commits: object, errors: list[object] | None = None
) -> tuple[PullCommits, list[dict[str, object]]]:
    sent: list[dict[str, object]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        pull = {"headRefOid": HEAD, "baseRefName": "main", "commits": commits}
        body: dict[str, object] = {"data": {"repository": {"pullRequest": pull}}}
        if errors:
            body["errors"] = errors
        return httpx.Response(200, json=body)

    got = _publisher(httpx.MockTransport(handle), monkeypatch).pull_commits(REPO, PR_URL)
    return got, sent


def test_commit_emails_are_read_in_one_query(monkeypatch: pytest.MonkeyPatch) -> None:
    got, sent = _read_commits(
        monkeypatch,
        _commits(("a@example.org", "b@example.org"), ("c@example.org", "d@example.org")),
    )
    assert isinstance(GithubPublisher(read_token=REF), PullCommitsReader)
    assert (got.head_sha, got.base) == (HEAD, "main")
    assert got.emails == ("a@example.org", "b@example.org", "c@example.org", "d@example.org")
    assert len(sent) == 1
    assert sent[0]["query"] == COMMITS_QUERY
    assert sent[0]["variables"] == {"owner": "example-org", "name": "web", "number": 7}
    assert "example.org" not in repr(got)


def test_commit_emails_of_exactly_100_commits_are_known(monkeypatch: pytest.MonkeyPatch) -> None:
    got, _ = _read_commits(monkeypatch, _commits(*[("a@example.org", "b@example.org")] * 100))
    assert got.emails is not None
    assert len(got.emails) == 200


@pytest.mark.parametrize(
    "commits",
    [
        pytest.param(_commits(("a@example.org", "a@example.org"), total=101), id="too-many"),
        pytest.param(_commits(("a@example.org", "")), id="empty-committer"),
        pytest.param(_commits((" ", "a@example.org")), id="blank-author"),
        pytest.param(_commits((None, "a@example.org")), id="null-author"),
        pytest.param({"totalCount": 1, "nodes": [{"commit": {"author": None}}]}, id="no-actor"),
        pytest.param(None, id="missing"),
    ],
)
def test_commit_emails_not_all_known(monkeypatch: pytest.MonkeyPatch, commits: object) -> None:
    got, _ = _read_commits(monkeypatch, commits)
    assert got.head_sha == HEAD
    assert got.emails is None


def test_commit_emails_hidden_by_a_permission_error_are_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = {
        "type": "FORBIDDEN",
        "path": ["repository", "pullRequest", "commits", "nodes", 0, "commit", "author"],
        "message": "Resource not accessible by integration",
    }
    got, _ = _read_commits(monkeypatch, None, [error])
    assert got.emails is None


def test_another_error_fails_the_commit_read(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(PublisherError, match="boom"):
        _read_commits(monkeypatch, None, [{"message": "boom", "path": ["repository"]}])
