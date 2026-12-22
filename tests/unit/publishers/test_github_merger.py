"""The merger methods of the GitHub publisher: guarded merge, retarget, delete, the snapshot."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from torca.contracts.jobspec import RepoRef
from torca.forges import MergerForge, merger_support
from torca.plugins import PublisherError, PublisherUnavailable
from torca.publishers.github import GithubPublisher
from torca.publishers.github_snapshot import WRITE_GAP_S
from torca.redact import get_redactor
from torca.testing.fake_forge import FakeForge

REPO = RepoRef(url="https://github.com/example-org/web.git", base_branch="stage")
PR = "https://github.com/example-org/web/pull/7"
HEAD = "a" * 40
NOW = 1_800_000_000.0
Handler = Callable[[httpx.Request], httpx.Response]


def _pull(**extra: Any) -> dict[str, Any]:
    return {
        "number": 7,
        "state": "open",
        "merged": False,
        "draft": False,
        "head": {"ref": "torca/T-1-x/r1", "sha": HEAD},
        "base": {"ref": "stage", "sha": "b" * 40},
    } | extra


class Recorder:
    def __init__(self, answers: dict[str, list[httpx.Response]]) -> None:
        self.answers = answers
        self.seen: list[tuple[str, str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        key = f"{request.method} {request.url.path}"
        body = json.loads(request.content) if request.content else None
        self.seen.append((request.method, request.url.path, body))
        queue = self.answers.get(key)
        if not queue:
            return httpx.Response(404, json={"message": "Not Found"})
        return queue.pop(0) if len(queue) > 1 else queue[0]

    def calls(self) -> list[str]:
        return [f"{m} {p}" for m, p, _ in self.seen]


@pytest.fixture
def make(monkeypatch: pytest.MonkeyPatch) -> Callable[..., tuple[GithubPublisher, list[float]]]:
    monkeypatch.setenv("GH_TOKEN", "ghp_" + "FAKE" + "x")
    slept: list[float] = []

    def build(handler: Handler, clock: Callable[[], float] = lambda: NOW) -> Any:
        publisher = GithubPublisher(
            token="env:GH_TOKEN",  # noqa: S106 - a secret reference
            client=httpx.Client(transport=httpx.MockTransport(handler)),
            clock=clock,
            sleep=slept.append,
        )
        return publisher, slept

    return build


PULL_PATH = "/repos/example-org/web/pulls/7"


def _merge(publisher: GithubPublisher, **kw: Any) -> Any:
    args: dict[str, Any] = {
        "base": "stage",
        "expected_head": HEAD,
        "method": "squash",
        "title": "Add the thing (#7)",
        "message": "Tested at " + HEAD,
    }
    return publisher.merge_at(REPO, PR, **(args | kw))


def test_the_publisher_is_a_merger_forge() -> None:
    assert isinstance(GithubPublisher(token="env:X"), MergerForge)  # noqa: S106
    assert merger_support(GithubPublisher) is None


def test_a_forge_without_the_methods_says_so() -> None:
    plain = FakeForge.without_merger()
    assert not isinstance(plain, MergerForge)
    reason = merger_support(plain)
    assert reason is not None
    assert "merge_at" in reason
    assert isinstance(FakeForge(), MergerForge)


def test_merge_sends_the_checked_head_title_and_message(make: Any) -> None:
    secret = "s3cr3t-" + "value-in-a-title"
    get_redactor().register(secret)
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull())],
            f"PUT {PULL_PATH}/merge": [httpx.Response(200, json={"sha": "c" * 40})],
        }
    )
    publisher, _ = make(rec)
    result = _merge(publisher, title=f"Add {secret}\nsecond line " + "x" * 400)
    assert result.outcome == "merged"
    assert result.sha == "c" * 40
    assert rec.calls() == [f"GET {PULL_PATH}", f"PUT {PULL_PATH}/merge"]
    body = rec.seen[1][2]
    assert body["sha"] == HEAD
    assert body["merge_method"] == "squash"
    assert secret not in body["commit_title"]
    assert "\n" not in body["commit_title"]
    assert len(body["commit_title"]) <= 200
    assert body["commit_message"] == "Tested at " + HEAD


@pytest.mark.parametrize(
    ("status", "message", "outcome"),
    [
        (409, "Head branch was modified. Review and try the merge again.", "head_moved"),
        (405, "Pull Request is not mergeable", "not_mergeable"),
        (
            405,
            "At least 1 approving review is required by reviewers with write access.",
            "branch_rule",
        ),
        (405, "Repository rule violations found", "branch_rule"),
        (403, "Resource not accessible by integration", "denied"),
        *(
            (
                status,
                "refusing to allow a GitHub App to create or update workflow "
                "`.github/workflows/ci.yml` without `workflows` permission",
                "workflow_refused",
            )
            for status in (403, 405, 422)
        ),
        (422, "Merge commits are not allowed on this repository.", "not_mergeable"),
    ],
)
def test_each_refusal_is_its_own_result(
    make: Any,
    status: int,
    message: str,
    outcome: str,
) -> None:
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull())],
            f"PUT {PULL_PATH}/merge": [httpx.Response(status, json={"message": message})],
        }
    )
    publisher, _ = make(rec)
    result = _merge(publisher)
    assert result.outcome == outcome
    assert not result.merged


def test_a_conflict_is_told_from_the_pull_request(make: Any) -> None:
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull(mergeable_state="dirty"))],
            f"PUT {PULL_PATH}/merge": [httpx.Response(405, json={"message": "not mergeable"})],
        }
    )
    publisher, _ = make(rec)
    assert _merge(publisher).outcome == "conflict"


@pytest.mark.parametrize(
    ("pull", "outcome"),
    [
        (_pull(merged=True, state="closed", merge_commit_sha="d" * 40), "already_merged"),
        (_pull(state="closed"), "closed"),
        (_pull(head={"ref": "torca/T-1-x/r1", "sha": "e" * 40}), "head_moved"),
        (_pull(base={"ref": "main"}), "refused"),
        (_pull(base={"ref": "other"}), "refused"),
        (_pull(draft=True), "not_mergeable"),
    ],
)
def test_the_read_answers_without_a_write(
    make: Any,
    pull: dict[str, Any],
    outcome: str,
) -> None:
    rec = Recorder({f"GET {PULL_PATH}": [httpx.Response(200, json=pull)]})
    publisher, _ = make(rec)
    result = _merge(publisher)
    assert result.outcome == outcome
    assert rec.calls() == [f"GET {PULL_PATH}"]
    if outcome == "already_merged":
        assert result.sha == "d" * 40


@pytest.mark.parametrize("base", ["main", "master", "production", "release/1.2", "Main"])
def test_never_into_a_production_branch_not_even_a_call(make: Any, base: str) -> None:
    rec = Recorder({})
    publisher, _ = make(rec)
    assert _merge(publisher, base=base).outcome == "refused"
    assert _merge(publisher, expected_head="").outcome == "refused"
    assert rec.seen == []


def test_writes_are_spaced_and_a_retry_after_ends_the_round(make: Any) -> None:
    limited = httpx.Response(
        403,
        json={"message": "You have exceeded a secondary rate limit"},
        headers={"retry-after": "30"},
    )
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull())],
            f"PUT {PULL_PATH}/merge": [httpx.Response(200, json={"sha": "c" * 40}), limited],
        }
    )
    publisher, slept = make(rec)
    assert _merge(publisher).outcome == "merged"
    with pytest.raises(PublisherUnavailable) as caught:
        _merge(publisher)
    assert caught.value.retry_after_s == 30
    assert slept == [pytest.approx(WRITE_GAP_S)]  # the second write waited for the gap
    before = len(rec.seen)
    with pytest.raises(PublisherUnavailable):  # no write before the time GitHub named
        publisher.retarget(REPO, PR, "stage-2")
    assert [c for c in rec.calls()[before:] if not c.startswith("GET")] == []


def test_retarget(make: Any) -> None:
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull())],
            f"PATCH {PULL_PATH}": [httpx.Response(200, json=_pull(base={"ref": "next"}))],
        }
    )
    publisher, _ = make(rec)
    assert publisher.retarget(REPO, PR, "stage").outcome == "unchanged"
    assert publisher.retarget(REPO, PR, "next").outcome == "retargeted"
    assert rec.seen[-1] == ("PATCH", PULL_PATH, {"base": "next"})


REF_PATH = "/repos/example-org/web/git/ref/heads/torca/T-1-x/r1"
REFS_PATH = "/repos/example-org/web/git/refs/heads/torca/T-1-x/r1"


@pytest.mark.parametrize(
    ("answer", "outcome"),
    [
        (httpx.Response(204), "deleted"),
        (httpx.Response(422, json={"message": "Reference does not exist"}), "gone"),
        (httpx.Response(422, json={"message": "Cannot delete this protected branch"}), "kept"),
    ],
)
def test_delete_branch(make: Any, answer: httpx.Response, outcome: str) -> None:
    rec = Recorder(
        {
            f"GET {REF_PATH}": [httpx.Response(200, json={"object": {"sha": HEAD}})],
            "GET /repos/example-org/web/pulls": [httpx.Response(200, json=[])],
            f"DELETE {REFS_PATH}": [answer],
        }
    )
    publisher, _ = make(rec)
    result = publisher.delete_branch(REPO, "torca/T-1-x/r1", HEAD, branch_prefix="torca")
    assert result.outcome == outcome


def test_the_base_of_an_open_pull_request_is_kept(make: Any) -> None:
    rec = Recorder(
        {
            f"GET {REF_PATH}": [httpx.Response(200, json={"object": {"sha": HEAD}})],
            "GET /repos/example-org/web/pulls": [httpx.Response(200, json=[{"number": 9}])],
        }
    )
    publisher, _ = make(rec)
    result = publisher.delete_branch(REPO, "torca/T-1-x/r1", HEAD, branch_prefix="torca")
    assert result.outcome == "kept"
    assert "#9" in result.detail
    assert not any(c.startswith("DELETE") for c in rec.calls())


def test_a_release_branch_is_kept_even_under_the_prefix(make: Any) -> None:
    rec = Recorder({})
    publisher, _ = make(rec)
    result = publisher.delete_branch(REPO, "release/1.2", HEAD, branch_prefix="release")
    assert result.outcome == "kept"
    assert rec.seen == []


def test_delete_branch_that_moved_or_is_gone(make: Any) -> None:
    rec = Recorder({f"GET {REF_PATH}": [httpx.Response(200, json={"object": {"sha": "f" * 40}})]})
    publisher, _ = make(rec)
    moved = publisher.delete_branch(REPO, "torca/T-1-x/r1", HEAD, branch_prefix="torca")
    assert moved.outcome == "moved"
    rec.answers.clear()
    gone = publisher.delete_branch(REPO, "torca/T-1-x/r1", HEAD, branch_prefix="torca")
    assert gone.outcome == "gone"
    assert not any(c.startswith("DELETE") for c in rec.calls())


@pytest.mark.parametrize("name", ["main", "stage", "torca", "torcax/a", "feature/torca/a"])
def test_a_branch_outside_the_prefix_is_never_deleted(make: Any, name: str) -> None:
    rec = Recorder({})
    publisher, _ = make(rec)
    assert publisher.delete_branch(REPO, name, HEAD, branch_prefix="torca").outcome == (
        "outside_prefix"
    )
    assert rec.seen == []


@pytest.mark.parametrize(
    ("status", "has"),
    [("behind", True), ("identical", True), ("ahead", False), ("diverged", False), (None, False)],
)
def test_contains_reads_the_comparison(make: Any, status: str | None, has: bool) -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(f"{request.method} {request.url.path}")
        if status is None:
            return httpx.Response(404, json={"message": "Not Found"})
        return httpx.Response(200, json={"status": status})

    publisher, _ = make(handle)
    assert publisher.contains(REPO, "b" * 40, "a" * 40) is has
    assert seen == [f"GET /repos/example-org/web/compare/{'b' * 40}...{'a' * 40}"]


def test_contains_without_an_answer_is_an_error(make: Any) -> None:
    publisher, _ = make(lambda request: httpx.Response(200, json={}))
    with pytest.raises(PublisherError):
        publisher.contains(REPO, "b" * 40, "a" * 40)


def test_the_reads_of_a_dry_run_need_only_the_read_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """A Bridge whose publisher has only a ``read_token`` can run the merger in a dry run, also
    when a person merges a pull request."""
    monkeypatch.setenv("GH_READ", "ghp_" + "FAKE" + "r")
    merged = _pull(state="closed", merged=True, merge_commit_sha="c" * 40)
    root = "/repos/example-org/web"
    listed = {
        "number": 7,
        "html_url": PR,
        "state": "closed",
        "merged_at": "2026-01-01T00:00:00Z",
        "head": {"ref": "torca/T-1-x/r1", "sha": HEAD},
        "base": {"ref": "stage"},
    }
    rec = Recorder(
        {
            f"GET {PULL_PATH}": [httpx.Response(200, json=merged)],
            f"GET {root}/pulls": [httpx.Response(200, json=[listed])],
            f"GET {root}/git/ref/heads/stage": [
                httpx.Response(200, json={"object": {"sha": "b" * 40}})
            ],
            f"GET {root}/compare/{'b' * 40}...{HEAD}": [
                httpx.Response(200, json={"status": "behind"})
            ],
        }
    )
    client = httpx.Client(transport=httpx.MockTransport(rec))
    publisher = GithubPublisher(read_token="env:GH_READ", client=client)  # noqa: S106
    assert publisher.pr_state(REPO, "torca/T-1-x/r1") == "merged"
    found = publisher.merged_pull(REPO, PR)
    assert found is not None
    assert (found.base, found.sha) == ("stage", "c" * 40)
    assert publisher.base_head(REPO, "stage") == "b" * 40
    assert publisher.contains(REPO, "b" * 40, HEAD)
    with pytest.raises(PublisherError, match="no token"):  # a merge still needs the write token
        _merge(publisher)


# ------------------------------------------------------------------------------- pull_files


def _files(n: int, start: int = 0) -> list[dict[str, Any]]:
    return [{"filename": f"src/f{i}.py", "status": "modified"} for i in range(start, start + n)]


def test_pull_files_reads_the_list_then_the_head(make: Any) -> None:
    listed = [
        {"filename": "db/new.sql", "status": "renamed", "previous_filename": "db/old.sql"},
        {"filename": "db/gone.sql", "status": "removed"},
    ]
    rec = Recorder(
        {
            f"GET {PULL_PATH}/files": [httpx.Response(200, json=listed)],
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull(changed_files=2))],
        }
    )
    publisher, _ = make(rec)
    files = publisher.pull_files(REPO, PR)
    assert files.head_sha == HEAD
    assert files.base == "stage"
    assert files.paths == ["db/old.sql", "db/new.sql", "db/gone.sql"]
    assert files.complete
    assert rec.calls() == [f"GET {PULL_PATH}/files", f"GET {PULL_PATH}"]


def test_pull_files_pages_and_says_when_github_cut_the_list(make: Any) -> None:
    rec = Recorder(
        {
            f"GET {PULL_PATH}/files": [
                httpx.Response(200, json=_files(100)),
                httpx.Response(200, json=_files(20, 100)),
            ],
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull(changed_files=3500))],
        }
    )
    publisher, _ = make(rec)
    files = publisher.pull_files(REPO, PR)
    assert len(files.paths) == 120
    assert not files.complete
    assert rec.calls().count(f"GET {PULL_PATH}/files") == 2


def test_pull_files_refuses_an_answer_without_a_head(make: Any) -> None:
    rec = Recorder(
        {
            f"GET {PULL_PATH}/files": [httpx.Response(200, json=[])],
            f"GET {PULL_PATH}": [httpx.Response(200, json=_pull(head=None))],
        }
    )
    publisher, _ = make(rec)
    with pytest.raises(PublisherError):
        publisher.pull_files(REPO, PR)
