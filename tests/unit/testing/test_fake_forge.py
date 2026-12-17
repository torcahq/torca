"""The scripted parts of :class:`FakeForge` that the conformance suite does not cover."""

from __future__ import annotations

import pytest

from torca.contracts.jobspec import RepoRef
from torca.forges import MergeResult, is_forge
from torca.plugins import PublisherAuthError, PublisherError, PublishRequest
from torca.testing.fake_forge import FakeForge

REPO = RepoRef(url="https://forge.example.com/example-org/app.git", base_branch="main")
HEAD = "torca/1-fix/r1"


def _req(head: str = HEAD) -> PublishRequest:
    return PublishRequest(repo=REPO, branch=head, base="main", title="Fix", labels=["torca"])


@pytest.fixture
def forge() -> FakeForge:
    f = FakeForge(token="t0ken")  # noqa: S106 - a fake
    f.seed_branch(REPO, HEAD)
    return f


def test_is_forge() -> None:
    assert is_forge(FakeForge)
    assert is_forge(FakeForge())


def test_open_needs_a_seeded_branch(forge: FakeForge) -> None:
    with pytest.raises(PublisherError, match="not on the forge"):
        forge.open_pull_request(_req("torca/2-other/r1"))
    assert FakeForge(require_branches=False).open_pull_request(_req("torca/2-other/r1"))


def test_open_records_the_request(forge: FakeForge) -> None:
    url = forge.open_pull_request(_req())
    assert url == "https://forge.example.com/example-org/app/pull/1"
    (pr,) = forge.prs
    assert (pr.head, pr.base, pr.title, pr.labels) == (HEAD, "main", "Fix", ["torca"])


def test_check_script_advances_and_last_repeats(forge: FakeForge) -> None:
    assert forge.check_status(REPO, HEAD).state == "none"
    forge.script_checks(HEAD, ["pending", "pending", "red"], failing=["lint", "unit"])
    states = [forge.check_status(REPO, HEAD) for _ in range(5)]
    assert [s.state for s in states] == ["pending", "pending", "red", "red", "red"]
    assert states[0].failing == []
    assert states[-1].failing == ["lint", "unit"]
    with pytest.raises(ValueError, match="at least one"):
        forge.script_checks(HEAD, [])


def test_scripted_merges_run_in_order(forge: FakeForge) -> None:
    url = forge.open_pull_request(_req())
    forge.script_merge(
        url,
        MergeResult(merged=False, reason="checks"),
        MergeResult(merged=True, sha="a" * 40, reason="ok"),
    )
    assert forge.merge(REPO, url, "squash").reason == "checks"
    assert forge.pr_state(REPO, HEAD) == "open"
    assert forge.merge(REPO, url, "squash") == MergeResult(merged=True, sha="a" * 40, reason="ok")
    assert forge.prs[0].merge_method == "squash"
    assert forge.merge(REPO, url, "squash").reason == "not_mergeable"


def test_find_pr_prefers_open_then_latest(forge: FakeForge) -> None:
    first = forge.open_pull_request(_req())
    forge.close(first)
    second = forge.open_pull_request(_req())
    assert second != first
    found = forge.find_pr(REPO, HEAD)
    assert found is not None
    assert found.url == second
    forge.close(second)
    found = forge.find_pr(REPO, HEAD)
    assert found is not None
    assert found.url == second


def test_records_calls_and_auth(forge: FakeForge) -> None:
    token = forge.git_auth(REPO)
    assert token is not None
    assert token.get_secret_value() == "t0ken"
    assert FakeForge().git_auth(REPO) is None
    forge.healthcheck()
    assert forge.names() == ["git_auth", "healthcheck"]
    forge.auth_ok = False
    assert not forge.healthcheck().ok
    with pytest.raises(PublisherAuthError):
        forge.open_pull_request(_req())
    forge.auth_ok, forge.healthy = True, False
    assert forge.healthcheck().detail == "the forge is unreachable"
    with pytest.raises(PublisherError):
        forge.pr_state(REPO, HEAD)
