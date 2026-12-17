"""``GithubPublisher.check_status`` and ``merge`` against the GitHub emulator."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from torca import plugins
from torca.contracts.jobspec import RepoRef
from torca.forges import MergeResult
from torca.plugins import PublisherAuthError, PublisherError, PublishRequest
from torca.publishers.github import GithubPublisher

from ...support.github_api import GithubEmulator, github_api

__all__ = ["github_api"]

SLUG = "example-org/app"
REPO = RepoRef(url=f"https://github.com/{SLUG}.git", base_branch="main")
HEAD = "torca/job-1"


@pytest.fixture
def api(github_api: GithubEmulator, monkeypatch: pytest.MonkeyPatch) -> GithubEmulator:
    github_api.add_repo(SLUG, private=True)
    for login, role in (("writer", "write"), ("boss", "admin"), ("reader", "read")):
        github_api.add_user(login, f"{login}-token")
        github_api.grant(SLUG, login, role)
        monkeypatch.setenv(f"TORCA_{login.upper()}", f"{login}-token")
    return github_api


def _config(keys: dict[str, object]) -> GithubPublisher.Config:
    model = plugins.validate_config("publisher", "github", keys)
    assert isinstance(model, GithubPublisher.Config)
    return model


def _forge(login: str = "boss", *, read_token: str = "", **keys: object) -> GithubPublisher:
    token = f"env:TORCA_{login.upper()}"
    return GithubPublisher(token=token, read_token=read_token, config=_config(keys))


def _open(forge: GithubPublisher, *, draft: bool = False) -> str:
    req = PublishRequest(repo=REPO, branch=HEAD, base="main", title="t", body_md="b", draft=draft)
    return forge.open_pull_request(req)


def test_required_checks_from_branch_protection(api: GithubEmulator) -> None:
    api.protect_branch(SLUG, "main", ["test", "lint"])
    api.set_check_run(SLUG, HEAD, "test", "success")
    api.set_check_run(SLUG, HEAD, "optional", "failure")
    status = _forge().check_status(REPO, HEAD)
    assert (status.state, status.failing) == ("pending", [])  # lint has not reported
    assert status.detail == "required checks from the branch protection of main"
    api.set_status(SLUG, HEAD, "lint", "error")
    status = _forge().check_status(REPO, HEAD)
    assert (status.state, status.failing) == ("red", ["lint"])
    assert status.url == f"https://github.com/{SLUG}/commit/{api.head_sha(SLUG, HEAD)}/checks"


@pytest.mark.parametrize(("login", "code"), [("writer", 403), ("boss", 404)])
def test_unreadable_protection_means_all_checks(api: GithubEmulator, login: str, code: int) -> None:
    api.set_check_run(SLUG, HEAD, "optional", "timed_out")
    status = _forge(login).check_status(REPO, HEAD)
    assert (status.state, status.failing) == ("red", ["optional"])
    assert f"HTTP {code}" in status.detail
    assert "all checks count" in status.detail


def test_explicit_required_list(api: GithubEmulator) -> None:
    api.set_check_run(SLUG, HEAD, "test", "skipped")
    api.set_status(SLUG, HEAD, "optional", "failure")
    status = _forge(required_checks=["test"]).check_status(REPO, HEAD)
    assert (status.state, status.failing) == ("green", [])
    assert not any("protection" in r.path for r in api.requests)
    assert _forge(required_checks=["test", "e2e"]).check_status(REPO, HEAD).state == "pending"


def test_pending_then_green(api: GithubEmulator) -> None:
    forge = _forge()
    assert forge.check_status(REPO, HEAD).state == "none"
    api.set_check_run(SLUG, HEAD, "test")
    api.set_status(SLUG, HEAD, "ci", "success")
    assert forge.check_status(REPO, HEAD).state == "pending"
    api.set_check_run(SLUG, HEAD, "test", "success")
    assert forge.check_status(REPO, HEAD).state == "green"


def test_every_page_of_checks_counts(api: GithubEmulator) -> None:
    for i in range(100):
        api.set_check_run(SLUG, HEAD, f"job-{i}", "success")
    api.set_check_run(SLUG, HEAD, "last", "failure")
    assert _forge().check_status(REPO, HEAD).failing == ["last"]


def test_merge_conflict_result(api: GithubEmulator) -> None:
    forge = _forge("writer")
    url = _open(forge)
    api.fail_next("*/merge", 409)  # the head changed during the merge
    assert forge.merge(REPO, url, "merge") == MergeResult(merged=False, reason="conflict")
    api.conflict_pr(SLUG, 1)  # GitHub answers 405 here
    assert forge.merge(REPO, url, "merge") == MergeResult(merged=False, reason="conflict")


def test_merge_not_mergeable(api: GithubEmulator) -> None:
    forge = _forge("writer")
    url = _open(forge, draft=True)
    assert forge.merge(REPO, url, "squash") == MergeResult(merged=False, reason="not_mergeable")


def test_merge_refusals_for_checks_and_rights(api: GithubEmulator) -> None:
    url = _open(_forge("writer"))
    assert _forge("reader").merge(REPO, url, "merge").reason == "denied"
    api.protect_branch(SLUG, "main", ["test"])
    assert _forge("writer").merge(REPO, url, "merge").reason == "checks"


def test_merge_sends_the_method_with_the_write_token(
    api: GithubEmulator, monkeypatch: pytest.MonkeyPatch
) -> None:
    forge = _forge("writer", read_token="env:TORCA_READER")  # noqa: S106
    result = forge.merge(REPO, _open(forge), "rebase")
    assert result.merged
    assert result.sha
    assert api.requests[-1].body == {"merge_method": "rebase"}


def test_merge_errors_raise(api: GithubEmulator) -> None:
    forge = _forge("writer")
    url = _open(forge)
    with pytest.raises(PublisherError, match="not a pull request of"):
        forge.merge(REPO, "https://github.com/example-org/other/pull/1", "merge")
    api.fail_next("*/merge", 502)
    with pytest.raises(PublisherError, match="502"):
        forge.merge(REPO, url, "merge")
    api.fail_next("*/merge", 401)
    with pytest.raises(PublisherAuthError):
        forge.merge(REPO, url, "merge")


def test_required_checks_config_key() -> None:
    assert _config({}).required_checks == "branch_protection"
    assert _config({"required_checks": ["test"]}).required_checks == ["test"]
    with pytest.raises(ValidationError):
        _config({"required_checks": "all"})
    with pytest.raises(ValidationError):
        _config({"required_check": []})
