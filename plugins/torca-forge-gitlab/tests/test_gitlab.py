"""The ``gitlab`` publisher against the GitLab emulator."""

from __future__ import annotations

from pathlib import Path

import pytest
import respx
from torca_forge_gitlab.publisher import GitlabPublisher
from torca_forge_gitlab.testing import GitlabEmulator, MergeRequest, gitlab_api

from torca.config.load import load_config
from torca.config.secrets import SecretResolver
from torca.contracts.jobspec import RepoRef
from torca.forges import MergeReason, is_forge
from torca.plugins import (
    PUBLISHERS,
    PublisherAuthError,
    PublisherError,
    PublishRequest,
)

__all__ = ["gitlab_api"]  # keeps the imported fixture from looking unused

TOKEN = "glpat-" + "FAKE" + "0123456789abcdef"
READ_TOKEN = "glpat-" + "FAKE" + "readonly01234567"
RESOLVER = SecretResolver(environ={"GITLAB_TOKEN": TOKEN, "GITLAB_READ": READ_TOKEN})
REPO = RepoRef(url="https://gitlab.com/example-org/app.git", base_branch="main")
BRANCH = "torca/42-fix-login/r1"


def forge(api_url: str = "https://gitlab.com/api/v4") -> GitlabPublisher:
    return GitlabPublisher(
        token="env:GITLAB_TOKEN",  # noqa: S106 - a reference
        read_token="env:GITLAB_READ",  # noqa: S106 - a reference
        api_url=api_url,
        resolver=RESOLVER,
    )


def request(*, draft: bool = False, labels: list[str] | None = None) -> PublishRequest:
    return PublishRequest(
        repo=REPO,
        branch=BRANCH,
        base="main",
        title="Fix login",
        draft=draft,
        labels=labels or [],
    )


@pytest.fixture
def gitlab(gitlab_api: GitlabEmulator) -> GitlabEmulator:
    gitlab_api.add_project("example-org/app")
    gitlab_api.add_token(TOKEN)
    gitlab_api.add_token(READ_TOKEN, scopes=("read_api",), access_level=20)
    return gitlab_api


def opened(gitlab: GitlabEmulator) -> tuple[str, MergeRequest]:
    url = forge().open_pull_request(request())
    return url, gitlab.find(url)


def test_is_listed_as_a_forge() -> None:
    assert PUBLISHERS["gitlab"] == "torca_forge_gitlab.publisher.GitlabPublisher"
    assert is_forge(GitlabPublisher)


@pytest.mark.parametrize(
    ("url", "path"),
    [
        ("https://gitlab.com/example-org/app.git", "example-org%2Fapp"),
        ("https://gitlab.com/example-org/team/sub/app", "example-org%2Fteam%2Fsub%2Fapp"),
        ("https://gitlab.com/example-org/my.app.git/", "example-org%2Fmy.app"),
        ("ssh://git@gitlab.com/example-org/app.git", "example-org%2Fapp"),
    ],
)
def test_project_path_encoding(gitlab_api: GitlabEmulator, url: str, path: str) -> None:
    gitlab_api.add_token(TOKEN)
    gitlab_api.add_token(READ_TOKEN)
    gitlab_api.add_project(path.replace("%2F", "/"))
    assert forge().pr_state(RepoRef(url=url, base_branch="main"), BRANCH) == "none"
    assert gitlab_api.requests[-1][1] == f"/projects/{path}/merge_requests"


@pytest.mark.parametrize(
    "url", ["https://gitlab.com/app.git", "https://gitlab.com/a/../b", "/srv/repos/app.git"]
)
def test_url_without_a_project(url: str) -> None:
    with pytest.raises(PublisherError, match="cannot find the GitLab project"):
        forge().pr_state(RepoRef(url=url, base_branch="main"), BRANCH)


def test_publish_refused_on_worker() -> None:
    with respx.mock() as router, pytest.raises(PublisherError) as info:
        forge().publish(request())
    assert str(info.value) == "gitlab does not publish from a worker; use a github publisher"
    assert not router.calls


@pytest.mark.parametrize(
    ("scopes", "level", "ok", "detail"),
    [
        (("api",), 40, True, "token can push to example-org/app"),
        (("api",), 50, True, "warning: the token has the api scope and Owner rights"),
        (("api",), 20, False, "cannot push"),
        (("read_api", "write_repository"), 40, False, "needs the api scope"),
    ],
)
def test_token_scope_healthcheck(
    gitlab: GitlabEmulator, scopes: tuple[str, ...], level: int, ok: bool, detail: str
) -> None:
    gitlab.add_token(TOKEN, scopes=scopes, access_level=level)
    result = forge().healthcheck(REPO)
    assert result.ok is ok
    assert detail in result.detail
    assert [r[1] for r in gitlab.requests[:2]] == ["/user", "/personal_access_tokens/self"]


def test_healthcheck_rejected_token(gitlab_api: GitlabEmulator) -> None:
    result = forge().healthcheck()
    assert not result.ok
    assert "401" in result.detail
    assert TOKEN not in result.detail


def test_self_hosted_api_url() -> None:
    api = "https://gitlab.example.org/gitlab/api/v4"
    repo = RepoRef(url="https://gitlab.example.org/gitlab/example-org/app.git", base_branch="main")
    with respx.mock() as router:
        gitlab = GitlabEmulator(router, api)
        gitlab.add_project("example-org/app")
        gitlab.add_token(TOKEN)
        req = request().model_copy(update={"repo": repo})
        url = forge(api).open_pull_request(req)
        assert url == "https://gitlab.example.org/gitlab/example-org/app/-/merge_requests/1"
        assert forge(api).merge(repo, url, "merge").merged
    assert gitlab.requests[0][1] == "/projects/example-org%2Fapp/merge_requests"


def test_api_url_from_config(tmp_path: Path) -> None:
    config = tmp_path / "torca.toml"
    config.write_text(
        '[publishers.store]\ntype = "github"\n'
        '[publishers.gl]\ntype = "gitlab"\ntoken = "env:GITLAB_TOKEN"\n'
        'api_url = "https://gitlab.example.org/api/v4"\n'
        '[projects.app]\nrepo = "https://gitlab.example.org/example-org/app.git"\n'
        'publisher = "store"\npromote_via = "gl"\n'
    )
    loaded = load_config(str(config))
    assert loaded.publishers["gl"].api_url == "https://gitlab.example.org/api/v4"


def test_git_auth_is_the_write_token() -> None:
    token = forge().git_auth(REPO)
    assert token is not None
    assert token.get_secret_value() == TOKEN
    with pytest.raises(PublisherAuthError, match="no token is configured"):
        GitlabPublisher().git_auth(REPO)


def test_open_draft_with_labels(gitlab: GitlabEmulator) -> None:
    url = forge().open_pull_request(request(draft=True, labels=["torca", "bot"]))
    mr = gitlab.find(url)
    assert mr.title == "Draft: Fix login"
    assert mr.labels == ["torca", "bot"]


def test_fork_merge_request_is_ignored(gitlab: GitlabEmulator) -> None:
    _, mr = opened(gitlab)
    mr.source_project_id = 2
    assert forge().find_pr(REPO, BRANCH) is None


@pytest.mark.parametrize(
    ("status", "state"),
    [
        ("created", "pending"),
        ("running", "pending"),
        ("manual", "pending"),
        ("success", "green"),
        ("skipped", "none"),
        ("failed", "red"),
        ("canceled", "red"),
    ],
)
def test_pipeline_states(gitlab: GitlabEmulator, status: str, state: str) -> None:
    _, mr = opened(gitlab)
    gitlab.set_pipeline(mr, status)
    assert forge().check_status(REPO, BRANCH).state == state


def test_red_names_failed_jobs(gitlab: GitlabEmulator) -> None:
    _, mr = opened(gitlab)
    gitlab.set_pipeline(mr, "failed", failed=("lint", "unit"))
    mr.jobs.append({"name": "flaky", "allow_failure": True})
    mr.bridges = [{"name": "downstream", "allow_failure": False}]
    assert forge().check_status(REPO, BRANCH).failing == ["lint", "unit", "downstream"]
    mr.jobs, mr.bridges = [], []
    assert forge().check_status(REPO, BRANCH).failing == ["pipeline 101"]


def test_stale_head_pipeline_is_pending(gitlab: GitlabEmulator) -> None:
    _, mr = opened(gitlab)
    gitlab.set_pipeline(mr, "success")
    assert mr.pipeline is not None
    mr.pipeline["sha"] = "0" * 40
    assert forge().check_status(REPO, BRANCH).state == "pending"
    mr.pipeline["ref"] = "refs/merge-requests/1/merge"  # merged results: a temporary commit
    assert forge().check_status(REPO, BRANCH).state == "green"


def test_squash_option(gitlab: GitlabEmulator) -> None:
    url, mr = opened(gitlab)
    assert forge().merge(REPO, url, "squash").merged
    assert mr.squash


@pytest.mark.parametrize(
    ("status", "detailed", "reason"),
    [
        (405, "draft_status", "not_mergeable"),
        (405, "ci_must_pass", "checks"),
        (405, "conflict", "conflict"),
        (406, "mergeable", "conflict"),
        (409, "mergeable", "not_mergeable"),
        (422, "ci_still_running", "checks"),
        (401, "mergeable", "denied"),
        (403, "mergeable", "denied"),
    ],
)
def test_merge_refusals(
    gitlab: GitlabEmulator, status: int, detailed: str, reason: MergeReason
) -> None:
    url, mr = opened(gitlab)
    mr.detailed_merge_status = detailed
    gitlab.merge_refusal = (status, "refused")
    result = forge().merge(REPO, url, "merge")
    assert (result.merged, result.sha, result.reason) == (False, None, reason)


def test_merge_of_closed_or_rebase_is_not_mergeable(gitlab: GitlabEmulator) -> None:
    url, mr = opened(gitlab)
    assert forge().merge(REPO, url, "rebase").reason == "not_mergeable"
    mr.state = "closed"
    assert forge().merge(REPO, url, "merge").reason == "not_mergeable"
    assert not [r for r in gitlab.requests if r[0] == "PUT"]


def test_merge_refuses_another_projects_url() -> None:
    url = "https://gitlab.com/example-org/other/-/merge_requests/1"
    with pytest.raises(PublisherError, match="not a merge request of"):
        forge().merge(REPO, url, "merge")
