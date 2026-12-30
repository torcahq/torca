from collections.abc import Iterator
from pathlib import Path

import pytest
import respx
from pydantic import ValidationError
from torca_forge_gitea.publisher import GiteaPublisher
from torca_forge_gitea.testing import GiteaEmulator

from torca.config.load import ConfigError, load_config
from torca.config.schema import PublisherConfig
from torca.contracts.jobspec import RepoRef
from torca.forges import MergeMethod
from torca.plugins import (
    PublisherAuthError,
    PublisherError,
    PublishRequest,
    SecretResolver,
    load,
)
from torca.policy import PUBLISHER_AUTH_DETAIL

TOKEN = "FAKE" + "0123456789abcdef0123456789abcdef"
READ_TOKEN = "FAKE" + "readonly0123456789abcdef"
SLUG = "example-org/app"
REPO = RepoRef(url=f"http://127.0.0.1:3000/{SLUG}.git", base_branch="main")
BRANCH = "torca/42-fix-login/r1"
API = "http://127.0.0.1:3000/api/v1"


@pytest.fixture
def server() -> Iterator[GiteaEmulator]:
    with respx.mock(assert_all_called=False) as router:
        emulator = GiteaEmulator(router, TOKEN)
        emulator.add_repo(SLUG)
        emulator.add_branch(SLUG, BRANCH)
        yield emulator


def publisher(**over: str) -> GiteaPublisher:
    env = {"TOKEN": TOKEN, "READ": READ_TOKEN}
    refs = {"api_url": API, "token": "env:TOKEN", **over}
    return GiteaPublisher(**refs, resolver=SecretResolver(environ=env))  # type: ignore[arg-type]


def request(**over: object) -> PublishRequest:
    data: dict[str, object] = {
        "repo": REPO,
        "branch": BRANCH,
        "base": "main",
        "title": "Fix login",
        "body_md": "body",
    }
    data.update(over)
    return PublishRequest.model_validate(data)


def test_publish_refused_on_worker(server: GiteaEmulator) -> None:
    with pytest.raises(PublisherError, match="does not publish from a worker"):
        publisher().publish(request(), workspace=None, branch_prefix="torca")
    assert server.requests == []


def test_api_url_required(tmp_path: Path) -> None:
    with pytest.raises(ValidationError) as caught:
        PublisherConfig.model_validate({"type": "gitea"})
    [error] = caught.value.errors()
    assert error["loc"] == ("api_url",)
    assert error["type"] == "missing"
    config = PublisherConfig.model_validate({"type": "gitea", "api_url": API})
    assert isinstance(config.plugin_config, GiteaPublisher.Config)
    assert load("publisher", "gitea") is GiteaPublisher

    path = tmp_path / "torca.toml"
    path.write_text('[publishers.forge]\ntype = "gitea"\n', encoding="utf-8")
    with pytest.raises(ConfigError) as refused:
        load_config(path)
    assert ("publishers.forge.api_url", "required key is missing") in refused.value.problems


@pytest.mark.parametrize(
    "url", ["127.0.0.1:3000/api/v1", "http://user:FAKE@127.0.0.1/api/v1", f"{API}?token=FAKE"]
)
def test_api_url_refused(url: str) -> None:
    with pytest.raises(ValidationError, match="api_url"):
        PublisherConfig.model_validate({"type": "gitea", "api_url": url})


def test_gitea_can_be_promote_via(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))  # not the store of another test
    path = tmp_path / "torca.toml"
    path.write_text(
        '[publishers.store]\ntype = "github"\n'
        f'[publishers.forge]\ntype = "gitea"\napi_url = "{API}"\ntoken = "env:TOKEN"\n'
        f'[projects.app]\nrepo = "{REPO.url}"\npublisher = "store"\npromote_via = "forge"\n',
        encoding="utf-8",
    )
    assert load_config(path).projects["app"].promote_via == "forge"


@pytest.mark.parametrize("method", ["merge", "squash", "rebase"])
def test_merge_methods(server: GiteaEmulator, method: MergeMethod) -> None:
    forge = publisher()
    result = forge.merge(REPO, forge.open_pull_request(request()), method)
    assert result.merged
    assert result.sha == server.repos[SLUG].pulls[1].merge_commit_sha
    assert server.repos[SLUG].pulls[1].merge_method == method
    assert ("POST", f"/repos/{SLUG}/pulls/1/merge", {"Do": method}) in server.requests


@pytest.mark.parametrize(
    ("status", "message", "reason"),
    [
        (405, "Not all required status checks successful", "checks"),
        (405, "User not allowed to merge PR", "denied"),
        (405, "Please try again later", "not_mergeable"),
        (409, "Merge conflict", "conflict"),
        (403, "forbidden", "denied"),
        (422, "invalid", "not_mergeable"),
    ],
)
def test_merge_refusals(server: GiteaEmulator, status: int, message: str, reason: str) -> None:
    forge = publisher()
    url = forge.open_pull_request(request())
    server.merge_answer = (status, message)
    result = forge.merge(REPO, url, "merge")
    assert (result.merged, result.reason, result.sha) == (False, reason, None)


def test_draft_labels_and_no_second_pull_request(server: GiteaEmulator) -> None:
    forge = publisher()
    repo = server.repos[SLUG]
    repo.labels[1] = "torca"
    url = forge.open_pull_request(request(draft=True, labels=["torca", "bot"]))
    assert repo.pulls[1].title == "WIP: Fix login"
    assert repo.pulls[1].labels == [1, 2]
    assert repo.labels == {1: "torca", 2: "bot"}
    assert forge.open_pull_request(request()) == url
    assert forge.merge(REPO, url, "merge").reason == "not_mergeable"


def test_find_pr_reads_every_page_and_deleted_branches(server: GiteaEmulator) -> None:
    server.max_page = 1
    server.add_branch(SLUG, "torca/other/r1")
    forge = publisher()
    forge.open_pull_request(request(branch="torca/other/r1"))
    url = forge.open_pull_request(request())
    server.delete_branch(SLUG, BRANCH)
    pr = forge.find_pr(REPO, BRANCH)
    assert pr is not None
    assert (pr.url, pr.number) == (url, 2)
    server.set_status(SLUG, server.repos[SLUG].pulls[2].head_sha, "ci", "success")
    assert forge.check_status(REPO, BRANCH).state == "green"


def test_check_status_combines_pages(server: GiteaEmulator) -> None:
    server.max_page = 1
    sha = server.repos[SLUG].branches[BRANCH]
    forge = publisher()
    assert forge.check_status(REPO, BRANCH).state == "none"
    server.set_status(SLUG, sha, "lint", "success")
    server.set_status(SLUG, sha, "test", "error", "http://127.0.0.1:3000/run/2")
    status = forge.check_status(REPO, BRANCH)
    assert (status.state, status.failing) == ("red", ["test"])
    assert status.url == "http://127.0.0.1:3000/run/2"


def test_check_status_unknown_branch(server: GiteaEmulator) -> None:
    with pytest.raises(PublisherError, match="not on the forge"):
        publisher().check_status(REPO, "torca/gone/r1")


def test_rejected_token(server: GiteaEmulator) -> None:
    forge = publisher(read_token="env:READ")  # noqa: S106 - a reference
    with pytest.raises(PublisherAuthError, match=PUBLISHER_AUTH_DETAIL):
        forge.pr_state(REPO, BRANCH)
    server.token = "FAKE-other"  # noqa: S105 - not a real token
    check = forge.healthcheck()
    assert not check.ok
    assert TOKEN not in check.detail


def test_healthcheck_permissions(server: GiteaEmulator) -> None:
    forge = publisher()
    assert forge.healthcheck(REPO).ok
    server.repos[SLUG].permissions = {"admin": True, "push": True}
    assert forge.healthcheck(REPO).detail.startswith("warning:")
    server.repos[SLUG].permissions = {"pull": True}
    assert not forge.healthcheck(REPO).ok
