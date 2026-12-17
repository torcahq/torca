"""``resolve_job`` for torca repos projects: the clone URL of the Bridge's entry."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.contracts.parts import ItemRef
from torca.model import WorkItem
from torca.paths import repos_dir, repos_entry

NOW = datetime(2026, 1, 1, tzinfo=UTC)
REPO = "https://github.com/example-org/app.git"


@pytest.fixture(autouse=True)
def _no_data_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TORCA_DATA_DIR", raising=False)


def make_cfg(publisher: str, **extra: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "projects": {"app": {"repo": REPO, "publisher": publisher}},
            "publishers": {"github": {"type": "github"}, "store": {"type": "repos"}},
            **extra,
        }
    )


def make_item() -> WorkItem:
    return WorkItem(
        ref=ItemRef(tracker="tickets", id="7"),
        repo="example-org/app",
        project="app",
        title="Add a thing",
        body="Do it.",
        created_at=NOW,
        updated_at=NOW,
    )


def resolve(cfg: TorcaConfig):
    return resolve_job(make_item(), "app", cfg, 1, "inst")


@pytest.mark.parametrize("ssh_host", [None, "git@bridge.example.org"])
def test_repos_project_gets_store_url_and_local_path(tmp_path: Path, ssh_host):
    data = tmp_path / "data"
    repos: dict[str, str] = {} if ssh_host is None else {"ssh_host": ssh_host}
    spec = resolve(make_cfg("store", bridge={"data_dir": str(data)}, repos=repos))
    entry = f"{data}/repos/app.git"
    assert spec.repo.local_path == entry
    assert spec.repo.http_path == "/git/app.git"
    assert spec.repo.url == (f"file://{entry}" if ssh_host is None else f"ssh://{ssh_host}{entry}")
    assert spec.repo.slug == "example-org/app"
    assert spec.repo.base_branch == "main"
    assert spec.publish.type == "repos"
    assert spec.publish.publisher == "store"


def test_repos_path_configured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    spec = resolve(make_cfg("store", repos={"path": "~/store"}))
    assert spec.repo.local_path == f"{tmp_path}/store/app.git"
    assert spec.repo.url == f"file://{tmp_path}/store/app.git"


def test_repos_dir_is_absolute(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.chdir(tmp_path)
    assert repos_dir(None, "rel") == tmp_path / "rel"
    assert repos_dir("data", None) == tmp_path / "data" / "repos"
    assert repos_entry("data", None, "app") == tmp_path / "data" / "repos" / "app.git"
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "env"))
    assert repos_dir("data", None) == tmp_path / "env" / "repos"


def test_github_project_unchanged():
    spec = resolve(make_cfg("github"))
    assert spec.publish.type == "github"
    # The repo is what resolve_job built before torca repos existed.
    assert spec.repo == RepoRef(url=REPO, base_branch="main", slug="example-org/app")
    # Apart from publish.type, the spec equals the one of a publisher without a table.
    fake = resolve(make_cfg("fake"))
    publish = fake.publish.model_copy(update={"publisher": "github", "type": "github"})
    assert spec == fake.model_copy(update={"publish": publish})


def test_publish_type_none_for_fake():
    spec = resolve(make_cfg("fake"))
    assert spec.publish.type is None
    assert spec.repo.url == REPO
    assert spec.repo.local_path is None
