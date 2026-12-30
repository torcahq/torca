"""``resolve_job``: the clone is the project's repository; local_path/http_path stay empty."""

from datetime import UTC, datetime
from typing import Any

import pytest

from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)
REPO = "https://github.com/example-org/app.git"


@pytest.fixture(autouse=True)
def _no_data_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TORCA_DATA_DIR", raising=False)


def make_cfg(publisher: str, **extra: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "projects": {"app": {"repo": REPO, "publisher": publisher}},
            "publishers": {"github": {"type": "github"}},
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


def test_repo_never_gets_local_or_http_path():
    spec = resolve(make_cfg("github"))
    assert spec.repo.local_path is None
    assert spec.repo.http_path is None
