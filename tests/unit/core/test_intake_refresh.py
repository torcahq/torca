"""Intake refreshes a repos project's base branch in torca repos before it submits (R16)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core.test_intake import INSTALLATION, NOW, Env
from tests.unit.support.legacy_repos import with_legacy_repos
from tests.unit.test_codestore import Origin, commit, git, isolated_git
from torca.codestore import CodeStore
from torca.config.schema import TorcaConfig
from torca.core.code_refresh import BaseRefresher, RefreshResult
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import ItemState

__all__ = ["isolated_git"]  # the autouse fixture: an isolated git set-up for every test


def _config(tmp_path: Path, origin_url: str) -> TorcaConfig:
    return with_legacy_repos(
        TorcaConfig.model_validate(
            {
                "bridge": {"installation": INSTALLATION, "data_dir": str(tmp_path / "data")},
                "publishers": {"github": {"type": "github"}, "store": {"type": "github"}},
                "projects": {
                    "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                    "app": {"repo": origin_url, "publisher": "store"},
                },
            }
        ),
        "store",
    )


class RefreshEnv(Env):
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        super().__init__(tmp_path, monkeypatch)
        self.origin = Origin(tmp_path)
        self.config = _config(tmp_path, self.origin.url)
        self.code = CodeStore(tmp_path / "repos", installation=INSTALLATION)
        self.fetches: list[str] = []
        real = self.code.refresh_base

        def refresh_base(name: str, base_branch: str, token: Any = None) -> str:
            self.fetches.append(name)
            return real(name, base_branch, token)

        monkeypatch.setattr(self.code, "refresh_base", refresh_base)

    def deps(self) -> IntakeDeps:
        refresher = BaseRefresher(self.config, self.code)
        return IntakeDeps(
            config=self.config,
            tracker=self.tracker,
            prefect=self.prefect,
            store=self.store,
            clock=lambda: NOW,
            refresh=refresher.refresh,
        )

    def entry_main(self) -> str:
        return git(self.code.entry_path("app"), "rev-parse", "refs/heads/main").stdout.strip()


@pytest.fixture
def renv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RefreshEnv:
    return RefreshEnv(tmp_path, monkeypatch)


class Recorder:
    def __init__(self, result: RefreshResult | None = None) -> None:
        self.calls: list[str] = []
        self.result = result or RefreshResult(ok=True, commit="0" * 40, reason="")

    def __call__(self, project: str) -> RefreshResult:
        self.calls.append(project)
        return self.result


def test_refresh_once_per_project_per_pass(renv: RefreshEnv) -> None:
    renv.host(limit=3)
    refs = [renv.add(f"ticket {n}", project="app") for n in range(3)]

    done = intake_pass(renv.deps())

    assert len(done.selected) == 3
    assert renv.fetches == ["app"]
    assert all(renv.item(ref).state is ItemState.CLAIMED for ref in refs)


def test_job_starts_from_new_base(renv: RefreshEnv) -> None:
    renv.code.ensure_entry("app", renv.origin.url)
    renv.code.refresh_base("app", "main")
    assert renv.entry_main() == renv.origin.first
    commit(renv.origin.work, "b.txt", "b\n")
    git(renv.origin.work, "push", "-q", "origin", "main")
    renv.host()
    renv.add(project="app")

    done = intake_pass(renv.deps())

    assert len(done.selected) == 1
    assert renv.entry_main() == renv.origin.main() != renv.origin.first
    assert done.selected[0].spec.repo.local_path is None  # no longer filled


def test_fetch_failure_with_base_still_submits(
    renv: RefreshEnv, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    renv.code.ensure_entry("app", renv.origin.url)
    renv.code.refresh_base("app", "main")
    renv.config = _config(tmp_path, f"file://{tmp_path / 'gone.git'}")
    renv.host()
    ref = renv.add(project="app")

    with caplog.at_level(logging.WARNING, logger="torca.core.intake"):
        done = intake_pass(renv.deps())

    assert [c.item.ref for c in done.selected] == [ref]
    assert "start from the base the entry has" in caplog.text
    assert renv.entry_main() == renv.origin.first


def test_missing_entry_base_waits_with_reason(renv: RefreshEnv, tmp_path: Path) -> None:
    renv.config = _config(tmp_path, f"file://{tmp_path / 'gone.git'}")
    renv.host(limit=2)
    waits = renv.add("waits", project="app")
    other = renv.add("other project", project="api")

    done = intake_pass(renv.deps())

    assert [c.item.ref for c in done.selected] == [other]
    assert done.waiting[waits].startswith("code store: ")
    assert renv.item(waits).state is ItemState.READY
    assert renv.item(other).state is ItemState.CLAIMED


def test_refresh_that_raises_never_stops_the_pass(renv: RefreshEnv) -> None:
    renv.host(limit=2)
    waits = renv.add("waits", project="app")
    other = renv.add("other project", project="api")

    def boom(project: str) -> RefreshResult:
        raise RuntimeError("FAKE")

    deps = IntakeDeps(
        config=renv.config,
        tracker=renv.tracker,
        prefect=renv.prefect,
        store=renv.store,
        clock=lambda: NOW,
        refresh=boom,
    )
    done = intake_pass(deps)

    assert [c.item.ref for c in done.selected] == [other]
    assert done.waiting[waits] == "code store: refresh failed: FAKE"


def test_github_projects_not_refreshed(renv: RefreshEnv) -> None:
    renv.host()
    ref = renv.add(project="api")
    recorder = Recorder()
    deps = IntakeDeps(
        config=renv.config,
        tracker=renv.tracker,
        prefect=renv.prefect,
        store=renv.store,
        clock=lambda: NOW,
        refresh=recorder,
    )

    done = intake_pass(deps)

    assert [c.item.ref for c in done.selected] == [ref]
    assert recorder.calls == []
    assert BaseRefresher(renv.config, renv.code).refresh("api").ok
    assert renv.fetches == []


def test_dry_run_does_not_fetch(renv: RefreshEnv) -> None:
    renv.host()
    renv.add(project="app")

    done = intake_pass(renv.deps(), dry_run=True)

    assert len(done.selected) == 1
    assert renv.fetches == []
    assert not renv.code.exists("app")
