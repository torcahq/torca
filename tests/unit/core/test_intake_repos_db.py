"""Intake with repositories that only the store knows (LEAN-REPOS-DB)."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.unit.core.test_intake import INSTALLATION, NOW, Env
from torca import repo_store
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.core.intake import intake_pass
from torca.model import ItemState
from torca.plugins import CheckResult


class FakePublisher:
    def __init__(self, ok: bool, detail: str = "") -> None:
        self.result = CheckResult(ok=ok, detail=detail)
        self.asked = 0

    def healthcheck(self, repo: object = None) -> CheckResult:
        self.asked += 1
        return self.result


@pytest.fixture
def bare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    env = Env(tmp_path, monkeypatch)
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
        }
    )
    monkeypatch.setattr("torca.core.repo_access.remote_default_branch", lambda url: "trunk")
    return env


def register(env: Env, address: str = "https://github.com/acme/api") -> ItemRef:
    with env.store.transaction() as db:
        name, _ = repo_store.register_in(db, env.config, address, actor="me", at=NOW)
    repo_store.ensure_imported(env.store, env.config)  # as the Bridge does at its start
    name = "api"
    return env.add(project=name, group="story-1")


def reachable(monkeypatch: pytest.MonkeyPatch, publisher: FakePublisher) -> None:
    monkeypatch.setattr("torca.core.reconcile.bridge_publisher", lambda cfg, name: publisher)


def test_a_repository_of_the_store_is_claimed_with_a_complete_spec(
    bare: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = FakePublisher(True)
    reachable(monkeypatch, publisher)
    bare.host()
    ref = register(bare)
    done = intake_pass(bare.deps())
    [chosen] = done.selected
    assert chosen.spec.repo.url == "https://github.com/acme/api"
    assert chosen.spec.repo.base_branch == "trunk"  # the remote's default branch
    assert chosen.spec.project == "api"
    assert bare.item(ref).state is ItemState.CLAIMED
    assert publisher.asked == 1
    with bare.store.read() as db:
        assert repo_store.rows(db)[0].access_checked_at is not None


def test_no_access_blocks_the_ticket_once_and_requeue_runs_it(
    bare: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = FakePublisher(False, "repository not found")
    reachable(monkeypatch, publisher)
    bare.host()
    ref = register(bare)
    assert intake_pass(bare.deps()).selected == []
    assert bare.item(ref).state is ItemState.BLOCKED
    intake_pass(bare.deps())
    assert publisher.asked == 1  # a blocked ticket is not retried
    notes = [e for e in bare.store.ticket_events(int(ref.id)) if e.kind == "comment"]
    assert len(notes) == 1
    assert "api" in notes[0].body
    assert "ticket requeue" in notes[0].body
    publisher.result = CheckResult(ok=True)
    bare.tracker.requeue(ref, reset=True)
    [chosen] = intake_pass(bare.deps()).selected
    assert chosen.item.ref == ref
