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
from torca.plugins import PublisherAuthError, PublisherUnavailable, RepoNotReachable


class FakePublisher:
    """Answers with a branch, or raises what it was given."""

    def __init__(self, answer: str | Exception | None) -> None:
        self.answer = answer
        self.asked = 0

    def default_branch(self, repo: object) -> str | None:
        self.asked += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture
def bare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    env = Env(tmp_path, monkeypatch)
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
        }
    )
    monkeypatch.setattr("torca.core.repo_access.remote_default_branch", lambda url: "from-git")
    return env


def register(env: Env, address: str = "https://github.com/acme/api") -> ItemRef:
    with env.store.transaction() as db:
        name, _ = repo_store.register_in(db, env.config, address, actor="me", at=NOW)
    repo_store.ensure_imported(env.store, env.config)  # as the Bridge does at its start
    name = "api"
    return env.add(project=name, group="story-1")


def reachable(monkeypatch: pytest.MonkeyPatch, publisher: object) -> None:
    monkeypatch.setattr("torca.core.reconcile.bridge_publisher", lambda cfg, name: publisher)


def test_a_repository_of_the_store_is_claimed_with_a_complete_spec(
    bare: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = FakePublisher("trunk")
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
    publisher = FakePublisher(RepoNotReachable("repository not found"))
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
    publisher.answer = "trunk"
    bare.tracker.requeue(ref, reset=True)
    [chosen] = intake_pass(bare.deps()).selected
    assert chosen.item.ref == ref


def test_an_outage_blocks_nothing_and_is_tried_again(
    bare: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = FakePublisher(PublisherUnavailable("GitHub answered 502"))
    reachable(monkeypatch, publisher)
    bare.host()
    ref = register(bare)
    assert intake_pass(bare.deps()).selected == []
    assert bare.item(ref).state is ItemState.READY
    publisher.answer = "trunk"
    [chosen] = intake_pass(bare.deps()).selected
    assert chosen.spec.repo.base_branch == "trunk"


@pytest.mark.parametrize(
    "publisher",
    [
        FakePublisher(PublisherAuthError("no read_token is configured for this publisher")),
        FakePublisher(RuntimeError("a bug in a plug-in")),
        object(),  # a publisher with no such call
    ],
)
def test_without_an_answer_the_ticket_runs_and_the_branch_is_read_with_git(
    bare: Env, monkeypatch: pytest.MonkeyPatch, publisher: object
) -> None:
    """A Bridge without a read token: the workers have their own access."""
    reachable(monkeypatch, publisher)
    bare.host()
    register(bare)
    [chosen] = intake_pass(bare.deps()).selected
    assert chosen.spec.repo.base_branch == "from-git"


def test_a_publisher_that_cannot_be_made_does_not_stop_the_pass(
    bare: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(config: object, name: str) -> object:
        raise RuntimeError("no such plug-in")

    monkeypatch.setattr("torca.core.reconcile.bridge_publisher", broken)
    bare.host()
    register(bare)
    assert len(intake_pass(bare.deps()).selected) == 1


def test_the_entries_left_in_the_file_are_named_once(bare: Env) -> None:
    from torca.core.intake import _imported

    config = TorcaConfig.model_validate(
        {
            "publishers": {"github": {"type": "github"}},
            "projects": {"web": {"repo": "https://github.com/acme/web", "publisher": "github"}},
        }
    )
    config.keep_file_projects()
    assert "can be deleted" in _imported(bare.store, config)[0]
    assert _imported(bare.store, config) == []
