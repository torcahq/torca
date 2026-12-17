"""The reconcile step ``repos_prune`` (M2-E6-S6b): at most once a day per entry."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from tests.unit.test_codestore_retention import NOW, OLD, Env, git, isolated_git, pytestmark
from torca.config.schema import TorcaConfig
from torca.core.reconcile_steps import StepContext
from torca.core.steps import repos_prune
from torca.model import ItemState
from torca.store import Store

__all__ = ["isolated_git", "pytestmark"]  # keeps the imported fixtures from looking unused


def _config(keep_days: int) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "repos": {"keep_days": keep_days},
            "publishers": {"store": {"type": "repos"}, "gh": {"type": "github"}},
            "projects": {
                "app": {"repo": "example-org/app", "publisher": "store"},
                "other": {"repo": "example-org/other", "publisher": "gh"},
                "missing": {"repo": "example-org/missing", "publisher": "store"},
            },
        }
    )


class Pass:
    def __init__(self, env: Env, keep_days: int = 30) -> None:
        self.clock = [NOW]
        self.store = Store(env.tickets.path, clock=lambda: self.clock[0])
        self.deps = SimpleNamespace(
            config=_config(keep_days), store=self.store, code_store=env.code
        )
        self.repairs: list[tuple[str, str, str]] = []

    def run(self, now: datetime) -> None:
        self.clock[0] = now
        ctx = StepContext(
            deps=cast("Any", self.deps),
            now=now,
            notice=lambda notice: None,
            repair=lambda *args: self.repairs.append(args),
        )
        repos_prune.step(ctx)


def _done(env: Env, store: Store) -> str:
    ticket = env.ticket(ItemState.DONE, OLD)
    with sqlite3.connect(store.path) as db:
        db.execute(
            "UPDATE tickets SET state = 'done', branch = ?, updated_at = ? WHERE id = ?",
            (ticket.branch, "2020-01-01T00:00:00.000000Z", ticket.id),
        )
    assert ticket.branch
    env.push(ticket.branch)
    return ticket.branch


@pytest.fixture
def env(tmp_path: Path) -> Env:
    return Env(tmp_path)


def test_once_a_day_per_entry(env: Env) -> None:
    run = Pass(env)
    _done(env, run.store)
    run.run(NOW)
    assert env.branches() == set()
    assert [kind for kind, _, _ in run.repairs] == ["repos_prune"]
    # One run is remembered per entry, also for an entry that does not exist yet.
    entries = [e.data["entry"] for e in run.store.list_events() if e.type == repos_prune.EVENT]
    assert sorted(entries) == ["app", "missing"]

    # Within a day the entry is not looked at again.
    second = _done(env, run.store)
    run.run(NOW + timedelta(hours=23))
    assert env.branches() == {second}

    run.run(NOW + timedelta(hours=25))
    assert env.branches() == set()
    assert len([e for e in run.store.list_events() if e.type == repos_prune.EVENT]) == 4


def test_keep_days_zero_does_nothing(env: Env) -> None:
    run = Pass(env, keep_days=0)
    branch = _done(env, run.store)
    run.run(NOW)
    assert env.branches() == {branch}
    assert run.store.list_events() == []
    assert git(env.entry, "config", "receive.denyDeletes") == "true"
