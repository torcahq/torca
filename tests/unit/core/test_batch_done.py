"""The reconcile step ``batch_done`` for batch pull requests that an earlier torca promoted.

The pull request, its link on each ticket and the ``item.promoted`` event are written directly:
``torca promote --batch`` was removed with torca repos, but its rows stay in the store.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.reconcile_steps import StepContext
from torca.core.steps import batch_done
from torca.model import ItemState
from torca.plugins import PublishRequest
from torca.promote import PROMOTED_EVENT
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.trackers.tickets import TicketsTracker

BATCH_BRANCH = "torca/batch/b-20261217T100000Z-ab12"


class Env:
    def __init__(self, tmp: Path) -> None:
        self.repo = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")
        self.store = Store(tmp / DB_NAME)
        self.tracker = TicketsTracker(store=self.store)
        self.forge = FakeForge(require_branches=False)
        request = PublishRequest(repo=self.repo, branch=BATCH_BRANCH, base="main", title="batch")
        self.pr_url = self.forge.open_pull_request(request)

    def ticket(self, title: str) -> int:
        added, _ = self.store.add_ticket(project="app", title=title, created_by="cli:tester")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
                (ItemState.IN_REVIEW.value, f"torca/{added.id}-t/r1", self.pr_url, added.id),
            )
        self.store.append_event(
            PROMOTED_EVENT,
            dedup_key=f"{PROMOTED_EVENT}:{added.id}",
            ticket_id=added.id,
            data={"mode": "batch", "pr_url": self.pr_url, "batch_branch": BATCH_BRANCH},
        )
        return added.id

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def step(self) -> list[tuple[str, str, str]]:
        repairs: list[tuple[str, str, str]] = []
        config = TorcaConfig.model_validate(
            {
                "publishers": {"gh": {"type": "github"}},
                "projects": {
                    "app": {"repo": self.repo.url, "publisher": "gh", "promote_via": "gh"}
                },
            }
        )
        deps = SimpleNamespace(
            config=config,
            store=self.store,
            tracker=self.tracker,
            publisher=lambda name: self.forge if name == "gh" else None,
        )
        ctx = StepContext(
            deps=cast("Any", deps),
            now=datetime(2026, 12, 17, tzinfo=UTC),
            notice=lambda notice: None,
            repair=lambda *args: repairs.append(args),
        )
        batch_done.step(ctx)
        return repairs


@pytest.fixture
def env(tmp_path: Path) -> Env:
    return Env(tmp_path)


def test_batch_merge_marks_all_done(env: Env) -> None:
    ids = [env.ticket("One"), env.ticket("Two")]
    env.forge.calls.clear()

    assert env.step() == []  # open: nothing
    env.forge.prs[0].state = "merged"
    repairs = env.step()

    assert [name for name, _ in env.forge.calls] == ["pr_state", "pr_state"]  # once per pass
    for tid in ids:
        assert env.get(tid).state is ItemState.DONE
    assert [r[0] for r in repairs] == ["pr_merged", "pr_merged"]
    assert repairs[0][1] == f"tickets:{ids[0]}:{env.pr_url}"
    assert env.step() == []  # done tickets are not looked at again


def test_closed_batch_pr_clears_links(env: Env) -> None:
    ids = [env.ticket("One"), env.ticket("Two")]
    env.forge.close(env.pr_url)

    repairs = env.step()

    assert [r[0] for r in repairs] == ["batch_pr_closed", "batch_pr_closed"]
    for tid in ids:
        ticket = env.get(tid)
        assert ticket.state is ItemState.IN_REVIEW
        assert ticket.pr_url is None
        comments = [e.body for e in env.store.ticket_events(tid) if e.kind == "comment"]
        assert len(comments) == 1
        assert env.pr_url in comments[0]
    assert env.step() == []
