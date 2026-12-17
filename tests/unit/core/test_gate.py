"""The merge gate core (:mod:`torca.core.gate`) against a scripted forge."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.gate import (
    BLOCKED_EVENT,
    DENIED_EVENT,
    MERGED_EVENT,
    WAITING_EVENT,
    gate_queue,
    gate_step,
)
from torca.core.reconcile import ReconcileDeps
from torca.core.reconcile_steps import StepContext
from torca.forges import MergeResult
from torca.model import ItemState
from torca.plugins import Notification, PublishRequest
from torca.promote import PROMOTED_EVENT
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")


def _config(**gate: object) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {"gh": {"type": "github"}, "repos": {"type": "repos"}},
            "projects": {
                "app": {
                    "repo": REPO.url,
                    "publisher": "repos",
                    "promote_via": "gh",
                    "gate": {"enabled": True},
                },
                "web": {
                    "repo": "https://github.com/example-org/web.git",
                    "publisher": "repos",
                    "promote_via": "gh",
                },
            },
            "gate": {"ci_timeout_s": 3600, **gate},
        }
    )


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    forge: FakeForge
    config: TorcaConfig
    clock: list[datetime]
    notices: list[Notification] = field(default_factory=list)

    def ticket(self, n: int, project: str = "app") -> tuple[int, str]:
        """An ``in_review`` ticket promoted at ``T0 + n min``, with an open pull request."""
        branch = f"torca/{n}-fix/r1"
        url = self.forge.open_pull_request(
            PublishRequest(repo=REPO, branch=branch, base="main", title=f"Fix {n}")
        )
        ticket, _ = self.store.add_ticket(project=project, title=f"Fix {n}", created_by="cli:t")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
                (ItemState.IN_REVIEW.value, branch, url, ticket.id),
            )
        saved = self.clock[0]
        self.clock[0] = T0 + timedelta(minutes=n)
        self.store.append_event(
            PROMOTED_EVENT,
            dedup_key=f"{PROMOTED_EVENT}:{ticket.id}:{branch}",
            ticket_id=ticket.id,
            data={"branch": branch, "pr_url": url, "commit": f"{n:040x}"},
        )
        self.clock[0] = saved
        return ticket.id, branch

    def run(self, at: datetime | None = None) -> None:
        now = at or self.clock[0]
        self.clock[0] = now
        deps = ReconcileDeps(
            config=self.config, tracker=self.tracker, store=self.store, prefect=FakePrefectIO()
        )
        ctx = StepContext(deps=deps, now=now, notice=self.notices.append, repair=lambda *a: None)
        gate_step(ctx, lambda project: self.forge, self.store, now)

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def events(self, kind: str) -> list[int | None]:
        return [e.ticket_id for e in self.store.list_events() if e.type == kind]

    def merges(self) -> list[str]:
        return [args[1] for name, args in self.forge.calls if name == "merge"]


@pytest.fixture
def env(tmp_path: Path) -> Env:
    clock = [T0 + timedelta(hours=1)]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    return Env(
        store=store,
        tracker=TicketsTracker(store=store),
        forge=FakeForge(require_branches=False),
        config=_config(),
        clock=clock,
    )


def test_green_merges_head_only(env: Env) -> None:
    second, b2 = env.ticket(2)
    first, b1 = env.ticket(1)  # promoted earlier, so the head
    env.forge.script_checks(b1, ["green"])
    env.forge.script_checks(b2, ["green"])
    env.run()
    assert env.merges() == [env.get(first).pr_url]
    assert env.forge.prs[1].merge_method == "squash"
    assert env.events(MERGED_EVENT) == [first]
    # Left for reconcile (f) to mark done.
    assert env.get(first).state is ItemState.IN_REVIEW
    assert env.get(second).state is ItemState.IN_REVIEW
    assert env.notices == []


def test_red_blocks_names_checks(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["red"], failing=["lint", "unit (3.12)"])
    env.run()
    ticket = env.get(tid)
    assert ticket.state is ItemState.BLOCKED
    comments = [e.body for e in env.store.ticket_events(tid) if e.kind == "comment"]
    assert len(comments) == 1
    assert "`lint`" in comments[0]
    assert "`unit (3.12)`" in comments[0]
    assert env.merges() == []
    assert [n.kind for n in env.notices] == ["gate_failed"]
    assert "lint" in env.notices[0].title


def test_ci_timeout_blocks(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["pending"])
    start = env.clock[0]
    env.run(start)
    env.run(start + timedelta(seconds=3600))  # not yet older than the timeout
    assert env.get(tid).state is ItemState.IN_REVIEW
    assert env.notices == []
    env.run(start + timedelta(seconds=3601))
    assert env.get(tid).state is ItemState.BLOCKED
    blocked = [e for e in env.store.list_events() if e.type == BLOCKED_EVENT]
    assert [e.data["reason"] for e in blocked] == ["ci timeout"]
    assert [n.kind for n in env.notices] == ["gate_failed"]
    assert env.merges() == []


def test_conflict_blocks(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["green"])
    url = env.get(tid).pr_url
    assert url is not None
    env.forge.script_merge(url, MergeResult(merged=False, reason="conflict"))
    env.run()
    assert env.get(tid).state is ItemState.BLOCKED
    blocked = [e for e in env.store.list_events() if e.type == BLOCKED_EVENT]
    assert [e.data["reason"] for e in blocked] == ["merge refused: conflict"]
    assert env.events(MERGED_EVENT) == []


def test_one_at_a_time_per_project(env: Env) -> None:
    first, b1 = env.ticket(1)
    second, b2 = env.ticket(2)
    other, b3 = env.ticket(3, project="web")  # gate off for web
    for branch in (b1, b2, b3):
        env.forge.script_checks(branch, ["green"])
    env.run()
    assert env.merges() == [env.get(first).pr_url]
    env.run()  # first merged, waiting for reconcile (f): the next is the head
    assert env.merges() == [env.get(first).pr_url, env.get(second).pr_url]
    env.run()
    assert len(env.merges()) == 2
    assert env.get(other).state is ItemState.IN_REVIEW
    assert [e.ticket.id for e in gate_queue(env.store, "app")] == [first, second]


def test_head_waits_holds_queue(env: Env) -> None:
    first, b1 = env.ticket(1)
    _, b2 = env.ticket(2)
    env.forge.script_checks(b1, ["pending"])
    env.forge.script_checks(b2, ["green"])
    env.run()
    assert env.merges() == []
    assert env.get(first).state is ItemState.IN_REVIEW


def test_denied_notifies_no_change(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["green"])
    url = env.get(tid).pr_url
    assert url is not None
    denied = MergeResult(merged=False, reason="denied")
    env.forge.script_merge(url, denied, denied)
    env.run()
    env.run()
    assert env.get(tid).state is ItemState.IN_REVIEW
    assert env.events(DENIED_EVENT) == [tid]
    assert [n.kind for n in env.notices] == ["gate_failed"]
    assert env.events(BLOCKED_EVENT) == []


def test_repeat_pass_idempotent(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["red"], failing=["ci"])
    env.run()
    assert env.get(tid).state is ItemState.BLOCKED

    def comments() -> list[str | None]:
        return [e.body for e in env.store.ticket_events(tid) if e.kind == "comment"]

    before = ([e.id for e in env.store.list_events()], comments(), len(env.notices))
    for _ in range(2):
        # Put the ticket back at the head, so the pass reaches it and only dedup keeps it quiet.
        with env.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ? WHERE id = ?", (ItemState.IN_REVIEW.value, tid)
            )
        assert [e.ticket.id for e in gate_queue(env.store, "app")] == [tid]
        env.run()
        assert env.get(tid).state is ItemState.BLOCKED
    after = ([e.id for e in env.store.list_events()], comments(), len(env.notices))
    assert after == before
    assert len(before[1]) == 1
    assert before[2] == 1
    keys = [e.dedup_key for e in env.store.list_events() if e.type.startswith("gate.")]
    assert f"gate:{tid}:{1:040x}:block" in keys


def test_repeat_wait_and_merge_idempotent(env: Env) -> None:
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["pending", "pending", "green"])
    env.run()
    env.run()  # still the head, still pending: no second gate.waiting
    assert env.events(WAITING_EVENT) == [tid]
    env.run()
    env.run()  # merged head is skipped, not merged again
    assert env.merges() == [env.get(tid).pr_url]
    assert env.events(MERGED_EVENT) == [tid]
    assert env.events(WAITING_EVENT) == [tid]
    assert env.notices == []


def test_merge_checks_times_out(env: Env) -> None:
    tid, branch = env.ticket(1)
    _, b2 = env.ticket(2)
    env.forge.script_checks(branch, ["green"])
    env.forge.script_checks(b2, ["green"])
    url = env.get(tid).pr_url
    assert url is not None
    checks = MergeResult(merged=False, reason="checks")
    env.forge.script_merge(url, *([checks] * 4))
    start = env.clock[0]
    env.run(start)
    env.run(start + timedelta(seconds=3600))  # not yet older than the timeout
    assert env.get(tid).state is ItemState.IN_REVIEW
    assert env.notices == []
    env.run(start + timedelta(seconds=3601))
    assert env.get(tid).state is ItemState.BLOCKED
    blocked = [e for e in env.store.list_events() if e.type == BLOCKED_EVENT]
    assert [e.data["reason"] for e in blocked] == ["merge refused: checks (ci timeout)"]
    assert [n.kind for n in env.notices] == ["gate_failed"]
    assert env.events(MERGED_EVENT) == []


def test_required_checks_ignore_other_failures(env: Env) -> None:
    env.config = _config(required_checks=["unit"])
    tid, branch = env.ticket(1)
    env.forge.script_checks(branch, ["red"], failing=["docs"])
    env.run()
    assert env.get(tid).state is ItemState.IN_REVIEW
    env.forge.script_checks(branch, ["red"], failing=["docs", "unit"])
    env.run()
    assert env.get(tid).state is ItemState.BLOCKED
