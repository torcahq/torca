"""``torca promote --batch`` (M2-E4-S5b): one pull request for a story-file batch, and the reconcile
step ``batch_done`` that marks its tickets done.

Real git (a torca repos entry and a bare "forge" repository the batch branch is pushed to) and a
:class:`~torca.testing.fake_forge.FakeForge` for the pull requests.
"""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from tests.unit.test_codestore_batch import GIT, Entry, git, isolated_git, pytestmark, refs
from torca.codestore import CodeStore
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.batch_promote import BatchError, promote_batch
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps import batch_done
from torca.model import ItemState
from torca.promote import PROMOTED_EVENT, PromoteTarget
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.trackers.tickets import TicketsTracker

__all__ = ["isolated_git", "pytestmark"]  # keeps the imported fixtures from looking unused

BATCH = "b-20261217T100000Z-ab12"
BATCH_BRANCH = f"torca/batch/{BATCH}"


class Env:
    def __init__(self, tmp: Path) -> None:
        self.entry = Entry(tmp)
        self.remote = tmp / "forge.git"
        subprocess.run(  # noqa: S603 - test helper
            [GIT, "init", "-q", "--bare", "-b", "main", str(self.remote)], check=True
        )
        self.repo = RepoRef(url=f"file://{self.remote}", base_branch="main")
        self.store = Store(tmp / DB_NAME)
        self.tracker = TicketsTracker(store=self.store)
        self.forge = FakeForge(require_branches=False)
        self.target = PromoteTarget(
            project="app",
            entry="app",
            forge_repo=self.repo,
            branch_prefix="torca",
            labels=("torca",),
            forge=self.forge,
            pusher=CodeStore(self.entry.path.parent, installation="test"),
            has_verify=True,
        )

    def ticket(
        self,
        title: str,
        filename: str,
        content: str,
        *,
        state: ItemState = ItemState.IN_REVIEW,
        batch: str = BATCH,
        summary: str = "Did it.\n\nMore detail.",
    ) -> int:
        added, _ = self.store.add_ticket(
            project="app", title=title, created_by="cli:tester", batch=batch
        )
        branch = f"torca/{added.id}-t/r1"
        self.entry.result(branch, filename, content)
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ? WHERE id = ?",
                (state.value, branch, added.id),
            )
        self.store.append_event(
            FINISHED_EVENT,
            dedup_key=f"report:{added.id}",
            ticket_id=added.id,
            data={"branch": branch, "verify_passed": True, "summary_md": summary},
        )
        return added.id

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def promote(self, *, dry_run: bool = False) -> Any:
        return promote_batch(
            self.store,
            self.target,
            BATCH,
            entry=self.entry.path,
            tracker=self.tracker,
            source="cli:tester",
            dry_run=dry_run,
        )

    def step(self) -> list[tuple[str, str, str]]:
        repairs: list[tuple[str, str, str]] = []
        config = TorcaConfig.model_validate(
            {
                "publishers": {"store": {"type": "repos"}, "gh": {"type": "github"}},
                "projects": {
                    "app": {
                        "repo": self.repo.url,
                        "publisher": "store",
                        "promote_via": "gh",
                    }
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


def test_batch_one_pr_for_three_tickets(env: Env) -> None:
    ids = [
        env.ticket("One", "one.txt", "1\n"),
        env.ticket("Two", "two.txt", "2\n"),
        env.ticket("Three", "three.txt", "3\n"),
    ]
    env.ticket("Other batch", "other.txt", "x\n", batch="b-other")

    dry = env.promote(dry_run=True)
    assert dry.pr_url is None
    assert "dry run" in dry.skipped_reason
    assert env.forge.prs == []
    assert f"refs/heads/{BATCH_BRANCH}" not in refs(env.entry.path)

    result = env.promote()

    assert result.tickets == ids
    assert result.branch == BATCH_BRANCH
    assert len(env.forge.prs) == 1
    pr = env.forge.prs[0]
    assert pr.title == f"batch {BATCH}: 3 tickets"
    assert pr.head == BATCH_BRANCH
    assert pr.base == "main"
    assert not pr.draft
    for tid, title in zip(ids, ["One", "Two", "Three"], strict=True):
        assert f"- tickets:{tid} {title}: Did it." in pr.body_md
    assert "More detail" not in pr.body_md
    assert refs(env.remote) == {f"refs/heads/{BATCH_BRANCH}": result.pushed_commit}
    subjects = git(env.remote, "log", "--first-parent", "--format=%s", BATCH_BRANCH).splitlines()
    assert subjects[:3] == [f"torca: ticket {i}" for i in reversed(ids)]
    for tid in ids:
        ticket = env.get(tid)
        assert ticket.pr_url == pr.url
        assert ticket.state is ItemState.IN_REVIEW
        promoted = [e.data for e in env.store.list_events(tid) if e.type == PROMOTED_EVENT]
        assert len(promoted) == 1
        assert promoted[0]["mode"] == "batch"
        assert promoted[0]["pr_url"] == pr.url
        assert promoted[0]["batch"] == BATCH
        assert promoted[0]["batch_branch"] == BATCH_BRANCH

    again = env.promote()  # repeating changes nothing
    assert again.pr_url == pr.url
    assert len(env.forge.prs) == 1
    assert len([e for e in env.store.list_events() if e.type == PROMOTED_EVENT]) == 3


def test_batch_conflict_reported_nothing_pushed(env: Env) -> None:
    first = env.ticket("One", "one.txt", "1\n")
    second = env.ticket("Two", "base.txt", "1\nTWO\n3\n")
    third = env.ticket("Three", "base.txt", "1\nTHREE\n3\n")

    with pytest.raises(BatchError, match=rf"ticket {third} conflicts .* base.txt"):
        env.promote()

    assert refs(env.remote) == {}
    assert env.forge.calls == []
    assert f"refs/heads/{BATCH_BRANCH}" not in refs(env.entry.path)
    for tid in (first, second, third):
        ticket = env.get(tid)
        assert ticket.pr_url is None
        assert ticket.state is ItemState.IN_REVIEW
    assert not [e for e in env.store.list_events() if e.type == PROMOTED_EVENT]


def test_batch_needs_all_in_review(env: Env) -> None:
    env.ticket("One", "one.txt", "1\n")
    running = env.ticket("Two", "two.txt", "2\n", state=ItemState.RUNNING)
    own = env.ticket("Three", "three.txt", "3\n")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET pr_url = 'https://forge.example.com/x/pull/9' WHERE id = ?", (own,)
        )

    with pytest.raises(BatchError) as raised:
        env.promote()

    message = str(raised.value)
    assert f"{running} is running" in message
    assert f"{own} has its own pull request" in message
    assert env.forge.calls == []
    assert refs(env.remote) == {}


def test_batch_merge_marks_all_done(env: Env) -> None:
    ids = [env.ticket("One", "one.txt", "1\n"), env.ticket("Two", "two.txt", "2\n")]
    result = env.promote()
    env.forge.calls.clear()

    assert env.step() == []  # open: nothing
    env.forge.prs[0].state = "merged"
    repairs = env.step()

    assert [name for name, _ in env.forge.calls] == ["pr_state", "pr_state"]  # once per pass
    for tid in ids:
        assert env.get(tid).state is ItemState.DONE
    assert [r[0] for r in repairs] == ["pr_merged", "pr_merged"]
    assert repairs[0][1] == f"tickets:{ids[0]}:{result.pr_url}"
    assert env.step() == []  # done tickets are not looked at again


def test_closed_batch_pr_clears_links(env: Env) -> None:
    ids = [env.ticket("One", "one.txt", "1\n"), env.ticket("Two", "two.txt", "2\n")]
    result = env.promote()
    assert result.pr_url is not None
    env.forge.close(result.pr_url)

    repairs = env.step()

    assert [r[0] for r in repairs] == ["batch_pr_closed", "batch_pr_closed"]
    for tid in ids:
        ticket = env.get(tid)
        assert ticket.state is ItemState.IN_REVIEW
        assert ticket.pr_url is None
        comments = [e.body for e in env.store.ticket_events(tid) if e.kind == "comment"]
        assert len(comments) == 1
        assert result.pr_url in comments[0]
    assert env.step() == []

    again = env.promote()  # the batch can be promoted again: a new pull request
    assert again.pr_url != result.pr_url
    assert all(env.get(tid).pr_url == again.pr_url for tid in ids)
