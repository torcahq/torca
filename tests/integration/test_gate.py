"""The merge gate end to end (M2 acceptance 4): the reconcile pass with its ``gate`` step.

The ``promote_via`` publisher is a :class:`~torca.testing.fake_forge.FakeForge`, put in the
built-in publisher table as ``github`` (the configuration only accepts a forge type there), so both
the gate step and reconcile (f) build it from the configuration as they would build GitHub. Every
build returns the same scripted forge.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar

import pytest

from torca import plugins
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.gate import BLOCKED_EVENT, MERGED_EVENT
from torca.core.reconcile import ReconcileDeps, ReconcileOutcome, reconcile_pass
from torca.model import ItemState
from torca.plugins import PublishRequest
from torca.promote import PROMOTED_EVENT
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_notifier import FakeNotifier
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

T0 = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
APP = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")
WEB = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")
FORGE_TYPE = "github"


class SharedForge(FakeForge):
    """The plug-in class put in the table as :data:`FORGE_TYPE`: every build is :attr:`current`."""

    current: ClassVar[FakeForge]

    def __new__(cls, **kwargs: Any) -> FakeForge:  # type: ignore[misc]
        # ``current`` is a plain FakeForge, so ``__init__`` does not run again on it.
        return cls.current


def _config(tmp: Path, *, app_gate: bool = True) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "it01", "data_dir": str(tmp / "data")},
            "publishers": {"repos": {"type": "repos"}, "forge": {"type": FORGE_TYPE}},
            "projects": {
                "app": {
                    "repo": APP.url,
                    "publisher": "repos",
                    "promote_via": "forge",
                    "gate": {"enabled": app_gate},
                },
                "web": {"repo": WEB.url, "publisher": "repos", "promote_via": "forge"},
            },
            "gate": {"ci_timeout_s": 3600},
            "reconcile": {"route_starved_after_s": 10**9},
        }
    )


@dataclass
class Env:
    tmp: Path
    store: Store
    tracker: TicketsTracker
    forge: FakeForge
    config: TorcaConfig
    clock: list[datetime]
    passes: list[ReconcileOutcome] = field(default_factory=list)

    def promote(self, n: int, project: str = "app") -> Ticket:
        """An ``in_review`` ticket of ``project`` promoted at ``T0 + n min``: its branch is on the
        forge with an open pull request and an ``item.promoted`` event."""
        repo = APP if project == "app" else WEB
        branch = f"torca/{n}-fix/r1"
        url = self.forge.open_pull_request(
            PublishRequest(repo=repo, branch=branch, base="main", title=f"Fix {n}")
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
        return self.get(ticket.id)

    def reconcile(self) -> ReconcileOutcome:
        self.clock[0] += timedelta(minutes=1)
        deps = ReconcileDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=FakePrefectIO(),
            clock=lambda: self.clock[0],
            notifiers={"fake": FakeNotifier(self.tmp / "notices.json")},
        )
        out = reconcile_pass(deps)
        self.passes.append(out)
        return out

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def merges(self) -> list[str]:
        return [args[1] for name, args in self.forge.calls if name == "merge"]

    def events(self, kind: str) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events() if e.type == kind]


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    forge = FakeForge(require_branches=False)
    monkeypatch.setitem(plugins.PUBLISHERS, FORGE_TYPE, f"{__name__}.SharedForge")
    monkeypatch.setattr(SharedForge, "current", forge, raising=False)
    clock = [T0 + timedelta(hours=1)]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    return Env(
        tmp=tmp_path,
        store=store,
        tracker=TicketsTracker(store=store),
        forge=forge,
        config=_config(tmp_path),
        clock=clock,
    )


def _no_gate_skips(out: ReconcileOutcome) -> None:
    assert not [s for s in out.skipped if "gate" in s], out.skipped


def test_gate_serial_green_red_green(env: Env) -> None:
    first, second, third = env.promote(1), env.promote(2), env.promote(3)
    env.forge.script_checks(str(first.branch), ["green"])
    env.forge.script_checks(str(second.branch), ["red"], failing=["unit-tests"])
    env.forge.script_checks(str(third.branch), ["green"])

    merged_per_pass: list[int] = []
    for _ in range(6):
        before = len(env.merges())
        _no_gate_skips(env.reconcile())
        merged_per_pass.append(len(env.merges()) - before)

    # No two merges in one pass, and the third only after the second was blocked.
    assert max(merged_per_pass) == 1
    gate_order = [
        (e.type, e.ticket_id)
        for e in env.store.list_events()
        if e.type in (MERGED_EVENT, BLOCKED_EVENT)
    ]
    assert gate_order == [
        (MERGED_EVENT, first.id),
        (BLOCKED_EVENT, second.id),
        (MERGED_EVENT, third.id),
    ]
    assert env.merges() == [first.pr_url, third.pr_url]

    # Merged by the gate, marked done by reconcile (f).
    assert env.get(first.id).state is ItemState.DONE
    assert env.get(third.id).state is ItemState.DONE
    assert [e["pr_url"] for e in env.events(MERGED_EVENT)] == [first.pr_url, third.pr_url]

    # The red one is blocked, naming the failing check.
    blocked = env.get(second.id)
    assert blocked.state is ItemState.BLOCKED
    [event] = env.events(BLOCKED_EVENT)
    assert event["failing"] == ["unit-tests"]
    assert "unit-tests" in str(event["reason"])
    comments = [e.body for e in env.store.ticket_events(second.id) if e.kind == "comment"]
    assert any("`unit-tests`" in body for body in comments)

    # Further passes change nothing.
    calls = len(env.merges())
    env.reconcile()
    assert len(env.merges()) == calls


def test_reconcile_marks_human_merge_done(env: Env) -> None:
    first, second = env.promote(1), env.promote(2)
    env.forge.script_checks(str(first.branch), ["pending"])
    env.forge.script_checks(str(second.branch), ["green"])
    # A person merges the first pull request outside the gate.
    assert env.forge.merge(APP, str(first.pr_url), "merge").merged
    env.forge.calls.clear()

    env.reconcile()
    _no_gate_skips(env.passes[-1])
    assert env.get(first.id).state is ItemState.DONE
    # The gate moved on to the next head and merged it; never the first again.
    assert env.merges() == [second.pr_url]
    assert [e["pr_url"] for e in env.events(MERGED_EVENT)] == [second.pr_url]
    env.reconcile()
    assert env.get(second.id).state is ItemState.DONE


def test_gate_disabled_project_untouched(env: Env) -> None:
    env.config = _config(env.tmp, app_gate=False)
    app = env.promote(1)
    web = env.promote(2, project="web")
    env.forge.script_checks(str(app.branch), ["green"])
    env.forge.script_checks(str(web.branch), ["red"])

    for _ in range(3):
        _no_gate_skips(env.reconcile())

    assert env.merges() == []
    assert not [n for n, _ in env.forge.calls if n == "check_status"]
    assert env.get(app.id).state is ItemState.IN_REVIEW
    assert env.get(web.id).state is ItemState.IN_REVIEW
    assert env.events(MERGED_EVENT) == []
    assert env.events(BLOCKED_EVENT) == []
