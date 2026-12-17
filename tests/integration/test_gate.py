"""The merge gate end to end (M2-E4-S4b): promote, then whole reconcile passes.

The ``promote_via`` publisher is a :class:`~torca.testing.fake_forge.FakeForge`, put in the
built-in publisher table in place of ``github``, so the reconcile pass builds it as it builds any
publisher (:func:`torca.core.reconcile.bridge_publisher`, :func:`torca.plugins.load`). Tickets are
promoted with the real :func:`torca.promote.promote`; only the push is replaced. Prefect is the fake
used by the reconcile unit tests.
"""

from __future__ import annotations

import sys
import types
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca import plugins
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.core.gate import BLOCKED_EVENT, MERGED_EVENT, WAITING_EVENT
from torca.core.reconcile import ReconcileDeps, ReconcileOutcome, reconcile_pass
from torca.model import ItemState
from torca.promote import PromoteTarget, promote
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_notifier import FakeNotifier
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

T0 = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")
FORGE_TYPE = "github"
"""``promote_via`` must name a forge type, so the test forge takes the place of ``github``."""
_MODULE = "torca_it_gate_forge"


def _config(*, gate: bool = True) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "it01"},
            "publishers": {"repos": {"type": "repos"}, "forge": {"type": FORGE_TYPE}},
            "projects": {
                "app": {
                    "repo": REPO.url,
                    "publisher": "repos",
                    "promote_via": "forge",
                    "gate": {"enabled": gate},
                },
            },
            "reconcile": {"route_starved_after_s": 10**9},
        }
    )


@dataclass
class SeedingPusher:
    """Stands in for the code store's push: marks the branch as on the forge."""

    forge: FakeForge

    def push_branch(
        self, name: str, url: str, branch: str, token: SecretValue | None, *, branch_prefix: str
    ) -> str:
        self.forge.seed_branch(REPO, branch)
        return f"{len(branch):04d}".ljust(40, "a")


@dataclass
class Env:
    tmp: Path
    store: Store
    tracker: TicketsTracker
    forge: FakeForge
    config: TorcaConfig
    clock: list[datetime]
    merges_per_pass: list[int] = field(default_factory=list)

    def promote(self, n: int) -> tuple[int, str]:
        """An ``in_review`` ticket with result branch ``torca/<n>-fix/r1``, promoted now."""
        branch = f"torca/{n}-fix/r1"
        ticket, _ = self.store.add_ticket(project="app", title=f"Fix {n}", created_by="cli:t")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, runs = 1 WHERE id = ?",
                (ItemState.IN_REVIEW.value, branch, ticket.id),
            )
        target = PromoteTarget(
            project="app",
            entry="app",
            forge_repo=REPO,
            branch_prefix="torca/",
            labels=(),
            forge=self.forge,
            pusher=SeedingPusher(self.forge),
            has_verify=False,
        )
        result = promote(
            self.get(ticket.id),
            target,
            store=self.store,
            tracker=self.tracker,
            source="cli:t",
            mode="manual",
        )
        assert result.pr_url is not None
        self.clock[0] += timedelta(minutes=1)
        return ticket.id, branch

    def reconcile(self) -> ReconcileOutcome:
        before = len(self.merges())
        outcome = reconcile_pass(
            ReconcileDeps(
                config=self.config,
                tracker=self.tracker,
                store=self.store,
                prefect=FakePrefectIO(),
                clock=lambda: self.clock[0],
                notifiers={"fake": FakeNotifier(self.tmp / "notices.json")},
            )
        )
        self.merges_per_pass.append(len(self.merges()) - before)
        self.clock[0] += timedelta(minutes=1)
        return outcome

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def merges(self) -> list[str]:
        return [args[1] for name, args in self.forge.calls if name == "merge"]

    def events(self, kind: str) -> list[Any]:
        return [e for e in self.store.list_events() if e.type == kind]

    def gate_events(self) -> list[str]:
        return [e.type for e in self.store.list_events() if e.type.startswith("gate.")]


def _gate_skips(outcome: ReconcileOutcome) -> list[str]:
    return [s for s in outcome.skipped if s.startswith("step torca.core.steps.gate")]


@pytest.fixture
def forge(monkeypatch: pytest.MonkeyPatch) -> FakeForge:
    """One FakeForge, built by the plug-in table entry ``github`` whatever its arguments."""
    shared = FakeForge()
    module = types.ModuleType(_MODULE)
    module.GateForge = lambda **_kwargs: shared  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, _MODULE, module)
    monkeypatch.setitem(plugins.PUBLISHERS, FORGE_TYPE, f"{_MODULE}.GateForge")
    return shared


def _env(tmp_path: Path, forge: FakeForge, *, gate: bool = True) -> Env:
    clock = [T0]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    return Env(
        tmp=tmp_path,
        store=store,
        tracker=TicketsTracker(store=store),
        forge=forge,
        config=_config(gate=gate),
        clock=clock,
    )


def test_gate_serial_green_red_green(tmp_path: Path, forge: FakeForge) -> None:
    env = _env(tmp_path, forge)
    first, b1 = env.promote(1)
    second, b2 = env.promote(2)
    third, b3 = env.promote(3)
    forge.script_checks(b1, ["green"])
    forge.script_checks(b2, ["red"], failing=["unit"])
    forge.script_checks(b3, ["green"])

    # Pass 1: the head (the first promoted) is green and merged; the others are not looked at.
    assert _gate_skips(env.reconcile()) == []
    assert env.merges() == [env.get(first).pr_url]
    assert env.get(first).state is ItemState.IN_REVIEW  # (f) marks it done next pass
    checked = [args[1] for name, args in forge.calls if name == "check_status"]
    assert checked == [b1]

    # Pass 2: (f) marks the first done; the second is now the head, red, and blocked.
    assert _gate_skips(env.reconcile()) == []
    assert env.get(first).state is ItemState.DONE
    assert env.get(second).state is ItemState.BLOCKED
    states = [e for e in env.store.ticket_events(second) if e.kind == "state"]
    assert "unit" in states[-1].body
    [event] = env.events(BLOCKED_EVENT)
    assert event.ticket_id == second
    assert event.data["failing"] == ["unit"]
    comments = [e.body for e in env.store.ticket_events(second) if e.kind == "comment"]
    assert any("`unit`" in body for body in comments)
    assert env.get(third).state is ItemState.IN_REVIEW

    # Pass 3: the third is the head, green, merged. Pass 4: (f) marks it done.
    env.reconcile()
    assert env.merges() == [env.get(first).pr_url, env.get(third).pr_url]
    env.reconcile()
    assert env.get(third).state is ItemState.DONE
    assert env.get(second).state is ItemState.BLOCKED

    # Never two merges in one pass; more passes change nothing.
    env.reconcile()
    assert env.merges_per_pass == [1, 0, 1, 0, 0]
    assert [e.ticket_id for e in env.events(MERGED_EVENT)] == [first, third]
    assert len(env.events(BLOCKED_EVENT)) == 1


def test_reconcile_marks_human_merge_done(tmp_path: Path, forge: FakeForge) -> None:
    env = _env(tmp_path, forge)
    tid, branch = env.promote(1)
    forge.script_checks(branch, ["pending"])
    env.reconcile()
    assert env.gate_events() == [WAITING_EVENT]
    assert env.merges() == []

    # Someone merges the pull request on the forge, outside the gate.
    pr_url = env.get(tid).pr_url
    assert pr_url is not None
    assert forge.merge(REPO, pr_url, "merge").merged
    env.reconcile()
    assert env.get(tid).state is ItemState.DONE
    assert env.merges() == [pr_url]  # only the human's
    assert env.events(MERGED_EVENT) == []


def test_gate_disabled_project_untouched(tmp_path: Path, forge: FakeForge) -> None:
    env = _env(tmp_path, forge, gate=False)
    tid, branch = env.promote(1)
    forge.script_checks(branch, ["green"])
    env.reconcile()
    env.reconcile()
    assert env.get(tid).state is ItemState.IN_REVIEW
    assert "merge" not in forge.names()
    assert "check_status" not in forge.names()
    assert env.gate_events() == []
