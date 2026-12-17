"""The merge gate end to end (M2-E4-S4b): the reconcile step ``gate`` in full reconcile passes.

The ``promote_via`` publisher is a :class:`~torca.testing.fake_forge.FakeForge`: the plug-in table
entry ``github`` (one of the forge types ``promote_via`` may name) is patched to
:class:`SharedForge`, which hands out this test's forge, so the gate (merges) and reconcile check
(f) (pull request state) see the same pull requests. Prefect is the fake; the store is real.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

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
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

T0 = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
APP = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")
WEB = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")

_FORGE: list[FakeForge] = []


class SharedForge(FakeForge):
    """The plug-in class the patched table entry names: building it gives this test's forge,
    whatever the credentials."""

    def __new__(cls, **_kwargs: Any) -> FakeForge:  # type: ignore[misc]
        return _FORGE[0]


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {"repos": {"type": "repos"}, "gh": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": APP.url,
                    "publisher": "repos",
                    "promote_via": "gh",
                    "gate": {"enabled": True},
                },
                "web": {"repo": WEB.url, "publisher": "repos", "promote_via": "gh"},
            },
            "reconcile": {"route_starved_after_s": 10**9},
        }
    )


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    forge: FakeForge
    config: TorcaConfig
    clock: list[datetime]
    outcomes: list[ReconcileOutcome] = field(default_factory=list)

    def promoted(self, n: int, project: str = "app") -> tuple[int, str]:
        """An ``in_review`` ticket whose result was promoted at ``T0 + n min``: its pull request is
        open on the forge and the ``item.promoted`` event names its branch and commit."""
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
        return ticket.id, branch

    def reconcile(self) -> ReconcileOutcome:
        self.clock[0] += timedelta(minutes=1)
        deps = ReconcileDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=FakePrefectIO(),
            clock=lambda: self.clock[0],
            notifiers={},
        )
        outcome = reconcile_pass(deps)
        self.outcomes.append(outcome)
        return outcome

    def merges(self) -> list[str]:
        return [args[1] for name, args in self.forge.calls if name == "merge"]

    def ticket(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def state(self, ticket_id: int) -> ItemState:
        return self.ticket(ticket_id).state

    def pr_url(self, ticket_id: int) -> str:
        return str(self.ticket(ticket_id).pr_url)

    def events(self, kind: str, ticket_id: int) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events(ticket_id) if e.type == kind]


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Env]:
    forge = FakeForge(base_url="https://github.com", require_branches=False)
    _FORGE[:] = [forge]
    monkeypatch.setitem(plugins.PUBLISHERS, "github", f"{__name__}.SharedForge")
    clock = [T0 + timedelta(hours=1)]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    yield Env(
        store=store,
        tracker=TicketsTracker(store=store),
        forge=forge,
        config=_config(),
        clock=clock,
    )
    _FORGE.clear()


def _gate_skips(outcome: ReconcileOutcome) -> list[str]:
    return [s for s in outcome.skipped if "gate" in s]


def test_gate_serial_green_red_green(env: Env) -> None:
    first, b1 = env.promoted(1)
    second, b2 = env.promoted(2)
    third, b3 = env.promoted(3)
    env.forge.script_checks(b1, ["green"])
    env.forge.script_checks(b2, ["red"], failing=["unit"])
    env.forge.script_checks(b3, ["green"])
    url = {t: env.pr_url(t) for t in (first, second, third)}

    passes: list[list[str]] = []  # the pull requests merged in each pass
    blocked_in: int | None = None  # the pass that blocked the second
    for n in range(6):
        before = len(env.merges())
        outcome = env.reconcile()
        assert _gate_skips(outcome) == []
        passes.append(env.merges()[before:])
        if blocked_in is None and env.state(second) is ItemState.BLOCKED:
            blocked_in = n

    assert max(len(p) for p in passes) == 1  # never two merges in one pass
    assert env.merges() == [url[first], url[third]]
    assert env.state(first) is ItemState.DONE
    assert env.state(third) is ItemState.DONE
    assert env.state(second) is ItemState.BLOCKED
    blocked = env.events(BLOCKED_EVENT, second)
    assert len(blocked) == 1
    assert blocked[0]["failing"] == ["unit"]
    assert "unit" in blocked[0]["reason"]
    assert env.events(MERGED_EVENT, second) == []
    # Done came from reconcile (f), which saw the pull requests merged.
    repaired = [r.subject for o in env.outcomes for r in o.repairs if r.kind == "pr_merged"]
    assert len(repaired) == 2
    # Strictly one at a time: the second is handled after the first merged, the third after the
    # second was blocked.
    first_in = passes.index([url[first]])
    third_in = passes.index([url[third]])
    assert blocked_in is not None
    assert first_in < blocked_in < third_in


def test_reconcile_marks_human_merge_done(env: Env) -> None:
    first, b1 = env.promoted(1)
    second, b2 = env.promoted(2)
    env.forge.script_checks(b1, ["pending"])
    env.forge.script_checks(b2, ["pending"])
    pr = env.pr_url(first)

    env.reconcile()  # the gate waits on the first: checks pending
    assert env.merges() == []
    env.forge.merge(APP, pr, "merge")  # a person merges it on the forge
    env.forge.calls.clear()

    env.reconcile()
    assert env.state(first) is ItemState.DONE
    assert env.events(MERGED_EVENT, first) == []
    assert env.merges() == []
    assert env.state(second) is ItemState.IN_REVIEW  # now the head, still pending


def test_gate_disabled_project_untouched(env: Env) -> None:
    ticket, branch = env.promoted(1, project="web")
    env.forge.script_checks(branch, ["green"])

    for _ in range(3):
        assert _gate_skips(env.reconcile()) == []

    assert env.merges() == []
    assert "check_status" not in env.forge.names()
    assert env.state(ticket) is ItemState.IN_REVIEW
    assert [e for e in env.store.list_events(ticket) if e.type.startswith("gate.")] == []
