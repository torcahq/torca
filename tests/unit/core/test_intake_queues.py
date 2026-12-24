"""Intake with ticket queues: each ticket's queue, the ``torca-queue:<id>`` tag, and running jobs
counted per queue after a restart (``docs/ticket-queues.md``)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, _with_queues, intake_pass
from torca.plan import Candidate
from torca.prefect_io import RunInfo
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
INSTALLATION = "inst01"


class Env:
    def __init__(self, tmp_path: Path) -> None:
        self.store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
        self.tracker = TicketsTracker(store=self.store)
        self.prefect = FakePrefectIO(installation=INSTALLATION, clock=lambda: NOW)
        self.config = TorcaConfig.model_validate(
            {
                "bridge": {"installation": INSTALLATION},
                "publishers": {"github": {"type": "github"}},
                "projects": {
                    "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                    "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
                },
            }
        )
        self.prefect.publish_host_report(
            HostReport(
                host="host-a",
                ts=NOW - timedelta(seconds=5),
                accepting=True,
                routes=["default"],
                slots=SlotInfo(limit=10, used=0),
                runners={
                    "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
                },
            )
        )
        queue_store.ensure_route_queues(self.store, self.config)

    def deps(self) -> IntakeDeps:
        return IntakeDeps(
            config=self.config,
            tracker=self.tracker,
            prefect=self.prefect,
            store=self.store,
            clock=lambda: NOW,
        )

    def add(self, project: str, n: int) -> list[int]:
        return [
            self.store.add_ticket(project=project, title=f"t{i}", created_by="cli:octo")[0].id
            for i in range(n)
        ]

    def nightly(self, max_running: int | None = 1) -> str:
        change = queue_store.add_queue(
            self.store, "nightly", priority="low", max_running=max_running, actor="cli:octo"
        )
        queue_store.assign_queue(self.store, "nightly", projects=["web"], actor="cli:octo")
        return change.queue.id


def _tags(env: Env) -> dict[str, set[str]]:
    return {
        next(t for t in r.tags if t.startswith("torca-project:")): set(r.tags)
        for r in env.prefect.find_runs(["torca"])
    }


def test_upgrade_queues_change_nothing_and_tag_the_runs(tmp_path: Path) -> None:
    env = Env(tmp_path)
    assert not queue_store.queue_shares_in_effect(env.store)
    env.add("api", 2)
    env.add("web", 2)
    done = intake_pass(env.deps())
    assert len(done.selected) == 4
    default = queue_store.find_queue(env.store, "default")[0].id
    for run in env.prefect.find_runs(["torca"]):
        assert f"torca-queue:{default}" in run.tags
    assert set(done.queue_of.values()) == {"default"}


def test_queue_limit_holds_across_a_restart(tmp_path: Path) -> None:
    env = Env(tmp_path)
    nightly = env.nightly(max_running=1)
    assert queue_store.queue_shares_in_effect(env.store)
    env.add("api", 2)
    web = env.add("web", 3)
    first = intake_pass(env.deps())
    assert sorted(c.spec.project for c in first.selected) == ["api", "api", "web"]
    waits = {ref.id: why for ref, why in first.waiting.items()}
    assert waits[str(web[1])] == "queue nightly is at its limit of 1"
    assert any(f"torca-queue:{nightly}" in tags for tags in _tags(env).values())

    # A new Bridge process: the queue's running job is read back from the run's tag.
    again = intake_pass(env.deps())
    assert again.selected == []
    assert {ref.id: why for ref, why in again.waiting.items()}[str(web[1])] == (
        "queue nightly is at its limit of 1"
    )


def test_dry_run_names_the_queue_of_each_ticket(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.nightly(max_running=None)
    api = env.add("api", 1)
    web = env.add("web", 1)
    seen = intake_pass(env.deps(), dry_run=True)
    names = {ref.id: name for ref, name in seen.queue_of.items()}
    assert names == {str(api[0]): "default", str(web[0]): "nightly"}
    assert env.prefect.find_runs(["torca"]) == []


def test_a_pass_that_cannot_read_the_queues_starts_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without the queues, tickets of a paused or full queue would start."""
    env = Env(tmp_path)
    env.add("api", 1)

    def broken(*_: object) -> queue_store.QueueMap:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(queue_store, "queue_map", broken)
    with pytest.raises(sqlite3.OperationalError):
        intake_pass(env.deps())
    assert env.prefect.find_runs(["torca"]) == []


def _run(tags: list[str]) -> RunInfo:
    return RunInfo(id=tags[0], name="r", state=None, tags=("torca", *tags))


def test_a_run_without_the_tag_counts_for_its_tickets_queue(tmp_path: Path) -> None:
    env = Env(tmp_path)
    nightly = env.nightly()
    web = env.add("web", 1)
    default = queue_store.find_queue(env.store, "default")[0].id
    runs = [
        _run(["torca-project:web", f"torca-ticket:tickets/{web[0]}", "torca-route:default"]),
        _run(["torca-project:api", f"torca-queue:{default}", "torca-ticket:tickets/999"]),
        # A tag of a queue that is gone: its ticket's queue now.
        _run(["torca-project:web", "torca-queue:q_gone00", f"torca-ticket:tickets/{web[0]}"]),
    ]
    candidates: list[Candidate] = []
    _, queues = _with_queues(env.deps(), candidates, runs)
    assert queues is not None
    assert queues.running == {nightly: 2, default: 1}
    assert queues.running_in_queue == {(nightly, "web"): 2, (default, "api"): 1}
    assert queues.shares


def test_a_pass_that_cannot_publish_the_bindings_holds_only_bound_queues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """QUEUES-MACHINES: a bound queue's runs are not submitted while the workers may not know
    the binding; the other queues start as before. The next pass publishes and starts them."""
    from torca.prefect_io import PrefectError

    env = Env(tmp_path)
    gpu = queue_store.add_queue(
        env.store, "gpu", actor="cli:octo", machines=["host:host-a"]
    ).queue.id
    queue_store.assign_queue(env.store, "gpu", projects=["web"], actor="cli:octo")
    api = env.add("api", 1)
    web = env.add("web", 1)

    def fail(name: str, value: object) -> None:
        raise PrefectError("variables unavailable")

    monkeypatch.setattr(env.prefect, "write_variable", fail)
    first = intake_pass(env.deps())
    assert [c.item.ref.id for c in first.selected] == [str(api[0])]
    why = {ref.id: r for ref, r in first.reasons.items()}[str(web[0])]
    assert (why.code, why.args["queue"], why.args["published"]) == ("machines", "gpu", False)
    assert "could not be published" in why.text

    monkeypatch.undo()
    again = intake_pass(env.deps())
    assert [c.item.ref.id for c in again.selected] == [str(web[0])]
    published = env.prefect.variables["torca_machines"]
    assert isinstance(published, dict)
    queues = published["queues"]
    assert isinstance(queues, dict)
    assert queues[gpu] == ["host:host-a"]
    tags = _tags(env)["torca-project:web"]
    assert {f"torca-queue:{gpu}", "torca-machines"} <= tags
