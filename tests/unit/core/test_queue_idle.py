"""QUEUES-NOTICE: one ``queue_idle`` notice when a queue starts nothing for hours."""

from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from tests.unit.core.test_work_stuck import Clock, report
from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.core.reconcile_steps import StepContext
from torca.core.steps import queue_idle as step_module
from torca.core.steps import work_stuck as stuck_step
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.plugins import Notification
from torca.prefect_io import PrefectError
from torca.store import Store
from torca.testing.fake_prefect_io import FakePrefectIO

HOURS = 3600
FULL = ("full", {"position": "first", "route": "default"}, "no free slot")


class World:
    def __init__(self, tmp_path: Path, **reconcile: Any) -> None:
        self.clock = Clock()
        self.path = tmp_path / "torca.db"
        self.store = Store(self.path, clock=self.clock)
        self.prefect = FakePrefectIO(installation="inst01", clock=self.clock)
        self.notices: list[Notification] = []
        self.config = TorcaConfig.model_validate({"reconcile": reconcile})
        queue_store.ensure_route_queues(self.store, self.config)
        self.queue = queue_store.find_queue(self.store, "default")[0]
        step_module._first_pass[str(self.path)] = self.clock.now  # the Bridge starts now

    def add(self, after: tuple[int, ...] = (), project: str = "api") -> int:
        ticket, _ = self.store.add_ticket(
            project=project, title="t", created_by="test", after=after
        )
        return ticket.id

    def set_state(self, ticket_id: int, state: ItemState) -> None:
        with self.store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))
            self.store.record(db, ticket_id, "state", data={"to": state.value})

    def reasons(self, **by_id: Any) -> None:
        self.store.replace_wait_reasons(
            {int(k.removeprefix("t")): v for k, v in by_id.items()}, self.clock.now
        )

    def start(self, ticket_id: int, *, queue: str | None = None) -> None:
        data = {} if queue is None else {"queue": queue}
        self.store.append_event(
            "job.submitted",
            job_key=f"k{ticket_id}-{self.clock.now}",
            ticket_id=ticket_id,
            data=data,
        )

    def pause(self, scope: str, reason: PauseReason = PauseReason.MANUAL) -> None:
        pause = Pause(
            scope=PauseScope.parse(scope), reason=reason, since=self.clock.now, set_by="test"
        )
        self.prefect.update_pauses(
            lambda env: env.model_copy(update={"pauses": [*env.pauses, pause]})
        )

    def later(self, seconds: float) -> None:
        self.clock.now += timedelta(seconds=seconds)

    def run(self, *, restart: bool = False, step: Any = step_module) -> list[Notification]:
        if restart:
            self.store = Store(self.path, clock=self.clock)
            step_module._first_pass.pop(str(self.path), None)  # a new Bridge process
        deps = SimpleNamespace(config=self.config, store=self.store, prefect=self.prefect)
        before = len(self.notices)
        step.step(
            StepContext(
                deps=cast("Any", deps),
                now=self.clock.now,
                notice=self.notices.append,
                repair=lambda *_: None,
            )
        )
        return self.notices[before:]

    def events(self, type_: str) -> list[Any]:
        return [e for e in self.store.list_events() if e.type == type_]


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


def test_waiting_less_then_more_than_the_limit(world: World) -> None:
    a, b, c = world.add(), world.add(), world.add()
    cap = ("cap", {"scope": "queue", "name": "default", "limit": 1}, "queue default at its limit")
    world.reasons(**{f"t{a}": cap, f"t{b}": cap, f"t{c}": FULL})
    world.later(6 * HOURS - 60)
    assert world.run() == []
    world.later(61)
    (notice,) = world.run()
    assert notice.kind == "queue_idle"
    assert notice.severity == "warning"
    assert notice.facts["queue"] == "default"
    assert notice.facts["waiting"] == "3"
    assert notice.facts["reason"] == "limit reached"
    assert "limit reached (2 of 3)" in notice.body_md
    assert "since 2026-12-23T08:00:00+00:00" in notice.body_md
    (event,) = world.events("reconcile.queue_idle")
    assert event.data["queue"] == world.queue.id
    assert event.data["waiting"] == 3


def test_one_notice_per_episode_also_over_a_restart(world: World) -> None:
    world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    assert world.run() == []
    world.later(7 * HOURS)
    assert world.run(restart=True) == []


def test_a_start_ends_the_episode(world: World) -> None:
    a, b = world.add(), world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.start(a, queue=world.queue.id)
    world.set_state(a, ItemState.RUNNING)
    world.later(HOURS)
    assert world.run() == []  # it started something an hour ago
    world.later(6 * HOURS)
    (notice,) = world.run()
    assert notice.facts["waiting"] == "1"
    assert b


def test_a_start_without_a_queue_tag_counts_for_the_tickets_queue(world: World) -> None:
    a = world.add()
    world.add()
    world.later(5 * HOURS)
    world.start(a)  # submitted before queues had ids
    world.later(2 * HOURS)
    assert world.run() == []


def test_nothing_to_start_ends_the_episode(world: World) -> None:
    a = world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.set_state(a, ItemState.HELD)
    assert world.run() == []
    assert len(world.events("reconcile.queue_idle_ended")) == 1
    assert world.run() == []
    assert len(world.events("reconcile.queue_idle_ended")) == 1  # written once
    world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1  # a new episode


def test_paused_queue_or_all_by_a_person(world: World) -> None:
    world.add()
    world.later(7 * HOURS)
    world.pause(f"queue:{world.queue.id}")
    assert world.run() == []
    world.prefect.update_pauses(lambda env: env.model_copy(update={"pauses": []}))
    world.pause("all")
    assert world.run() == []


def test_a_queue_paused_by_a_budget_is_named(world: World) -> None:
    a = world.add()
    world.pause(f"queue:{world.queue.id}", PauseReason.BUDGET)
    paused = ("paused", {"scope": "queue", "value": world.queue.id, "queue": "default"}, "paused")
    world.reasons(**{f"t{a}": paused})
    world.later(7 * HOURS)
    (notice,) = world.run()
    assert notice.facts["reason"] == "queue paused"


def test_project_paused_by_a_person_left_out(world: World) -> None:
    world.add(project="web")
    world.pause("project:web")
    world.later(7 * HOURS)
    assert world.run() == []


def test_only_tickets_that_wait_for_another_ticket(world: World) -> None:
    root = world.add()
    world.set_state(root, ItemState.RUNNING)
    behind = world.add((root,))
    other = world.add()
    world.reasons(
        **{
            f"t{behind}": ("after", {"tickets": [root]}, f"waits for ticket {root}"),
            f"t{other}": ("overlap", {"ticket": root, "path": "src"}, "overlaps"),
        }
    )
    world.later(7 * HOURS)
    assert world.run() == []


def test_a_done_prerequisite_starts_the_wait_when_it_finished(world: World) -> None:
    root = world.add()
    behind = world.add((root,))
    world.set_state(root, ItemState.RUNNING)
    world.later(5 * HOURS)
    world.set_state(root, ItemState.DONE)
    world.later(2 * HOURS)
    assert world.run() == []  # free for two hours only
    world.later(4 * HOURS)
    (notice,) = world.run()
    assert notice.facts["waiting"] == "1"
    assert behind


def test_both_notices_due_at_once(world: World) -> None:
    root = world.add()
    world.set_state(root, ItemState.BLOCKED)
    world.add((root,))
    free = world.add(project="web")
    world.pause("project:web", PauseReason.BUDGET)  # work_stuck leaves the project out
    world.reasons(**{f"t{free}": ("budget", {"scope": "project", "value": "web"}, "budget")})
    world.later(7 * HOURS)
    world.prefect.publish_host_report(report(ts=world.clock.now))
    (stuck,) = world.run(step=stuck_step)
    (idle,) = world.run()
    assert stuck.kind == "work_stuck"
    assert idle.kind == "queue_idle"
    assert idle.facts["waiting"] == "1"  # only the free ticket, not the one behind the root
    assert idle.facts["reason"] == "budget reached"


def test_switched_off(tmp_path: Path) -> None:
    world = World(tmp_path, queue_idle_after_s=0)
    world.add()
    world.later(70 * HOURS)
    assert world.run() == []


def test_a_failed_read_sends_nothing(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.add()
    world.later(7 * HOURS)

    def fail() -> None:
        raise PrefectError("down")

    monkeypatch.setattr(world.prefect, "read_pauses", fail)
    assert world.run() == []
    monkeypatch.undo()

    import sqlite3

    def broken(*_: object, **__: object) -> None:
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(world.store, "list_tickets", broken)
    assert world.run() == []
    assert world.events("reconcile.queue_idle") == []


def _resume(world: World) -> None:
    world.prefect.update_pauses(lambda env: env.model_copy(update={"pauses": []}))


@pytest.mark.parametrize(
    ("scope", "reason"),
    [
        ("all", PauseReason.MANUAL),
        ("queue", PauseReason.MANUAL),
        ("project:api", PauseReason.MANUAL),
        ("all", PauseReason.TRACKER_DOWN),
    ],
)
def test_the_wait_starts_again_when_a_hold_ends(
    world: World, scope: str, reason: PauseReason
) -> None:
    a = world.add()
    world.later(HOURS)
    assert world.run() == []
    world.pause(f"queue:{world.queue.id}" if scope == "queue" else scope, reason)
    paused = ("paused", {"scope": "all", "value": None}, "paused")
    world.reasons(**{f"t{a}": paused})
    world.later(8 * HOURS)
    assert world.run() == []
    _resume(world)
    world.later(60)
    assert world.run() == []  # no intake pass yet, and the old reason is stale: no false alarm
    world.later(6 * HOURS - 120)
    assert world.run() == []
    world.later(120)
    (notice,) = world.run()
    assert "since 2026-12-23T17:01:00+00:00" in notice.body_md  # the first pass after the hold
    held = [e.data["why"] for e in world.events("reconcile.queue_idle_ended")]
    assert held == ["held", "resumed"]  # each written once


def test_a_bridge_that_was_off_counts_from_its_start(world: World) -> None:
    world.add()
    world.later(HOURS)
    assert world.run() == []
    world.later(24 * HOURS)  # the Bridge was off for a day, or upgraded with old tickets waiting
    assert world.run(restart=True) == []
    world.later(6 * HOURS - 60)
    assert world.run() == []
    world.later(60)
    (notice,) = world.run()
    assert "since 2026-12-24T09:00:00+00:00" in notice.body_md


def test_a_short_project_pause_sends_no_second_notice(world: World) -> None:
    world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.pause("project:api")
    world.later(60)
    assert world.run() == []
    _resume(world)
    world.later(60)
    assert world.run() == []
    world.later(HOURS)
    assert world.run() == []
    assert [e.data["why"] for e in world.events("reconcile.queue_idle_ended")] == [
        "held",
        "resumed",
    ]


def test_a_start_after_the_notice_ends_the_episode(world: World) -> None:
    a, b = world.add(), world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.start(a, queue=world.queue.id)
    world.set_state(a, ItemState.RUNNING)
    world.later(60)
    assert world.run() == []
    (ended,) = world.events("reconcile.queue_idle_ended")
    assert ended.data["why"] == "started"
    world.set_state(a, ItemState.DONE)
    world.later(7 * HOURS)
    (notice,) = world.run()  # a new episode, though no newer start than the one it ended with
    assert notice.facts["waiting"] == "1"
    assert b


def test_the_starts_are_not_read_while_no_wait_is_long(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.core import queue_idle

    world.add()
    calls: list[dict[str, Any]] = []
    real = queue_idle._starts

    def spy(*args: Any) -> Any:
        calls.append(dict(args[2]))
        return real(*args)

    monkeypatch.setattr(queue_idle, "_starts", spy)
    world.later(HOURS)
    assert world.run() == []
    assert calls == [{}]  # nothing to read
    world.later(6 * HOURS)
    assert len(world.run()) == 1
    assert list(calls[-1]) == [world.queue.id]
