"""QUEUES-NOTICE: one ``queue_idle`` notice when a queue starts nothing for hours."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from tests.unit.core.test_work_stuck import Clock, report
from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.core.queue_idle import reason_label
from torca.core.reconcile_steps import StepContext
from torca.core.steps import queue_idle as step_module
from torca.core.steps import work_stuck as stuck_step
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.plugins import Notification
from torca.prefect_io import PrefectError
from torca.store import Store, WaitReasonRow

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
        assert self.run() == []  # the Bridge starts now: its first pass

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

    def later(self, seconds: float, *, off: bool = False) -> None:
        """Let ``seconds`` pass; unless the Bridge is ``off``, its passes in between ran (the
        last one an interval ago), as the store's pass mark records."""
        self.clock.now += timedelta(seconds=seconds)
        if not off:
            interval = timedelta(seconds=self.config.reconcile.interval_s)
            self.store.swap_queue_idle_pass(self.clock.now - interval)

    def run(self, *, restart: bool = False, step: Any = step_module) -> list[Notification]:
        if restart:
            self.store = Store(self.path, clock=self.clock)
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
        """The events of ``type_``, without the marks of a Bridge start."""
        return [
            e
            for e in self.store.list_events()
            if e.type == type_ and e.data.get("why") != "bridge_start"
        ]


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
    fix = world.add()
    world.reasons(
        **{
            f"t{behind}": ("after", {"tickets": [root]}, f"waits for ticket {root}"),
            f"t{other}": ("overlap", {"ticket": root, "path": "src"}, "overlaps"),
            f"t{fix}": ("push_to", {"ticket": root, "branch": "feat"}, "waits"),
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
    world.later(24 * HOURS, off=True)  # the Bridge was off for a day, or upgraded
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


@pytest.mark.parametrize("scope", ["all", "queue", "project:api"])
def test_a_hold_after_the_notice_does_not_send_it_again(world: World, scope: str) -> None:
    a = world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.pause(f"queue:{world.queue.id}" if scope == "queue" else scope)
    world.later(60)
    assert world.run() == []
    _resume(world)
    world.later(60)
    assert world.run() == []
    world.later(7 * HOURS)
    assert world.run() == []  # it still started nothing: the same episode
    world.start(a, queue=world.queue.id)
    world.set_state(a, ItemState.RUNNING)
    world.add()
    world.later(60)
    assert world.run() == []
    world.later(7 * HOURS)
    assert len(world.run()) == 1  # it started something: a new episode


def test_a_bridge_off_after_the_notice_does_not_send_it_again(world: World) -> None:
    world.add()
    world.later(7 * HOURS)
    assert len(world.run()) == 1
    world.later(HOURS, off=True)
    assert world.run(restart=True) == []
    world.later(7 * HOURS)
    assert world.run() == []


def test_slow_passes_are_no_bridge_start(world: World) -> None:
    world.add()
    sent = 0
    for _ in range(8 * HOURS // 600):
        world.later(600, off=True)  # each pass runs long, so the next ones are skipped
        sent += len(world.run())
    assert sent == 1
    starts = [e for e in world.store.list_events() if e.data.get("why") == "bridge_start"]
    assert len(starts) == 1  # the first pass of all


def test_a_comment_does_not_start_the_wait_again(world: World) -> None:
    done = world.add()
    world.set_state(done, ItemState.DONE)
    ticket = world.add(after=(done,))
    world.later(5 * HOURS)
    world.store.add_ticket_event(ticket, "comment", body="any news?")
    world.store.add_ticket_event(done, "comment", body="thanks")
    world.later(2 * HOURS)
    assert len(world.run()) == 1


def _other(world: World) -> str:
    return queue_store.add_queue(world.store, "other", actor="test").queue.id


@pytest.mark.parametrize("what", ["ticket", "project", "default"])
def test_a_ticket_moved_to_a_queue_waits_there_from_then(world: World, what: str) -> None:
    a = world.add()
    other = _other(world)
    world.later(7 * HOURS)
    assert [n.facts["queue"] for n in world.run()] == ["default"]
    if what == "ticket":
        queue_store.assign_queue(world.store, "other", tickets=[a], actor="test")
    elif what == "project":
        queue_store.assign_queue(world.store, "other", projects=["api"], actor="test")
    else:
        with world.store.transaction() as db:
            db.execute("UPDATE queues SET route = NULL")  # so the default queue takes the ticket
        queue_store.rename_queue(world.store, "default", "main", actor="test")
        queue_store.set_queue(world.store, "other", default=True, actor="test")
    world.later(60)
    assert world.run() == []
    world.later(6 * HOURS)
    (notice,) = world.run()
    assert notice.facts["queue_id"] == other
    assert notice.facts["since"] == "2026-12-23T15:00:00+00:00"


def test_a_refused_deletion_leaves_the_wait_as_it_was(world: World) -> None:
    a = world.add()
    _other(world)
    queue_store.assign_queue(world.store, "other", tickets=[a], actor="test")
    world.later(7 * HOURS)
    assert [n.facts["queue"] for n in world.run()] == ["other"]
    with pytest.raises(queue_store.QueueConflict):  # the ticket is not finished
        queue_store.delete_queue(world.store, "other", actor="test", config=world.config)
    world.later(HOURS)
    assert world.run() == []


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


def _fresh_step() -> Any:
    """The step as a new process sees it: every module of the step imported again, as Prefect
    runs each reconcile pass in a fresh subprocess."""
    import importlib

    from torca.core import queue_idle

    importlib.reload(queue_idle)
    return importlib.reload(step_module)


def _passes(world: World, seconds: float) -> list[Notification]:
    """A pass every reconcile interval for ``seconds``, each in a fresh step."""
    interval = world.config.reconcile.interval_s
    found: list[Notification] = []
    for _ in range(int(seconds // interval)):
        world.clock.now += timedelta(seconds=interval)
        found += world.run(step=_fresh_step())
    return found


def test_a_pass_keeps_nothing_in_memory_one_notice_over_seven_hours(tmp_path: Path) -> None:
    world = World(tmp_path, interval_s=300)
    world.add()
    (notice,) = _passes(world, 7 * HOURS)
    assert "since 2026-12-23T08:00:00+00:00" in notice.body_md
    assert [e.data["why"] for e in world.store.list_events() if e.data.get("queue") == "*"] == [
        "bridge_start"  # only the first pass marks a start; the others write no event
    ]


def test_a_day_off_between_passes_counts_from_the_restart(tmp_path: Path) -> None:
    world = World(tmp_path, interval_s=300)
    world.add()
    assert _passes(world, 3 * HOURS) == []
    world.clock.now += timedelta(days=1)  # the Bridge was off
    assert world.run(step=_fresh_step()) == []  # waited 27 hours, but nobody looked for 24
    assert _passes(world, 6 * HOURS - 300) == []
    (notice,) = _passes(world, 300)
    assert "since 2026-12-24T11:00:00+00:00" in notice.body_md


def test_the_first_pass_after_an_upgrade_counts_from_there(tmp_path: Path) -> None:
    world = World(tmp_path)
    with world.store.transaction() as db:
        db.execute("DELETE FROM queue_idle_pass")  # a store of the version before: no pass yet
    world.add()
    world.later(7 * HOURS, off=True)
    assert world.run() == []
    world.later(6 * HOURS)
    assert len(world.run()) == 1


def test_a_queue_whose_machines_take_no_work_says_so() -> None:
    since = datetime(2026, 6, 1, 12, tzinfo=UTC)
    row = WaitReasonRow(1, "machines", {"queue": "gpu"}, "queue gpu: no machine", since)
    assert reason_label(row) == "none of its machines takes work"
