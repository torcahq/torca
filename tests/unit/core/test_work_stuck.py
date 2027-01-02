"""WORK-STUCK: one ``work_stuck`` notice when every ready ticket waits for a person."""

import dataclasses
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, SlotInfo
from torca.core.outage import STATE_EVENT
from torca.core.reconcile_steps import StepContext
from torca.core.steps import work_stuck as step_module
from torca.core.work_stuck import hold_up
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.plugins import Notification
from torca.prefect_io import INTAKE_DEPLOYMENT, key_tag
from torca.store import Store

T0 = datetime(2026, 12, 23, 8, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> datetime:
        return self.now


def report(host: str = "host-a", ts: datetime = T0, used: int = 0, **changes: Any) -> HostReport:
    base = HostReport(
        host=host,
        ts=ts,
        accepting=True,
        routes=["default"],
        slots=SlotInfo(limit=2, used=used),
        runners={},
    )
    return base.model_copy(update=changes)


class World:
    """A store, a Prefect double and the step, on one clock."""

    def __init__(self, tmp_path: Path) -> None:
        self.clock = Clock()
        self.path = tmp_path / "torca.db"
        self.store = Store(self.path, clock=self.clock)
        self.prefect = FakePrefectIO(installation="inst01", clock=self.clock)
        self.notices: list[Notification] = []
        self.config = TorcaConfig.model_validate({})

    def add(self, title: str, after: tuple[int, ...] = (), project: str = "api") -> int:
        ticket, _ = self.store.add_ticket(
            project=project, title=title, created_by="test", after=after
        )
        return ticket.id

    def set_state(self, ticket_id: int, state: ItemState, reason: str = "") -> None:
        with self.store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))
            self.store.record(db, ticket_id, "state", body=reason, data={"to": state.value})

    def set_after(self, ticket_id: int, after: list[int]) -> None:
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET after_json = ? WHERE id = ?", (json.dumps(after), ticket_id)
            )

    def host(self, **changes: Any) -> None:
        self.prefect.publish_host_report(report(ts=self.clock.now, **changes))

    def later(self, seconds: float) -> None:
        self.clock.now += timedelta(seconds=seconds)

    def run(self, *, restart: bool = False) -> list[Notification]:
        if restart:  # a new Bridge: a new store object over the same file
            self.store = Store(self.path, clock=self.clock)
        deps = SimpleNamespace(config=self.config, store=self.store, prefect=self.prefect)
        before = len(self.notices)
        step_module.step(
            StepContext(
                deps=cast("Any", deps),
                now=self.clock.now,
                notice=self.notices.append,
                repair=lambda *_: None,
            )
        )
        return self.notices[before:]


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


def chain_behind_blocked(world: World) -> tuple[int, list[int]]:
    """Ticket 1 blocked; 2 after 1, 3 after 2, 4 after 3."""
    root = world.add("Root ticket")
    world.set_state(root, ItemState.BLOCKED, "verify failed:\nnpm test exited 1")
    chain = [world.add("second", (root,))]
    chain.append(world.add("third", (chain[-1],)))
    chain.append(world.add("fourth", (chain[-1],)))
    return root, chain


def test_one_notice_per_episode(world: World) -> None:
    root, _chain = chain_behind_blocked(world)
    world.later(60)
    world.host()
    assert world.run() == []  # not stuck long enough yet

    world.later(1800)
    world.host()
    (notice,) = world.run()
    assert notice.kind == "work_stuck"
    assert notice.severity == "warning"
    assert notice.facts["waiting"] == "3"
    assert notice.facts["top"] == str(root)
    assert f"ticket {root} (api) Root ticket: blocked, 3 waiting behind it" in notice.body_md
    assert "last reason: verify failed: npm test exited 1" in notice.body_md  # one line
    (event,) = [e for e in world.store.list_events() if e.type == "reconcile.work_stuck"]
    assert event.data["waiting"] == 3
    assert event.data["roots"] == [root]

    assert world.run() == []
    assert world.run(restart=True) == []

    # A job starts and ends; still stuck afterwards: a new episode, a new notice.
    world.store.append_event("job.submitted", job_key="k1", data={})
    world.later(60)
    world.store.append_event("job.finished", job_key="k1", data={})
    world.host()
    assert world.run() == []  # the last job ended less than the limit ago
    world.later(1801)
    world.host()
    (again,) = world.run()
    assert again.dedup_key != notice.dedup_key


def test_cancelled_root(world: World) -> None:
    root = world.add("Gone")
    world.set_state(root, ItemState.CANCELLED, "not wanted")
    world.add("needs it", (root,))
    world.later(1900)
    world.host()
    (notice,) = world.run()
    assert "Gone: cancelled, 1 waiting behind it" in notice.body_md


@pytest.mark.parametrize("state", [ItemState.RUNNING, ItemState.CLAIMED])
def test_chain_ending_in_flight_is_not_stuck(world: World, state: ItemState) -> None:
    root = world.add("in flight")
    world.set_state(root, state)
    world.add("after it", (root,))
    world.later(1900)
    world.host()
    assert world.run() == []


def test_a_ticket_behind_a_review_does_not_silence_the_notice(world: World) -> None:
    # As seen on a real store: 260 tickets behind blocked ones, a few behind an open pull request.
    root, chain = chain_behind_blocked(world)
    review = world.add("in review", project="web")
    world.set_state(review, ItemState.IN_REVIEW)
    behind = world.add("behind the review", (review,), project="web")
    world.later(1000)
    with world.store.transaction() as db:  # the review moved on: wait again
        stamp = world.clock.now.isoformat()
        db.execute("UPDATE tickets SET updated_at = ? WHERE id = ?", (stamp, review))
    world.later(1000)
    world.host()
    assert world.run() == []
    world.later(1000)
    world.host()
    (notice,) = world.run()
    assert notice.facts["waiting"] == str(len(chain) + 1)
    assert f"ticket {root} " in notice.body_md
    assert f"ticket {review} (web) in review: in_review, 1 waiting" in notice.body_md
    # `torca status` still lists only what is blocked, cancelled or held.
    held = hold_up(world.store.list_tickets(), world.store.wait_reasons())
    assert [r.ticket.id for r in held.roots()] == [root]
    assert behind not in held.stuck()


def test_one_free_ticket_is_not_stuck(world: World) -> None:
    chain_behind_blocked(world)
    world.add("free")
    world.later(1900)
    world.host()
    assert world.run() == []


def test_no_free_host_is_not_this_notice(world: World) -> None:
    chain_behind_blocked(world)
    world.later(1900)
    assert world.run() == []  # no host report: that is host_offline
    world.prefect.publish_host_report(report(ts=world.clock.now - timedelta(minutes=10)))
    assert world.run() == []  # stale
    world.host(accepting=False)
    assert world.run() == []
    world.host(used=2)
    assert world.run() == []  # no free slot
    world.host()
    assert len(world.run()) == 1


def test_running_job_in_prefect_is_not_stuck(world: World) -> None:
    chain_behind_blocked(world)
    world.later(1900)
    world.host()
    world.prefect.add_deployment(INTAKE_DEPLOYMENT)
    world.prefect.trigger(INTAKE_DEPLOYMENT)  # not a job: it does not count
    assert len(world.run()) == 1
    world.store.append_event("job.submitted", job_key="k1", data={})
    run = world.prefect.trigger(INTAKE_DEPLOYMENT)
    world.prefect.runs[run.id].tags.append(key_tag("k1"))
    assert world.run() == []


def _pause(scope: str, reason: PauseReason = PauseReason.MANUAL) -> Pause:
    return Pause(scope=PauseScope.parse(scope), reason=reason, since=T0, set_by="test")


@pytest.mark.parametrize(
    "pause",
    [_pause("all"), _pause("project:api"), _pause("project:web", PauseReason.TRACKER_DOWN)],
    ids=["all", "project", "outage"],
)
def test_a_pause_explains_it(world: World, pause: Pause) -> None:
    chain_behind_blocked(world)
    world.prefect.update_pauses(lambda env: env.model_copy(update={"pauses": [*env.pauses, pause]}))
    world.later(1900)
    world.host()
    assert world.run() == []


def test_paused_project_left_out_of_the_rest(world: World) -> None:
    chain_behind_blocked(world)
    world.add("free but paused", project="web")
    pause = _pause("project:web")
    world.prefect.update_pauses(lambda env: env.model_copy(update={"pauses": [*env.pauses, pause]}))
    world.later(1900)
    world.host()
    (notice,) = world.run()
    assert notice.facts["waiting"] == "3"


def test_outage_counter_explains_it(world: World) -> None:
    chain_behind_blocked(world)
    world.store.append_event(STATE_EVENT, data={"source": "tracker", "failures": 3})
    world.later(1900)
    world.host()
    assert world.run() == []
    world.store.append_event(STATE_EVENT, data={"source": "tracker", "failures": 0})
    assert len(world.run()) == 1


def test_cycle_does_not_hang_and_is_its_own_root(world: World) -> None:
    a = world.add("a")
    b = world.add("b", (a,))
    c = world.add("c", (b,))
    world.set_after(a, [b])  # a waits for b, b for a
    held = hold_up(world.store.list_tickets(), {})
    (root,) = held.roots()
    assert (root.ticket.id, root.kind, root.behind) == (a, "cycle", 2)
    assert held.stuck() == [a, b, c]
    world.later(1900)
    world.host()
    (notice,) = world.run()
    assert "in a cycle of waits" in notice.body_md


def test_missing_dependency_is_its_own_root(world: World) -> None:
    a = world.add("a")
    b = world.add("b", (a,))
    world.set_after(a, [999])
    (root,) = hold_up(world.store.list_tickets(), {}).roots()
    assert (root.ticket.id, root.kind, root.behind, root.what) == (
        a,
        "missing",
        1,
        "waits for missing ticket 999",
    )
    assert hold_up(world.store.list_tickets(), {}).root_of(b) == root


def test_counts_over_branches_and_overlap(world: World) -> None:
    first = world.add("first")
    second = world.add("second")
    world.set_state(first, ItemState.BLOCKED)
    world.set_state(second, ItemState.HELD)
    both = world.add("both", (first, second))
    behind = world.add("behind", (both,))
    over = world.add("overlaps")
    world.store.replace_wait_reasons(
        {over: ("overlap", {"ticket": str(behind), "path": "x"}, f"overlaps ticket {behind}: x")},
        T0,
    )
    roots = hold_up(world.store.list_tickets(), world.store.wait_reasons()).roots()
    assert [(r.ticket.id, r.behind) for r in roots] == [(first, 3), (second, 3)]


def test_a_push_to_wait_is_followed_and_a_running_holder_is_no_root(world: World) -> None:
    holder = world.add("holder")
    fix = world.add("fix")
    world.store.replace_wait_reasons(
        {fix: ("push_to", {"ticket": str(holder), "branch": "feat"}, "waits")}, T0
    )
    world.set_state(holder, ItemState.RUNNING)
    assert hold_up(world.store.list_tickets(), world.store.wait_reasons()).roots() == []
    world.set_state(holder, ItemState.BLOCKED)
    roots = hold_up(world.store.list_tickets(), world.store.wait_reasons()).roots()
    assert [(r.ticket.id, r.behind) for r in roots] == [(holder, 1)]


def test_long_chain_is_walked_without_recursion(world: World) -> None:
    root = world.add("root")
    world.set_state(root, ItemState.BLOCKED)
    (blocked,) = world.store.list_tickets()
    ready = dataclasses.replace(blocked, state=ItemState.READY)
    # In memory: 5000 tickets in one chain, beyond any recursion limit.
    chain = [dataclasses.replace(ready, id=i, after=(i - 1,)) for i in range(2, 5002)]
    held = hold_up([blocked, *chain], {})
    (found,) = held.roots()
    assert (found.ticket.id, found.behind) == (root, 5000)


def test_cut_to_ten_with_and_more(world: World) -> None:
    for i in range(12):
        root = world.add(f"root {i}")
        world.set_state(root, ItemState.BLOCKED)
        world.add(f"after {i}", (root,))
    world.later(1900)
    world.host()
    (notice,) = world.run()
    assert notice.body_md.count("waiting behind it") == 10
    assert "- and 2 more" in notice.body_md
    assert "12 tickets hold them up" in notice.body_md
