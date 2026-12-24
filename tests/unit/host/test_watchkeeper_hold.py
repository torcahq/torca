"""A hard host check fails while the worker child may be starting a run (C5-RETRY-STUCK).

The child must take no new run (``<state_dir>/hold``) and must not be stopped until the run it
took has started or ended: stopping it while the run is Pending kills the run before its job
writes ``meta.json`` and leaves it Pending until ``pending_timeout_s``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.unit.host.test_watchkeeper import (
    HOST,
    Checks,
    FakeClock,
    Spawner,
    checks,
    clock,
    fake,
    keeper,
    killed,
    make,
    spawner,
    write_meta,
)
from tests.unit.host.test_watchkeeper_drain import queued_run
from torca import paths, prefect_io
from torca.host.checks import host_checks
from torca.host.guards import PauseGuard
from torca.host.watchkeeper import Watchkeeper
from torca.model import Pause, PauseReason, PauseScope
from torca.plugins import CheckResult
from torca.prefect_io import StateType
from torca.testing.fake_prefect_io import FakePrefectIO

# fixtures shared with test_watchkeeper
__all__ = ["checks", "clock", "fake", "keeper", "killed", "spawner"]


def fail_and_check(keeper: Watchkeeper, checks: Checks, clock: FakeClock) -> None:
    checks.hard_fail = True
    clock.advance(30)
    keeper.tick()


def test_child_starting_a_run_is_not_stopped_by_a_hard_check(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    checks: Checks,
    clock: FakeClock,
) -> None:
    keeper.start()
    keeper.tick()
    child = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    assert not hold.exists()

    # The child has just taken a run: Pending, no host tag and no meta.json yet.
    run_id = queued_run(keeper, fake, StateType.PENDING)
    fail_and_check(keeper, checks, clock)
    assert hold.exists()  # it takes no new run
    assert not child.stopped
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is False

    # The run started (its job flow tags it with this host) and ended: now the child stops.
    fake.runs[run_id].tags.append(prefect_io.host_tag(keeper.host.name))
    fake.set_run_state(run_id, StateType.RUNNING, force=True)
    fail_and_check(keeper, checks, clock)
    assert not child.stopped
    fake.set_run_state(run_id, StateType.COMPLETED, force=True)
    fail_and_check(keeper, checks, clock)
    assert child.stopped
    assert keeper.child is None

    # Checks pass again: the hold is lifted and a new child starts.
    checks.hard_fail = False
    clock.advance(30)
    keeper.tick()
    assert not hold.exists()
    assert keeper.child is spawner.last
    assert len(spawner.children) == 2


def test_hard_check_keeps_the_child_while_prefect_cannot_say(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    checks: Checks,
    clock: FakeClock,
) -> None:
    keeper.start()
    keeper.tick()
    fake.unavailable = True
    fail_and_check(keeper, checks, clock)
    assert not spawner.last.stopped
    assert (keeper.state_dir / paths.HOLD_FILE).exists()


# ------------------------------------------------------------------------- pause (HOST-PAUSE-SAFE)


class PauseChecks:
    """The real host checks with only the pause guard, on the pauses the Watchkeeper reads."""

    def __init__(self, fake: FakePrefectIO, tmp_path: Path) -> None:
        self.fake = fake
        self.tmp_path = tmp_path
        self.keeper: Watchkeeper | None = None

    def __call__(self, running: int) -> list[CheckResult]:
        assert self.keeper is not None
        return host_checks(
            self.keeper.host,
            prefect_ping=lambda: True,
            probe={},
            state_dir=self.tmp_path / "state",
            pauses=self.fake.read_pauses().pauses,
            running_jobs=running,
            guards=[PauseGuard()],
        )


def host_pause() -> Pause:
    return Pause(
        scope=PauseScope(kind="host", value=HOST),
        reason=PauseReason.MANUAL,
        since=datetime(2026, 1, 1, tzinfo=UTC),
        set_by="cli:tester",
    )


def set_pauses(fake: FakePrefectIO, pauses: list[Pause]) -> None:
    fake.update_pauses(lambda env: env.model_copy(update={"pauses": pauses}))


@pytest.fixture
def paused_keeper(
    tmp_path: Path, fake: FakePrefectIO, clock: FakeClock, spawner: Spawner, killed: list[int]
) -> Watchkeeper:
    pc = PauseChecks(fake, tmp_path)
    keeper = make(tmp_path, fake, clock, spawner, pc, killed)  # type: ignore[arg-type]
    pc.keeper = keeper
    return keeper


def test_a_host_pause_holds_the_child_while_a_job_runs_and_the_resume_lifts_it(
    paused_keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    keeper = paused_keeper
    keeper.start()
    keeper.tick()
    child = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    assert not hold.exists()
    write_meta(keeper.scratch.expanduser(), "torca_a1b2_tickets_1_r1")  # one job runs

    set_pauses(fake, [host_pause()])
    clock.advance(30)
    keeper.tick()
    assert hold.exists()  # the child takes no new run
    assert not child.stopped  # the running job finishes
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is False

    set_pauses(fake, [])
    clock.advance(30)
    keeper.tick()  # one check later
    assert not hold.exists()
    assert keeper.child is child  # the same child takes work again, no restart
    assert not child.stopped


def test_a_stale_hold_file_is_cleared_at_the_start_of_a_healthy_host(
    paused_keeper: Watchkeeper, spawner: Spawner
) -> None:
    keeper = paused_keeper
    hold = keeper.state_dir / paths.HOLD_FILE
    keeper.state_dir.mkdir(parents=True, exist_ok=True)
    hold.write_text("a hard host check fails\n")
    keeper.start()
    assert not hold.exists()  # before any child can read it
    keeper.tick()
    assert not hold.exists()
    assert keeper.child is spawner.last


def test_a_hold_file_is_written_at_the_start_of_a_paused_host(
    paused_keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner
) -> None:
    keeper = paused_keeper
    set_pauses(fake, [host_pause()])
    keeper.start()
    assert (keeper.state_dir / paths.HOLD_FILE).exists()
    keeper.tick()
    assert keeper.child is None
    assert spawner.children == []


# -------------------------------------------------------------- two reasons (CHILD-STOP-GUARD)


def test_the_hold_stays_until_the_second_reason_is_gone(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    checks: Checks,
    clock: FakeClock,
) -> None:
    keeper.start()
    keeper.tick()
    child = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    queued_run(keeper, fake, StateType.PENDING)  # keeps the child alive

    fail_and_check(keeper, checks, clock)
    keeper.version_refusal = "the Bridge needs torca 9.0.0 or newer"
    clock.advance(30)
    keeper.tick()
    assert hold.read_text().splitlines() == [
        "a hard host check fails",
        "this torca is too old for the Bridge: the Bridge needs torca 9.0.0 or newer",
    ]

    checks.hard_fail = False
    clock.advance(30)
    keeper.tick()
    assert hold.exists()  # the refused version is still a reason
    assert hold.read_text().startswith("this torca is too old")
    assert not child.stopped

    keeper.version_refusal = None
    clock.advance(30)
    keeper.tick()
    assert not hold.exists()
    assert keeper.child is child
    assert not child.stopped


def test_a_held_child_asks_an_unreachable_prefect_only_at_the_checks(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    checks: Checks,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each question can take its whole time-out, so asking every few seconds blocks the loop."""
    keeper.start()
    keeper.tick()
    fail_and_check(keeper, checks, clock)
    asked: list[bool] = []
    drained = keeper._drained

    def count() -> bool:
        asked.append(True)
        return drained()

    monkeypatch.setattr(keeper, "_drained", count)
    fake.unavailable = True
    for _ in range(60):
        clock.advance(1)
        keeper.tick()
    assert 1 <= len(asked) <= 3
    assert not spawner.last.stopped

    fake.unavailable = False
    clock.advance(30)
    keeper.tick()
    assert spawner.last.stopped
