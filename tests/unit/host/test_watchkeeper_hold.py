"""A hard host check fails while the worker child may be starting a run (C5-RETRY-STUCK).

The child must take no new run (``<state_dir>/hold``) and must not be stopped until the run it
took has started or ended: stopping it while the run is Pending kills the run before its job
writes ``meta.json`` and leaves it Pending until ``pending_timeout_s``.
"""

from __future__ import annotations

from tests.unit.host.test_watchkeeper import (
    Checks,
    FakeClock,
    Spawner,
    checks,
    clock,
    fake,
    keeper,
    killed,
    spawner,
)
from tests.unit.host.test_watchkeeper_drain import queued_run
from torca import paths, prefect_io
from torca.host.watchkeeper import Watchkeeper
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
