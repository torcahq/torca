"""The Watchkeeper polls ``<route>@<runner>`` for the runners available here (docs/queues.md)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from torca_testing.fake_prefect_io import FakePrefectIO

from tests.unit.host.test_watchkeeper import (
    ROUTES,
    Checks,
    FakeClock,
    Spawner,
    checks,
    clock,
    fake,
    killed,
    make,
    queues_of,
    spawner,
    write_meta,
)
from tests.unit.host.test_watchkeeper_drain import queued_run
from torca import paths
from torca.config.schema import RunnerConfig
from torca.host.watchkeeper import BACKOFF_START_S, HOLD_SETTLE_S, Watchkeeper, set_auth_flag
from torca.plugins import RunnerProbe
from torca.prefect_io import RouteInfo, StateType

__all__ = ["checks", "clock", "fake", "killed", "spawner"]  # fixtures shared with test_watchkeeper

RUNNERS = {
    "claude": RunnerConfig.model_validate({"type": "fake"}),
    "codex": RunnerConfig.model_validate({"type": "fake"}),
}


def _keeper(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
    available: dict[str, bool],
) -> Watchkeeper:
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, runners=RUNNERS)

    def probe(name: str) -> Callable[[], RunnerProbe]:
        return lambda: RunnerProbe(available=available[name], authenticated=True)

    keeper.probes = {name: probe(name) for name in RUNNERS}
    keeper.host.guards.probe_ttl_s = 0  # see every change of `available` at once
    return keeper


def test_only_available_runners_polled(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    set_auth_flag(keeper.state_dir, "claude")  # flagged runners stay; the auth guard declines
    keeper.start()
    keeper.tick()
    assert queues_of(spawner.calls[0][0]) == ["default@claude"]


def test_runner_set_change_restarts_child_when_idle(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper.start()
    keeper.tick()
    first = spawner.last

    # Codex is installed while a job runs: the child keeps running.
    job = write_meta(keeper.scratch, "job-1", updated=clock.time())
    available["codex"] = True
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert not first.stopped
    assert len(spawner.calls) == 1

    # The job ends: the child is held, and restarts on the new queues once it has seen the hold.
    (job / "meta.json").unlink()
    clock.advance(1)
    keeper.tick()
    assert not first.stopped
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert first.stopped
    assert len(spawner.calls) == 2
    assert queues_of(spawner.calls[1][0]) == ["default@claude", "default@codex"]

    # Codex is removed again (no job running): restarted as soon as the hold is seen.
    available["codex"] = False
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert spawner.children[1].stopped
    assert queues_of(spawner.calls[2][0]) == ["default@claude"]


def test_bare_queue_polled_while_kept(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    routes = {
        "default": RouteInfo("default", (), queues=("default@claude", "default@codex", "default")),
        "special": ROUTES["special"],
    }
    available = {"claude": True, "codex": True}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper._read_routes = lambda: routes
    keeper.start()
    keeper.tick()
    assert queues_of(spawner.calls[0][0]) == ["default@claude", "default@codex", "default"]

    # `bridge apply` retired the empty bare queue. It still exists, so the running child keeps
    # polling it harmlessly and is not restarted for it.
    routes["default"] = RouteInfo("default", (), queues=("default@claude", "default@codex"))
    first = spawner.last
    for _ in range(3):
        clock.advance(keeper.check_interval_s)
        keeper.tick()
    assert not first.stopped
    assert len(spawner.calls) == 1

    # The next child start no longer polls it.
    first.code = 1
    keeper.tick()  # the child exited: restarted after the backoff
    clock.advance(BACKOFF_START_S)
    keeper.tick()
    assert queues_of(spawner.calls[1][0]) == ["default@claude", "default@codex"]


def test_runner_set_change_waits_for_a_run_the_child_may_be_starting(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    """CHILD-STOP-GUARD: no meta.json yet does not mean the child is idle."""
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper.start()
    keeper.tick()
    first = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    run_id = queued_run(keeper, fake, StateType.PENDING)  # just taken by the child

    available["codex"] = True
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert hold.exists()  # it takes nothing new
    assert not first.stopped
    clock.advance(1)
    keeper.tick()
    assert not first.stopped
    assert len(spawner.calls) == 1

    fake.set_run_state(run_id, StateType.COMPLETED, force=True)
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert first.stopped
    assert len(spawner.calls) == 2
    assert queues_of(spawner.calls[1][0]) == ["default@claude", "default@codex"]
    assert not hold.exists()


def test_runner_set_change_is_not_put_off_for_ever_by_a_busy_host(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper.runner_set_wait_s = 600
    keeper.start()
    keeper.tick()
    first = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    job = write_meta(keeper.scratch, "job-1", updated=clock.time())

    available["codex"] = True
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert not hold.exists()  # it keeps taking work, as before
    clock.advance(600)
    keeper.tick()
    assert hold.exists()  # waited long enough: nothing new, so the host drains
    assert not first.stopped  # the running job finishes first

    (job / "meta.json").unlink()
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert first.stopped
    assert queues_of(spawner.calls[1][0]) == ["default@claude", "default@codex"]
    assert not hold.exists()


def test_runner_set_change_back_lifts_the_hold(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper.start()
    keeper.tick()
    first = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    queued_run(keeper, fake, StateType.PENDING)

    available["codex"] = True
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert hold.exists()
    available["codex"] = False
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert not hold.exists()
    assert keeper.child is first
    assert not first.stopped


def test_an_idle_child_is_not_stopped_before_it_has_seen_the_hold(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    """A poll that began before the hold may still take a run after Prefect said "idle"."""
    available = {"claude": True, "codex": False}
    keeper = _keeper(tmp_path, fake, clock, spawner, checks, killed, available)
    keeper.start()
    keeper.tick()
    first = spawner.last

    available["codex"] = True
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert (keeper.state_dir / paths.HOLD_FILE).exists()
    assert not first.stopped  # not in the tick that writes the hold

    run_id = queued_run(keeper, fake, StateType.PENDING)  # that poll took a run
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert not first.stopped

    fake.set_run_state(run_id, StateType.COMPLETED, force=True)
    clock.advance(keeper.check_interval_s)
    keeper.tick()
    assert first.stopped
    assert len(spawner.calls) == 2
