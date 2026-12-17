"""The Watchkeeper polls ``<route>@<runner>`` for the runners available here (docs/queues.md)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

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
from torca.config.schema import RunnerConfig
from torca.host.watchkeeper import BACKOFF_START_S, Watchkeeper, set_auth_flag
from torca.plugins import RunnerProbe
from torca.prefect_io import RouteInfo
from torca.testing.fake_prefect_io import FakePrefectIO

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

    # The job ends: the next tick restarts the child on the new queues.
    (job / "meta.json").unlink()
    clock.advance(1)
    keeper.tick()
    assert first.stopped
    assert len(spawner.calls) == 2
    assert queues_of(spawner.calls[1][0]) == ["default@claude", "default@codex"]

    # Codex is removed again (no job running): restarted at once.
    available["codex"] = False
    clock.advance(keeper.check_interval_s)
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
