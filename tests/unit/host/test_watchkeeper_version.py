"""The Watchkeeper stops its child while ``torca_install`` asks for a newer torca."""

from __future__ import annotations

from pathlib import Path

import pytest

import torca
from tests.unit.host.test_watchkeeper import (
    Checks,
    FakeClock,
    Spawner,
    checks,
    clock,
    fake,
    killed,
    make,
    spawner,
    write_meta,
)
from tests.unit.host.test_watchkeeper_drain import queued_run
from torca import paths, prefect_io
from torca.contracts.base import CONTRACT_MAJOR
from torca.host.watchkeeper import HOLD_SETTLE_S, INSTALL_CHECK_TTL_S, Watchkeeper
from torca.prefect_io import StateType
from torca.testing.fake_prefect_io import FakePrefectIO

__all__ = ["checks", "clock", "fake", "killed", "spawner"]  # fixtures shared with test_watchkeeper

OWN = "0.2.0"


def publish(fake: FakePrefectIO, minimum: str) -> None:
    fake.write_variable(
        prefect_io.INSTALL_VARIABLE,
        {"installation": "a1b2", "contract_major": CONTRACT_MAJOR, "min_worker_version": minimum},
    )


@pytest.fixture
def keeper(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> Watchkeeper:
    monkeypatch.setattr(torca, "__version__", OWN)
    publish(fake, "0.0.0")
    keeper = make(tmp_path, fake, clock, spawner, checks, killed)
    keeper.start()
    return keeper


def version_rows(keeper: Watchkeeper) -> list[str]:
    report = keeper.last_report
    assert report is not None
    return [g.detail for g in report.guards if g.name == "version" and not g.ok]


def test_too_old_stops_child_keeps_jobs(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    clock: FakeClock,
    killed: list[int],
    tmp_path: Path,
) -> None:
    keeper.tick()
    child = spawner.last
    assert keeper.child is child
    job = write_meta(tmp_path / "scratch", "job-1", phase="agent_running", pgid=4242)

    publish(fake, "0.3.0")
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    # Held at once: the child takes nothing new, the report names the refusal, and the running
    # job finishes; its process group is not touched.
    hold = keeper.state_dir / paths.HOLD_FILE
    assert hold.exists()
    assert "too old for the Bridge" in hold.read_text()
    assert not child.stopped
    assert killed == []
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is False
    [detail] = version_rows(keeper)
    assert "0.3.0 or newer" in detail
    assert OWN in detail

    # The job ends: now the child stops.
    (job / "meta.json").unlink()
    clock.advance(HOLD_SETTLE_S)
    keeper.tick()
    assert child.stopped
    assert keeper.child is None

    # Not started again while the check fails.
    for _ in range(4):
        clock.advance(INSTALL_CHECK_TTL_S)
        keeper.tick()
    assert len(spawner.children) == 1
    assert version_rows(keeper)


def test_compatible_again_starts_child(
    keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    publish(fake, "9.0.0")
    keeper.tick()
    assert keeper.child is None
    assert spawner.children == []
    assert version_rows(keeper)

    # Read at most once a minute: a change seen early waits for the cache to expire.
    publish(fake, "0.2.0")
    clock.advance(1)
    keeper.tick()
    assert keeper.child is None

    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    assert keeper.child is spawner.last
    assert keeper.version_refusal is None
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is True
    assert version_rows(keeper) == []


def test_unreadable_variable_keeps_running(
    keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    keeper.tick()
    child = spawner.last

    fake.unavailable = True
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    fake.unavailable = False
    assert not child.stopped
    assert keeper.child is child
    assert keeper.version_refusal is None

    # A variable that is gone or malformed is not a refusal either.
    fake.variables.pop(prefect_io.INSTALL_VARIABLE)
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    fake.write_variable(prefect_io.INSTALL_VARIABLE, "not an object")
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    assert keeper.child is child
    assert not child.stopped


def test_too_old_waits_for_a_run_the_child_may_be_starting(
    keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    """CHILD-STOP-GUARD: stopping the child while it starts a run leaves that run Pending."""
    keeper.tick()
    child = spawner.last
    hold = keeper.state_dir / paths.HOLD_FILE
    run_id = queued_run(keeper, fake, StateType.PENDING)  # just taken, no meta.json yet

    publish(fake, "0.3.0")
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    assert hold.exists()  # nothing new is taken
    assert not child.stopped
    assert version_rows(keeper)  # named at once, while the child still waits

    # While Prefect cannot answer, the child stays and still takes nothing new.
    fake.unavailable = True
    clock.advance(INSTALL_CHECK_TTL_S)
    keeper.tick()
    assert not child.stopped
    assert hold.exists()
    fake.unavailable = False

    fake.set_run_state(run_id, StateType.COMPLETED, force=True)
    clock.advance(30)
    keeper.tick()
    assert child.stopped
    assert keeper.child is None
    assert hold.exists()
    assert len(spawner.children) == 1
