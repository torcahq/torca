"""``torca worker drain``: the stop file the Watchkeeper honours, and the command that writes it."""

from __future__ import annotations

import json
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
    spawner,
    write_meta,
)
from torca import paths, prefect_io
from torca.control import PartialSuccess, PolicyRefused
from torca.control import worker as control
from torca.host.watchkeeper import DRAIN_FILE, Watchkeeper
from torca.prefect_io import StateType
from torca.testing.fake_prefect_io import FakePrefectIO

# fixtures shared with test_watchkeeper
__all__ = ["checks", "clock", "fake", "keeper", "killed", "spawner"]


def drain_file(keeper: Watchkeeper) -> Path:
    keeper.state_dir.mkdir(parents=True, exist_ok=True)
    return keeper.state_dir / DRAIN_FILE


def finish(job: Path) -> None:
    meta = json.loads((job / "meta.json").read_text())
    meta["phase"] = "reported"
    (job / "meta.json").write_text(json.dumps(meta))


def host_run(fake: FakePrefectIO, state: StateType) -> str:
    """A flow run tagged with this host, in ``state``."""
    run = fake.trigger(prefect_io.JOB_DEPLOYMENT)
    fake.runs[run.id].tags.append(prefect_io.host_tag(HOST))
    fake.set_run_state(run.id, state, force=True)
    return run.id


def test_drain_stops_child_keeps_jobs(
    keeper: Watchkeeper,
    fake: FakePrefectIO,
    spawner: Spawner,
    clock: FakeClock,
    killed: list[int],
    tmp_path: Path,
) -> None:
    keeper.start()
    keeper.tick()
    child = spawner.last
    job = write_meta(tmp_path / "scratch", "job-1", pgid=4242)
    run_id = host_run(fake, StateType.RUNNING)

    drain_file(keeper).write_text("by someone\n")
    clock.advance(1)
    keeper.tick()
    assert not child.stopped  # stopping it would kill the job's flow run

    finish(job)  # the job is done, but its flow run still works
    clock.advance(1)
    keeper.tick()
    assert not child.stopped

    fake.set_run_state(run_id, StateType.COMPLETED, force=True)
    clock.advance(1)
    keeper.tick()
    assert child.stopped
    assert keeper.child is None
    assert killed == []
    clock.advance(3600)
    keeper.tick()
    assert len(spawner.children) == 1


def test_drain_keeps_child_while_prefect_is_down(
    keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    keeper.start()
    keeper.tick()
    drain_file(keeper).write_text("by someone\n")
    fake.unavailable = True
    clock.advance(1)
    keeper.tick()
    assert not spawner.last.stopped


def test_drain_does_not_start_a_child(keeper: Watchkeeper, spawner: Spawner) -> None:
    drain_file(keeper).write_text("by someone\n")
    keeper.start()
    keeper.tick()
    assert spawner.children == []


def test_undrain_restarts(keeper: Watchkeeper, spawner: Spawner, clock: FakeClock) -> None:
    keeper.start()
    keeper.tick()
    drain_file(keeper).write_text("by someone\n")
    clock.advance(1)
    keeper.tick()
    assert keeper.child is None

    drain_file(keeper).unlink()
    clock.advance(1)
    keeper.tick()
    assert keeper.child is spawner.last
    assert len(spawner.children) == 2
    assert keeper.last_report is not None
    assert keeper.last_report.draining is False


def test_report_draining_zero_slots(
    keeper: Watchkeeper, clock: FakeClock, checks: Checks, tmp_path: Path
) -> None:
    keeper.start()
    keeper.tick()
    write_meta(tmp_path / "scratch", "job-1")
    drain_file(keeper).write_text("by someone\n")
    clock.advance(1)  # published at once, not at the next check interval
    keeper.tick()
    report = keeper.last_report
    assert report is not None
    assert report.draining is True
    assert report.accepting is False
    assert report.slots.limit - report.slots.used == 0
    assert [job.job_key for job in report.running] == ["torca:a1b2:job-1"]


# ------------------------------------------------------------------------------------ command


@pytest.fixture
def host_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv(paths.STATE_DIR_VAR, str(tmp_path / "state"))
    path = tmp_path / "host.toml"
    path.write_text(
        f'name = "{HOST}"\nscratch = "{tmp_path / "scratch"}"\n'
        '[bridge]\napi_url = "http://127.0.0.1:4999/api"\n'
    )
    return path


def test_command_writes_and_removes_the_file(host_toml: Path, tmp_path: Path) -> None:
    stop_file = tmp_path / "state" / DRAIN_FILE
    view = control.drain(host_config_path=host_toml)
    assert view.draining
    first = stop_file.read_text()
    assert first.startswith("by ")
    assert " at " in first
    control.drain(host_config_path=host_toml)
    assert stop_file.read_text() == first
    assert not control.drain(host_config_path=host_toml, undrain=True).draining
    assert not stop_file.exists()


def test_command_wait_times_out(host_toml: Path, tmp_path: Path) -> None:
    write_meta(tmp_path / "scratch", "job-1")
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    with pytest.raises(PartialSuccess, match="torca:a1b2:job-1"):
        control.drain(
            host_config_path=host_toml, wait=True, timeout_s=10, clock=lambda: now[0], sleep=sleep
        )
    assert (tmp_path / "state" / DRAIN_FILE).exists()


def test_command_wait_ends_if_undrained(host_toml: Path, tmp_path: Path) -> None:
    write_meta(tmp_path / "scratch", "job-1")

    def undrain(seconds: float) -> None:
        (tmp_path / "state" / DRAIN_FILE).unlink()
        finished = tmp_path / "scratch" / "jobs" / "job-2"
        finished.mkdir()

    with pytest.raises(PolicyRefused):
        control.drain(host_config_path=host_toml, wait=True, sleep=undrain)
