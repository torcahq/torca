"""The Watchkeeper with fakes: Prefect (``FakePrefectIO``), child, clock and checks."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from torca import prefect_io
from torca.config.schema import HostConfig, RunnerConfig
from torca.contracts.hostreport import HostReport
from torca.host import watchkeeper as wk_mod
from torca.host.checks import HostCheck
from torca.host.load import LoadReading
from torca.host.watchkeeper import (
    BACKOFF_MAX_S,
    BACKOFF_START_S,
    CHECK_INTERVAL_S,
    DRAIN_FILE,
    STABLE_AFTER_S,
    AlreadyRunning,
    Watchkeeper,
    auth_flag_at,
    clear_auth_flag,
    set_auth_flag,
)
from torca.plugins import CheckResult, RunnerProbe
from torca.prefect_io import RouteInfo, StateType

HOST = "host-a"
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC).timestamp()


class FakeClock:
    def __init__(self) -> None:
        self.wall = T0
        self.mono = 1000.0

    def time(self) -> float:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def advance(self, seconds: float) -> None:
        self.wall += seconds
        self.mono += seconds


class FakeChild:
    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.code: int | None = None
        self.stopped = False

    def poll(self) -> int | None:
        return self.code

    def stop(self, grace_s: float) -> None:
        self.stopped = True
        self.code = -15


class Spawner:
    def __init__(self) -> None:
        self.calls: list[tuple[list[str], dict[str, str]]] = []
        self.children: list[FakeChild] = []

    def __call__(self, argv: Sequence[str], env: Mapping[str, str]) -> FakeChild:
        self.calls.append((list(argv), dict(env)))
        child = FakeChild(40000 + len(self.children))
        self.children.append(child)
        return child

    @property
    def last(self) -> FakeChild:
        return self.children[-1]


class Checks:
    """Injected host checks; ``hard_fail`` makes one host-wide hard check fail."""

    def __init__(self) -> None:
        self.hard_fail = False
        self.calls: list[int] = []

    def __call__(self, running: int) -> list[CheckResult]:
        self.calls.append(running)
        return [
            HostCheck(name="prefect", ok=True, detail="reachable"),
            HostCheck(
                name="disk_free",
                ok=not self.hard_fail,
                detail="1.0 GB free, need 20" if self.hard_fail else "ok",
            ),
        ]


ROUTES = {
    "default": RouteInfo(name="default", requires=()),
    "special": RouteInfo(name="special", requires=("special",)),
}


@pytest.fixture
def fake() -> FakePrefectIO:
    return FakePrefectIO(installation="a1b2")


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def spawner() -> Spawner:
    return Spawner()


@pytest.fixture
def checks() -> Checks:
    return Checks()


@pytest.fixture
def killed() -> list[int]:
    return []


def make(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
    *,
    capabilities: Sequence[str] = ("os:linux",),
    routes: str | list[str] = "auto",
    runners: Mapping[str, RunnerConfig] | None = None,
    environ: Mapping[str, str] | None = None,
    boot_time: float | None = None,
    slots: str = "fixed",
    load: Any = None,
) -> Watchkeeper:
    host = HostConfig.model_validate(
        {
            "name": HOST,
            "limit": 2,
            "slots": slots,
            "scratch": str(tmp_path / "scratch"),
            "capabilities": list(capabilities),
            "routes": routes,
        }
    )

    def kill(pgid: int) -> bool:
        killed.append(pgid)
        return True

    runner_cfgs = (
        runners if runners is not None else {"fake": RunnerConfig.model_validate({"type": "fake"})}
    )
    return Watchkeeper(
        host,
        io=fake,
        read_routes=lambda: ROUTES,
        api_url="http://127.0.0.1:4999/api",
        prefect_home=tmp_path / "prefect-home",
        state_dir=tmp_path / "state",
        runners=runner_cfgs,
        capabilities=capabilities,
        probes={n: (lambda: RunnerProbe(available=True, authenticated=True)) for n in runner_cfgs},
        spawn=spawner,
        kill_group=kill,
        checks=checks,
        clock=clock,
        environ=environ if environ is not None else {"PATH": "/usr/bin", "HOME": str(tmp_path)},
        prefect=["prefect"],
        boot_time=lambda: boot_time,
        load=load,
    )


@pytest.fixture
def keeper(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> Watchkeeper:
    return make(tmp_path, fake, clock, spawner, checks, killed)


def write_meta(
    scratch: Path,
    name: str,
    *,
    phase: str = "agent_running",
    pgid: int | None = None,
    outcome: str | None = None,
    updated: float = T0,
    keep_failed_h: int = 48,
    repo: bool = True,
) -> Path:
    root = scratch / "jobs" / name
    root.mkdir(parents=True)
    if repo:
        (root / "repo" / ".git").mkdir(parents=True)
        (root / "repo" / "file.txt").write_text("x")
    stamp = datetime.fromtimestamp(updated, tz=UTC).isoformat()
    (root / "meta.json").write_text(
        json.dumps(
            {
                "job_key": f"torca:a1b2:{name}",
                "phase": phase,
                "pgid": pgid,
                "outcome": outcome,
                "created_at": stamp,
                "updated_at": stamp,
                "spec": {"cleanup": {"keep_failed_h": keep_failed_h}},
            }
        )
    )
    return root


def read_meta(root: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((root / "meta.json").read_text())
    return data


def queues_of(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, a in enumerate(argv) if a == "--work-queue"]


# ------------------------------------------------------------------------------------- routes


def test_routes_auto(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, capabilities=["os:linux"])
    keeper.start()
    assert keeper.routes == ["default"]
    keeper.tick()
    argv = spawner.calls[0][0]
    assert queues_of(argv) == ["default@fake"]
    assert argv[:12] == [
        "prefect",
        "worker",
        "start",
        "--pool",
        "torca",
        "--type",
        "process",
        "--name",
        HOST,
        "--limit",
        "2",
        "--work-queue",
    ]

    special = make(tmp_path / "b", fake, clock, Spawner(), checks, killed, capabilities=["special"])
    special.start()
    assert special.routes == ["default", "special"]


def test_routes_explicit_list(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, routes=["special"])
    keeper.start()
    assert keeper.queues == ["special@fake"]


def test_no_matching_route_starts_no_child(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, routes=[])
    keeper.start()
    keeper.tick()
    assert spawner.calls == []
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is False


# -------------------------------------------------------------------------------------- child


def test_hard_check_stops_child_when_idle_and_restarts(
    keeper: Watchkeeper, spawner: Spawner, checks: Checks, clock: FakeClock, tmp_path: Path
) -> None:
    keeper.start()
    keeper.tick()
    first = spawner.last
    assert keeper.child is first

    # A hard failure while a job is running: the child stays.
    job = write_meta(tmp_path / "scratch", "job-1", phase="agent_running")
    checks.hard_fail = True
    clock.advance(30)
    keeper.tick()
    assert not first.stopped
    assert checks.calls[-1] == 1

    # The job finished: the next check stops the idle child.
    (job / "meta.json").write_text(json.dumps({**read_meta(job), "phase": "reported"}))
    clock.advance(30)
    keeper.tick()
    assert first.stopped
    assert keeper.child is None
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is False

    # Still failing: no new child.
    clock.advance(30)
    keeper.tick()
    assert len(spawner.children) == 1

    # Checks pass again: started at once.
    checks.hard_fail = False
    clock.advance(30)
    keeper.tick()
    assert len(spawner.children) == 2
    assert keeper.child is spawner.last
    assert keeper.last_report is not None
    assert keeper.last_report.accepting is True


def test_child_crash_restarted_with_backoff(
    keeper: Watchkeeper, spawner: Spawner, clock: FakeClock
) -> None:
    keeper.start()
    keeper.tick()
    assert len(spawner.children) == 1

    expected = BACKOFF_START_S
    for n in range(2, 8):
        spawner.last.code = 1  # exits at once
        keeper.tick()
        assert len(spawner.children) == n - 1, "restarted without waiting"
        clock.advance(expected - 0.5)
        keeper.tick()
        assert len(spawner.children) == n - 1, f"restarted before {expected} s"
        clock.advance(0.5)
        keeper.tick()
        assert len(spawner.children) == n, f"not restarted after {expected} s"
        expected = min(expected * 2, BACKOFF_MAX_S)
    assert expected == BACKOFF_MAX_S

    # A child that ran long enough resets the backoff.
    clock.advance(STABLE_AFTER_S)
    keeper.tick()
    spawner.last.code = 1
    keeper.tick()
    clock.advance(BACKOFF_START_S)
    keeper.tick()
    assert len(spawner.children) == 8


def test_child_gets_clean_prefect_env(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    planted = {
        "PATH": "/usr/bin",
        "HOME": str(tmp_path),
        "PREFECT_API_URL": "http://127.0.0.1:9/api",
        "PREFECT_PROFILE": "planted",
        "PREFECT_API_KEY": "pnu_FAKE0000000000000000000000000000000",
        "PREFECT_HOME": "/nowhere",
    }
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, environ=planted)
    keeper.start()
    keeper.tick()
    env = spawner.calls[0][1]
    prefect_vars = {k: v for k, v in env.items() if k.startswith("PREFECT_")}
    home = tmp_path / "prefect-home"
    assert prefect_vars == {
        "PREFECT_API_URL": "http://127.0.0.1:4999/api",
        "PREFECT_HOME": str(home),
        "PREFECT_PROFILES_PATH": str(home / "profiles.toml"),
    }
    assert env[prefect_io.API_URL_VAR] == "http://127.0.0.1:4999/api"
    assert env["PATH"] == "/usr/bin"


def test_shutdown_stops_child_and_reports_not_accepting(
    keeper: Watchkeeper, spawner: Spawner, fake: FakePrefectIO, tmp_path: Path
) -> None:
    keeper.start()
    keeper.tick()
    assert (tmp_path / "state" / "worker-child.json").exists()
    keeper.shutdown()
    assert spawner.last.stopped
    assert not (tmp_path / "state" / "worker-child.json").exists()
    report = HostReport.model_validate(fake.variables["torca_host_host-a"])
    assert report.accepting is False


def test_run_stops_on_event(keeper: Watchkeeper, spawner: Spawner) -> None:
    import threading

    stop = threading.Event()
    stop.set()
    keeper.run(stop, tick_s=0)
    assert spawner.children == [] or spawner.last.stopped


# ----------------------------------------------------------------------------- start clean-up


def test_start_kills_recorded_pgids_and_marks_jobs_lost(
    keeper: Watchkeeper, killed: list[int], tmp_path: Path
) -> None:
    scratch = tmp_path / "scratch"
    live = write_meta(scratch, "live", phase="agent_running", pgid=5555)
    done = write_meta(scratch, "done", phase="reported", pgid=6666, outcome="success")
    no_pgid = write_meta(scratch, "prep", phase="preparing")
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "worker-child.json").write_text(json.dumps({"pgid": 7777}))

    keeper.start()
    assert killed == [7777, 5555]
    assert read_meta(live)["phase"] == "lost"
    assert read_meta(no_pgid)["phase"] == "lost"
    assert read_meta(done)["phase"] == "reported"


def test_second_watchkeeper_refuses_and_kills_nothing(
    keeper: Watchkeeper,
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
) -> None:
    """Start-up kills unfinished jobs' groups and sweeps runs: a second instance must not."""
    keeper.start()
    scratch = tmp_path / "scratch"
    live = write_meta(scratch, "live", phase="agent_running", pgid=5555)
    second_killed: list[int] = []
    second = make(tmp_path, fake, clock, spawner, checks, second_killed)
    with pytest.raises(AlreadyRunning, match="another Watchkeeper"):
        second.start()
    assert second_killed == []
    assert read_meta(live)["phase"] == "agent_running"

    keeper.release_instance_lock()
    second.start()  # free again once the first one is gone
    assert second_killed == [5555]


def test_start_skips_pgid_from_before_boot(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, boot_time=T0 + 10)
    job = write_meta(tmp_path / "scratch", "old", phase="agent_running", pgid=5555, updated=T0)
    keeper.start()
    assert killed == []
    assert read_meta(job)["phase"] == "lost"


def _run(fake: FakePrefectIO, tags: list[str], state: StateType) -> str:
    run = fake.trigger(prefect_io.JOB_DEPLOYMENT)
    fake.runs[run.id].tags.extend(tags)
    if state is not StateType.SCHEDULED:
        fake.set_run_state(run.id, state, force=True)
    return run.id


def test_orphan_sweep(keeper: Watchkeeper, fake: FakePrefectIO) -> None:
    mine = f"torca-host:{HOST}"
    running = _run(fake, [mine], StateType.RUNNING)
    pending = _run(fake, [mine], StateType.PENDING)
    finished = _run(fake, [mine], StateType.COMPLETED)
    scheduled = _run(fake, [mine], StateType.SCHEDULED)
    other = _run(fake, ["torca-host:host-b"], StateType.RUNNING)

    keeper.start()
    assert keeper.swept
    states = {rid: fake.runs[rid].state.type for rid in fake.runs}
    assert states[running] is StateType.CRASHED
    assert states[pending] is StateType.CRASHED
    assert states[finished] is StateType.COMPLETED
    assert states[scheduled] is StateType.SCHEDULED
    assert states[other] is StateType.RUNNING


def test_child_waits_for_a_successful_sweep(
    keeper: Watchkeeper, fake: FakePrefectIO, spawner: Spawner, clock: FakeClock
) -> None:
    fake.unavailable = True
    keeper.start()
    assert not keeper.swept
    keeper.tick()
    assert spawner.children == []
    fake.unavailable = False
    clock.advance(30)
    keeper.tick()
    assert keeper.swept
    assert keeper.routes == ["default"]
    assert len(spawner.children) == 1


# --------------------------------------------------------------------------------- stage 2


def test_stage2_cleanup_skips_active(keeper: Watchkeeper, clock: FakeClock, tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    hour = 3600.0
    old_failed = write_meta(scratch, "old-failed", phase="reported", outcome="task_failed")
    young_failed = write_meta(
        scratch, "young", phase="reported", outcome="task_failed", updated=T0 + 47 * hour
    )
    old_active = write_meta(scratch, "active", phase="agent_running")
    short_keep = write_meta(scratch, "short", phase="lost", keep_failed_h=1, updated=T0 + 46 * hour)
    no_meta = scratch / "jobs" / "no-meta" / "repo"
    no_meta.mkdir(parents=True)

    clock.advance(48 * hour + 1)
    deleted = keeper.cleanup_stage2()
    assert sorted(deleted) == sorted([old_failed / "repo", short_keep / "repo"])
    assert not (old_failed / "repo").exists()
    assert (old_failed / "meta.json").exists()
    assert "cleaned_stage2_at" in read_meta(old_failed)
    assert (young_failed / "repo").exists()
    assert (old_active / "repo").exists()
    assert no_meta.exists()

    # Hourly from the loop: the young one goes once it is old enough.
    keeper._next_cleanup = clock.monotonic()
    clock.advance(47 * hour)
    keeper.tick()
    assert not (young_failed / "repo").exists()
    assert (old_active / "repo").exists()


def test_stage2_handles_read_only_files(
    keeper: Watchkeeper, clock: FakeClock, tmp_path: Path
) -> None:
    job = write_meta(tmp_path / "scratch", "ro", phase="reported", outcome="task_failed")
    pack = job / "repo" / ".git" / "pack"
    pack.mkdir()
    (pack / "p.pack").write_text("x")
    os.chmod(pack / "p.pack", 0o400)
    os.chmod(pack, 0o500)
    clock.advance(49 * 3600)
    assert keeper.cleanup_stage2() == [job / "repo"]
    assert not (job / "repo").exists()


# ---------------------------------------------------------------------------- sticky auth flag


def _credentials(home: Path, token: str, expires_ms: int) -> Path:
    path = home / ".claude" / ".credentials.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"claudeAiOauth": {"accessToken": token, "expiresAt": expires_ms}}))
    return path


FUTURE_MS = int((T0 + 8 * 3600) * 1000)


@pytest.mark.parametrize(
    ("path", "credentials", "cleared"),
    [
        ("probe", "host_login", True),
        ("credential_change", "host_login", True),
        ("credential_change_blank_token", "host_login", False),
        ("credential_change_expired", "host_login", False),
        ("credential_unchanged", "host_login", False),
        ("credential_change_api_key_runner", "env:ANTHROPIC_API_KEY", False),
    ],
)
def test_auth_flag_stops_child_until_cleared(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
    path: str,
    credentials: str,
    cleared: bool,
) -> None:
    home = tmp_path / "home"
    cred = _credentials(home, "tok-FAKE-1", FUTURE_MS)
    runners = {
        "claude": RunnerConfig.model_validate({"type": "claude_agent", "credentials": credentials})
    }
    keeper = make(
        tmp_path,
        fake,
        clock,
        spawner,
        checks,
        killed,
        runners=runners,
        environ={"PATH": "/usr/bin", "HOME": str(home)},
    )
    state = tmp_path / "state"
    ref = None if credentials == "host_login" else credentials  # the flag of that key
    keeper.start()
    keeper.tick()
    child = spawner.last

    set_auth_flag(state, "claude", ref)
    clock.advance(30)
    keeper.tick()
    clock.advance(30)
    keeper.tick()
    assert child.stopped, "the flag must stop the idle child"
    report = keeper.last_report
    assert report is not None
    assert report.runners["claude"].auth_failed_at is not None
    assert report.runners["claude"].authenticated is False
    assert any(g.name == "runner_auth:claude" and not g.ok for g in report.guards)

    if path == "probe":
        assert clear_auth_flag(state, "claude", ref)
    elif path == "credential_change" or path == "credential_change_api_key_runner":
        _credentials(home, "tok-FAKE-2", FUTURE_MS)
    elif path == "credential_change_blank_token":
        _credentials(home, "", 0)
    elif path == "credential_change_expired":
        _credentials(home, "tok-FAKE-2", int(T0 * 1000) - 1)
    else:
        assert cred.exists()

    for _ in range(2):
        clock.advance(30)
        keeper.tick()
    assert (auth_flag_at(state, "claude", ref) is None) is cleared
    assert (len(spawner.children) == 2) is cleared
    report = keeper.last_report
    assert report is not None
    assert (report.runners["claude"].auth_failed_at is None) is cleared


def test_auth_flag_of_one_runner_keeps_child_for_the_other(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    runners = {
        "claude": RunnerConfig.model_validate({"type": "claude_agent"}),
        "fake": RunnerConfig.model_validate({"type": "fake"}),
    }
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, runners=runners)
    keeper.start()
    keeper.tick()
    set_auth_flag(tmp_path / "state", "claude")
    clock.advance(30)
    keeper.tick()
    assert not spawner.last.stopped


def test_auth_flag_also_reads_the_guard_store(tmp_path: Path) -> None:
    from torca.host.guards import mark_auth_failed

    mark_auth_failed(tmp_path, "claude", now=datetime(2026, 12, 1, tzinfo=UTC))
    assert auth_flag_at(tmp_path, "claude") == datetime(2026, 12, 1, tzinfo=UTC)
    assert clear_auth_flag(tmp_path, "claude")
    assert auth_flag_at(tmp_path, "claude") is None
    assert not clear_auth_flag(tmp_path, "claude")


# ------------------------------------------------------------------------------------- report


def test_report_lists_running_jobs_and_fits(
    keeper: Watchkeeper, fake: FakePrefectIO, tmp_path: Path
) -> None:
    keeper.start()
    keeper.tick()
    root = write_meta(tmp_path / "scratch", "run-1", phase="verifying")
    (root / "meta.json").write_text(json.dumps({**read_meta(root), "slot": 1}))
    report = keeper.publish()
    assert report is not None
    assert [(j.phase.value, j.slot) for j in report.running] == [("verifying", 1)]
    assert report.slots.used == 1
    assert report.slots.limit == 2
    assert report.routes == ["default"]
    assert report.compact_size() <= 5000
    assert fake.read_variable("torca_host_host-a") == json.loads(report.compact_json())


def test_report_carries_load_and_memory(keeper: Watchkeeper) -> None:
    from torca.host.load import LoadReading

    class Fixed:
        def sample(self) -> LoadReading:
            return LoadReading(cpu_pct=72.0, mem_pct=40.0, mem_free_gb=6.0, mem_total_gb=10.0)

    keeper._load = Fixed()  # type: ignore[assignment]
    keeper.check()
    report = keeper.build_report()
    assert (report.cpu_pct, report.mem_pct) == (72.0, 40.0)
    assert report.memory is not None
    assert report.memory.free_gb == 6.0
    assert report.busy is True
    assert report.busy_reason == "CPU 72 %"


def test_report_without_a_reading_has_unknowns(keeper: Watchkeeper) -> None:

    class Broken:
        def sample(self) -> LoadReading:
            raise OSError("no /proc")

    keeper._load = Broken()  # type: ignore[assignment]
    keeper.check()
    report = keeper.build_report()
    assert report.memory is None
    assert report.cpu_pct is None
    assert report.busy is False
    assert report.busy_reason is None


def test_check_that_raises_is_a_hard_failure(keeper: Watchkeeper) -> None:
    def broken(running: int) -> list[CheckResult]:
        raise RuntimeError("boom")

    keeper._checks = broken
    assert keeper.check() is False


def test_clock_jump_warns(
    keeper: Watchkeeper, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    keeper.start()
    keeper.tick()
    caplog.set_level(logging.WARNING, logger=wk_mod.__name__)
    clock.wall += 600  # the wall clock jumps, the monotonic one does not
    keeper.tick()
    assert sum("clock jumped" in r.message for r in caplog.records) == 1
    keeper.tick()
    assert sum("clock jumped" in r.message for r in caplog.records) == 1
    clock.wall -= 5
    keeper.tick()
    assert sum("clock jumped" in r.message for r in caplog.records) == 2


def test_default_host_checks_use_the_flag_and_prefect(
    tmp_path: Path, fake: FakePrefectIO, clock: FakeClock, spawner: Spawner, killed: list[int]
) -> None:
    """Without injected checks the Watchkeeper calls ``host_checks`` (Prefect ping via ``io``)."""
    host = HostConfig.model_validate(
        {
            "name": HOST,
            "scratch": str(tmp_path / "scratch"),
            "guards": {"min_free_disk_gb": 0, "min_free_ram_gb": 0},
        }
    )
    keeper = Watchkeeper(
        host,
        io=fake,
        read_routes=lambda: ROUTES,
        api_url="http://127.0.0.1:4999/api",
        prefect_home=tmp_path / "ph",
        state_dir=tmp_path / "state",
        runners={"fake": RunnerConfig.model_validate({"type": "fake"})},
        spawn=spawner,
        kill_group=lambda pgid: False,
        clock=clock,
    )
    assert keeper.check() is True
    fake.unavailable = True
    assert keeper.check() is False
    fake.unavailable = False
    report = keeper.build_report()
    assert report.runners["fake"].available is True


# ------------------------------------------------------------------------- slots (SLOTS-AUTO)


class _Memory:
    def __init__(self, free_gb: float | None, total_gb: float | None) -> None:
        self.reading = LoadReading(
            cpu_pct=5.0, mem_pct=5.0, mem_free_gb=free_gb, mem_total_gb=total_gb
        )

    def sample(self) -> LoadReading:
        return self.reading


def test_report_shows_the_effective_slots_and_the_limit(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    # min_free_ram_gb 4: (8.6 - 4) / (4 GB default + torca process) = 1 new job.
    memory = _Memory(8.6, 16.0)
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, slots="auto", load=memory)
    keeper.start()
    keeper.tick()
    report = keeper.publish()
    assert report is not None
    assert (report.slots.limit, report.slots.max, report.slots.used) == (1, 2, 0)
    assert "TORCA_SLOTS" in spawner.calls[-1][1]
    # Unreadable memory: the limit.
    memory.reading = LoadReading()
    clock.advance(CHECK_INTERVAL_S)
    keeper.tick()
    report = keeper.publish()
    assert report is not None
    assert report.slots.limit == 2
    # Draining: every slot counts as used.
    memory.reading = _Memory(8.6, 16.0).reading
    clock.advance(CHECK_INTERVAL_S)
    keeper.tick()
    (keeper.state_dir / DRAIN_FILE).write_text("x")
    report = keeper.publish()
    assert report is not None
    assert report.slots.limit == 1
    assert report.slots.used == 1


def test_fixed_slots_report_the_limit(
    tmp_path: Path,
    fake: FakePrefectIO,
    clock: FakeClock,
    spawner: Spawner,
    checks: Checks,
    killed: list[int],
) -> None:
    # A stray TORCA_SLOTS in the Watchkeeper's own environment must not reach the child.
    stray = {"PATH": os.environ.get("PATH", ""), "TORCA_SLOTS": '{"limit": 9}'}
    keeper = make(tmp_path, fake, clock, spawner, checks, killed, environ=stray)
    keeper.start()
    keeper.tick()
    report = keeper.publish()
    assert report is not None
    assert (report.slots.limit, report.slots.max) == (2, 2)
    assert all("TORCA_SLOTS" not in env for _, env in spawner.calls)


def _with_host(keeper: Watchkeeper, tmp_path: Path, **values: Any) -> Watchkeeper:
    keeper.host = HostConfig.model_validate(
        {"name": HOST, "scratch": str(tmp_path / "scratch"), **values}
    )
    return keeper


def test_report_carries_effective_settings(keeper: Watchkeeper, tmp_path: Path) -> None:
    # WORKER-CONFIG-SHOW: values, and exactly which ones host.toml sets.
    _with_host(
        keeper,
        tmp_path,
        limit=6,
        capabilities=["gpu"],
        guards={"busy_above_pct": 80, "start_step": 3},
    )
    keeper.check()
    s = keeper.build_report().settings
    assert s is not None
    assert (s.limit, s.busy_above_pct, s.start_step) == (6, 80, 3)
    assert s.from_file == ["limit", "capabilities", "busy_above_pct", "start_step"]


def test_default_settings_come_from_no_file(keeper: Watchkeeper, tmp_path: Path) -> None:
    _with_host(keeper, tmp_path)
    keeper.check()
    s = keeper.build_report().settings
    assert s is not None
    assert s.from_file == []


def test_settings_capabilities_are_only_the_declared_ones(keeper: Watchkeeper) -> None:
    # The detected and sandbox capabilities stay in the report's own capabilities.
    keeper.capabilities = ["os:linux", "tool:git"]
    report = keeper.build_report()
    assert report.settings is not None
    assert report.settings.capabilities == ["os:linux"]
    assert "tool:git" in report.capabilities


def test_settings_never_carry_repo_credentials_or_local_paths(
    keeper: Watchkeeper, fake: FakePrefectIO, tmp_path: Path
) -> None:
    from torca.cloud.collect.host import _data
    from torca.control.status import _host_view

    token = "ghp_" + "SeCrEt0123456789abcdefABCDEF0123456789"
    local = str(tmp_path / "private" / "repo")
    _with_host(
        keeper,
        tmp_path,
        allowed_repos=[
            f"https://bob:{token}@github.com/o/r.git?t={token}#{token}",
            local,
            "acme/api",
            "not a repo",
        ],
    )
    keeper.check()
    report = keeper.publish()
    assert report is not None
    assert report.settings is not None
    assert report.settings.allowed_repos == ["https:github.com/o/r", "file:", "acme/api"]
    published = fake.read_host_reports()[HOST]
    shown = [
        published.compact_json(),
        _host_view(published, [], published.ts).model_dump_json(),  # status --json
        _data(published).model_dump_json(),  # the cloud host record
    ]
    for text in shown:
        assert token not in text
        assert "bob" not in text
        assert local not in text  # not "private": macOS temp paths start with /private


def test_public_entries_drop_a_query_or_fragment_of_a_shorthand_entry() -> None:
    from torca.core.repo_allow import public_entries

    assert public_entries(["github.com/acme/api?token=ghp_x", "acme/web#ghp_x"]) == [
        "github.com/acme/api",
        "acme/web",
    ]


@pytest.mark.parametrize(
    ("available", "told", "expected"),
    [(True, None, True), (True, False, False), (False, None, False)],
)
def test_a_runner_that_cannot_tell_its_login_is_not_logged_out(
    keeper: Watchkeeper, available: bool, told: bool | None, expected: bool
) -> None:
    """A shell command cannot say whether it is logged in; its tickets must not wait for a login."""
    keeper.probes = {"fake": lambda: RunnerProbe(available=available, authenticated=told)}
    keeper.start()
    keeper.tick()
    report = keeper.last_report
    assert report is not None
    assert report.runners["fake"].authenticated is expected
