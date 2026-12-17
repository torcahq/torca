import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca.config.schema import HostConfig
from torca.contracts.jobresult import DECLINE_PAUSED
from torca.contracts.jobspec import JobSpec
from torca.host.guards import (
    DiskFreeGuard,
    GuardContext,
    GuardResult,
    MemoryFreeGuard,
    PauseGuard,
    RunnerAuthGuard,
    SchemaGuard,
    clear_auth_failed,
    mark_auth_failed,
    run_guards,
)
from torca.model import Pause, PauseReason
from torca.plugins import RunnerProbe

GB = 1024**3
NOW = datetime(2026, 1, 1, tzinfo=UTC)


def host(**guards: object) -> HostConfig:
    return HostConfig.model_validate({"name": "h1", "guards": guards})


def job(project: str = "web", runner: str = "claude", schema: str = "torca.jobspec/1") -> JobSpec:
    return JobSpec.model_validate(
        {
            "schema": schema,
            "installation": "inst",
            "job_key": "torca:inst:tickets:1:r1",
            "item": {"tracker": "tickets", "id": "1", "title": "t"},
            "run": 1,
            "project": project,
            "route": "default",
            "repo": {"url": "https://example.invalid/r.git", "base_branch": "main"},
            "branch": "torca/1",
            "prompt": "p",
            "runner": {"name": runner, "type": "fake", "limits": {"timeout_s": 60}},
            "publish": {"publisher": "github"},
        }
    )


def ctx(cfg: HostConfig, scratch: Path, **kw: Any) -> GuardContext:
    return GuardContext(host=cfg, scratch_path=scratch, running_jobs=0, **kw)


def meminfo(avail_gb: float) -> str:
    return f"MemTotal: 33554432 kB\nMemAvailable: {int(avail_gb * 1024 * 1024)} kB\n"


def pause(scope: str, until: datetime | None = None) -> Pause:
    return Pause(
        scope=scope,
        reason=PauseReason.MANUAL,
        since=NOW - timedelta(hours=1),
        until=until,
        set_by="test",
    )


def test_guards_table(tmp_path: Path) -> None:
    scratch, win = tmp_path / "scratch", tmp_path / "win"
    scratch.mkdir()
    win.mkdir()
    free = {scratch: 50 * GB, win: 50 * GB}

    def free_bytes(p: Path) -> int:
        return free[p]

    cfg = host(min_free_disk_gb=20, min_free_ram_gb=4, extra_disk_paths=[str(win)])
    disk = DiskFreeGuard(free_bytes)
    assert disk.check(ctx(cfg, scratch)).ok
    free[scratch] = 5 * GB
    low = disk.check(ctx(cfg, scratch))
    assert not low.ok
    assert str(scratch) in low.detail
    assert str(win) not in low.detail
    # An extra path is full while scratch is not.
    free[scratch], free[win] = 50 * GB, 1 * GB
    extra = disk.check(ctx(cfg, scratch))
    assert not extra.ok
    assert str(win) in extra.detail
    assert str(scratch) not in extra.detail

    assert MemoryFreeGuard(lambda: meminfo(8)).check(ctx(cfg, scratch)).ok
    mem = MemoryFreeGuard(lambda: meminfo(1)).check(ctx(cfg, scratch))
    assert not mem.ok
    assert mem.hard
    assert not MemoryFreeGuard(lambda: "MemTotal: 1 kB\n").check(ctx(cfg, scratch)).ok

    assert PauseGuard().check(ctx(cfg, scratch)).ok
    assert not PauseGuard().check(ctx(cfg, scratch, pauses=[pause("all")])).ok

    assert SchemaGuard().check(ctx(cfg, scratch, job=job())).ok
    bad = job().model_copy(update={"schema_": "torca.jobspec/2"})
    assert not SchemaGuard().check(ctx(cfg, scratch, job=bad)).ok

    state = tmp_path / "state"
    good = RunnerAuthGuard(
        state, {"claude": lambda: RunnerProbe(available=True, authenticated=True)}
    )
    assert good.check(ctx(cfg, scratch)).ok
    out = RunnerAuthGuard(
        state / "x", {"claude": lambda: RunnerProbe(available=True, authenticated=False)}
    )
    assert not out.check(ctx(cfg, scratch)).ok


@pytest.mark.parametrize(
    ("scope", "j", "hit"),
    [
        ("all", None, True),
        ("host:h1", None, True),
        ("host:other", None, False),
        ("project:web", job(project="web"), True),
        ("project:web", job(project="api"), False),
        ("project:web", None, False),
        ("runner:claude", job(runner="claude"), True),
        ("runner:claude", job(runner="other"), False),
        ("runner:claude", None, True),
    ],
)
def test_pause_guard_scopes(tmp_path: Path, scope: str, j: JobSpec | None, hit: bool) -> None:
    guard = PauseGuard(["claude"], now=lambda: NOW)
    result = guard.check(ctx(host(), tmp_path, job=j, pauses=[pause(scope)]))
    assert result.ok is (not hit)


@pytest.mark.parametrize(
    ("scope", "j", "code"),
    [
        ("all", None, DECLINE_PAUSED),
        ("project:web", job(project="web"), DECLINE_PAUSED),
        ("runner:claude", job(runner="claude"), DECLINE_PAUSED),
        # Intake does not skip host pauses: such a decline must count, or the run loops unbounded.
        ("host:h1", None, None),
    ],
)
def test_pause_guard_decline_code_only_for_scopes_intake_honours(
    tmp_path: Path, scope: str, j: JobSpec | None, code: str | None
) -> None:
    result = PauseGuard(["claude"], now=lambda: NOW).check(
        ctx(host(), tmp_path, job=j, pauses=[pause(scope)])
    )
    assert not result.ok
    assert result.code == code


def test_pause_guard_account_scope(tmp_path: Path) -> None:
    guard = PauseGuard(["claude"], now=lambda: NOW)
    data = job(runner="claude-opus").model_dump(by_alias=True)
    data["runner"] |= {"provider": "anthropic", "account": "team"}
    spec = JobSpec.model_validate(data)
    hit = guard.check(ctx(host(), tmp_path, job=spec, pauses=[pause("account:anthropic/team")]))
    assert not hit.ok
    assert hit.code == DECLINE_PAUSED
    for other in ("account:anthropic/main", "account:openai/team"):
        assert guard.check(ctx(host(), tmp_path, job=spec, pauses=[pause(other)])).ok
    # A spec without a provider (written before account keys) is not covered by one.
    plain = ctx(host(), tmp_path, job=job(), pauses=[pause("account:fake/main")])
    assert guard.check(plain).ok


def test_pause_guard_ignores_expired(tmp_path: Path) -> None:
    guard = PauseGuard(now=lambda: NOW)
    expired = pause("all", until=NOW - timedelta(minutes=1))
    assert guard.check(ctx(host(), tmp_path, pauses=[expired])).ok


def test_runner_auth_cache_ttl_and_sticky_flag(tmp_path: Path) -> None:
    calls: list[int] = []
    clock = [1000.0]

    def probe() -> RunnerProbe:
        calls.append(1)
        return RunnerProbe(available=True, authenticated=True)

    guard = RunnerAuthGuard(tmp_path, {"claude": probe}, now=lambda: clock[0])
    c = ctx(host(probe_ttl_s=600), tmp_path)
    assert guard.check(c).ok
    assert guard.check(c).ok
    assert len(calls) == 1  # second answer from the cache file
    clock[0] += 601
    assert guard.check(c).ok
    assert len(calls) == 2

    mark_auth_failed(tmp_path, "claude")
    failed = guard.check(c)
    assert not failed.ok
    assert "log in" in failed.detail
    clear_auth_failed(tmp_path, "claude")
    assert guard.check(c).ok


def test_runner_auth_unavailable_and_unknown(tmp_path: Path) -> None:
    guard = RunnerAuthGuard(
        tmp_path, {"c": lambda: RunnerProbe(available=False, detail="no binary")}
    )
    assert not guard.check(ctx(host(), tmp_path)).ok
    # authenticated=None cannot be told; it is not a failure.
    unknown = RunnerAuthGuard(tmp_path / "u", {"c": lambda: RunnerProbe(available=True)})
    assert unknown.check(ctx(host(), tmp_path)).ok


def test_guard_timeout_is_hard_failure(tmp_path: Path) -> None:
    class Slow:
        name = "slow"

        def check(self, ctx: GuardContext) -> GuardResult:
            time.sleep(5)
            return GuardResult(name="slow", ok=True)

    class Boom:
        name = "boom"

        def check(self, ctx: GuardContext) -> GuardResult:
            raise RuntimeError("nope")

    class Fine:
        name = "fine"

        def check(self, ctx: GuardContext) -> GuardResult:
            return GuardResult(name="fine", ok=True)

    start = time.monotonic()
    results = run_guards(ctx(host(), tmp_path), [Slow(), Boom(), Fine()], timeout_s=0.2)
    assert time.monotonic() - start < 2
    by = {r.name: r for r in results}
    assert not by["slow"].ok
    assert by["slow"].hard
    assert "timed out" in by["slow"].detail
    assert not by["boom"].ok
    assert by["boom"].hard
    assert "RuntimeError" in by["boom"].detail
    assert by["fine"].ok
    assert [r.name for r in results] == ["slow", "boom", "fine"]
