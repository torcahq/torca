"""The ``load`` and ``clock`` guards."""

import threading
from datetime import UTC, datetime
from email.utils import format_datetime
from pathlib import Path

import httpx
import pytest

from torca.config.schema import HostConfig
from torca.host import guards
from torca.host.guards import GuardContext, default_guards, run_guards
from torca.host.guards_extra import CLOCK_CACHE_TTL_S, ClockGuard, LoadGuard
from torca.plugins import RunnerProbe

NOW = datetime(2026, 1, 1, tzinfo=UTC).timestamp()


def ctx(tmp_path: Path, **guards: object) -> GuardContext:
    host = HostConfig.model_validate({"name": "host-a", "guards": guards})
    return GuardContext(host=host, scratch_path=tmp_path, running_jobs=0)


def date(offset_s: float) -> str:
    return format_datetime(datetime.fromtimestamp(NOW + offset_s, tz=UTC), usegmt=True)


def test_load_guard_pass_fail(tmp_path: Path) -> None:
    # Only the 5-minute average counts.
    guard = LoadGuard(loadavg=lambda: (99.0, 8.0, 99.0), cpu_count=lambda: 4)
    assert guard.check(ctx(tmp_path)).ok  # 2.0 per CPU is not above the default
    failed = guard.check(ctx(tmp_path, max_load_per_cpu=1.5))
    assert (failed.ok, failed.hard) == (False, True)
    assert "2.00" in failed.detail
    assert guard.check(ctx(tmp_path, max_load_per_cpu="off")).ok


@pytest.mark.parametrize(
    ("server_offset", "ok"), [(0, True), (100, True), (-100, True), (300, False), (-300, False)]
)
def test_clock_guard_skew(tmp_path: Path, server_offset: int, ok: bool) -> None:
    guard = ClockGuard(tmp_path, lambda url: date(server_offset), now=lambda: NOW)
    assert guard.check(ctx(tmp_path)).ok is ok


def test_clock_guard_caches_for_ten_minutes(tmp_path: Path) -> None:
    asked: list[str] = []
    clock = [NOW]

    def head(url: str) -> str:
        asked.append(url)
        return date(clock[0] - NOW)

    for offset in (0.0, CLOCK_CACHE_TTL_S - 1, CLOCK_CACHE_TTL_S):
        clock[0] = NOW + offset
        # A new guard each time, as each job process builds its own.
        assert ClockGuard(tmp_path, head, now=lambda: clock[0]).check(ctx(tmp_path)).ok
    assert asked == ["http://127.0.0.1:4210/api"] * 2


def test_clock_guard_unreachable_passes(tmp_path: Path) -> None:
    def down(url: str) -> str:
        raise httpx.ConnectError("refused")

    for head in (down, lambda url: None, lambda url: "not a date"):
        result = ClockGuard(tmp_path, head).check(ctx(tmp_path))
        assert result.ok
        assert "not checked" in result.detail


def test_clock_guard_slow_server_passes_inside_the_guard_limit(tmp_path: Path) -> None:
    release = threading.Event()

    def slow(url: str) -> str:
        release.wait(10)
        return date(0)

    try:
        # The default limit of run_guards, which would turn a late guard into a hard failure.
        [result] = run_guards(ctx(tmp_path), [ClockGuard(tmp_path, slow)])
    finally:
        release.set()
    assert result.ok, result.detail
    assert "not checked" in result.detail


def test_default_guards_include_load_and_clock(tmp_path: Path) -> None:
    assert {"load", "clock"} <= {g.name for g in default_guards(tmp_path)}


def test_a_bad_probe_is_looked_at_again_soon(tmp_path: Path) -> None:
    """A login made after a failed look must not wait for the whole ``probe_ttl_s``."""
    clock = [1000.0]
    seen: list[RunnerProbe] = []

    def look(probe: RunnerProbe) -> RunnerProbe:
        def fresh() -> RunnerProbe:
            seen.append(probe)
            return probe

        return guards.cached_probe(tmp_path, "r", fresh, ttl_s=600, now=lambda: clock[0])

    out = RunnerProbe(available=True, authenticated=False)
    ok = RunnerProbe(available=True, authenticated=True)
    assert look(out) == out
    clock[0] += 10
    assert look(ok) == out
    clock[0] += 30
    assert look(ok) == ok
    clock[0] += 500
    assert look(out) == ok
    assert seen == [out, ok]
