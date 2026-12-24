"""PERF-PASS-TIME: a slow pass of ``torca cloud run`` or of reconcile logs one throttled warning
with its slowest parts; every pass's time is logged at DEBUG. All with a fake monotonic clock."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Iterable
from pathlib import Path
from typing import ClassVar

import pytest

from tests.unit.cloud.test_cloud_run import Waits, connector, fake, store, token
from tests.unit.core.test_reconcile import Env, env
from tests.unit.core.test_reconcile_steps import steps
from torca import pass_time
from torca.cloud import loop, registry
from torca.contracts.cloud.base import KindData
from torca.core import reconcile
from torca.store import Store
from torca.testing.fake_cloud import FakeCloud, FakeToken

__all__ = [
    "env",
    "fake",
    "steps",
    "store",
    "token",
]  # keeps the imported fixtures from looking unused


class FakeClock:
    """A monotonic clock that moves only when told."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


CLOCK = FakeClock()
"""The clock of the reconcile tests; the step modules import it to advance it ..."""

SECONDS: dict[str, float] = {}
"""... by the seconds of their name here."""


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and "slow" in r.getMessage()
    ]


# The throttle ---------------------------------------------------------------------------------


def test_throttle_hour_and_doubling() -> None:
    warn = pass_time.SlowPassWarning()
    assert warn.due(20.0, now=0.0)
    assert not warn.due(25.0, now=100.0)  # within the hour, not doubled
    assert warn.due(40.0, now=200.0)  # doubled
    assert not warn.due(50.0, now=300.0)  # 50 < 2 * 40
    assert warn.due(21.0, now=200.0 + pass_time.WARN_AGAIN_AFTER_S)  # an hour later


def test_timer_times_a_part_that_raises() -> None:
    clock = FakeClock()
    timer = pass_time.PassTimer(clock)

    def bad() -> None:
        with timer.part("bad"):
            clock.now += 2.5
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        bad()
    assert timer.parts == {"bad": 2.5}
    assert timer.elapsed() == 2.5


# torca cloud run ------------------------------------------------------------------------------


class Slow(registry.Collector):
    """A collector that takes :attr:`seconds` on the fake clock and yields nothing (or raises)."""

    KIND: ClassVar[str] = "plan"

    def __init__(self, clock: FakeClock, seconds: float, *, fail: bool = False) -> None:
        self.clock = clock
        self.seconds = seconds
        self.fail = fail

    def collect(self, ctx: registry.Context) -> Iterable[KindData]:
        self.clock.now += self.seconds
        if self.fail:
            raise RuntimeError("secret ticket title")
        return []


def _run(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    passes: list[dict[str, float]],
    fail: frozenset[str] = frozenset(),
) -> None:
    """One connector run of ``len(passes)`` passes; pass ``n`` gives each collector its seconds."""
    clock = FakeClock()
    collectors = {k: Slow(clock, s, fail=k in fail) for k, s in passes[0].items()}

    def between(done: int) -> None:
        if done < len(passes):
            for kind, seconds in passes[done].items():
                collectors[kind].seconds = seconds

    wait = Waits(len(passes), between)
    conn = connector(
        fake, token, store, tmp_path, wait, collectors=dict(collectors), monotonic=clock
    )
    conn.run()


def test_cloud_fast_pass_logs_no_warning_but_debug(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=loop.__name__)
    _run(fake, token, store, tmp_path, [{"plan": 1.0, "run": 2.0}])
    assert _warnings(caplog) == []
    debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
    assert "pass took 3.0 s; run 2.0 s, plan 1.0 s" in debug


def test_cloud_slow_passes_warn_throttled(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    slow = {"pause": 0.0, "ticket": 1.0, "run": 0.7, "plan": 0.2, "host": 1.3}
    passes = [
        {**slow, "host": 18.0},  # 19.9 s: warns
        {**slow, "host": 20.0},  # slow again within the hour: quiet
        {**slow, "host": 1.0},  # fast
        {**slow, "host": 45.0},  # 46.9 s, more than twice 19.9: warns again
    ]
    _run(fake, token, store, tmp_path, passes)
    assert _warnings(caplog) == [
        "slow pass: 19.9 s of a 30 s interval; host 18.0 s, ticket 1.0 s, run 0.7 s",
        "slow pass: 46.9 s of a 30 s interval; host 45.0 s, ticket 1.0 s, run 0.7 s",
    ]


def test_cloud_failing_collector_is_timed_and_pass_goes_on(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _run(fake, token, store, tmp_path, [{"host": 16.0, "plan": 0.5}], fail=frozenset({"host"}))
    assert _warnings(caplog) == ["slow pass: 16.5 s of a 30 s interval; host 16.0 s, plan 0.5 s"]
    assert "secret ticket title" not in _warnings(caplog)[0]
    assert [c.call for c in fake.calls] == ["hello", "sync", "bye"]


# reconcile ------------------------------------------------------------------------------------


def _step(name: str, seconds: float, fail: bool = False) -> tuple[str, str]:
    SECONDS[name] = seconds
    raise_ = "    raise RuntimeError('a ticket text')\n" if fail else ""
    body = f"    CLOCK.now += SECONDS[{name!r}]\n{raise_}"
    return name, f"from {__name__} import CLOCK, SECONDS\n\ndef step(ctx):\n{body}"


def _add(steps: dict[str, str], name: str, seconds: float, fail: bool = False) -> None:
    key, source = _step(name, seconds, fail)
    steps[key] = source


@pytest.fixture
def fresh_throttle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconcile, "_slow", pass_time.SlowPassWarning())


def _pass(env: Env) -> reconcile.ReconcileOutcome:
    return reconcile.reconcile_pass(dataclasses.replace(env.deps(), monotonic=CLOCK))


def _tail(slow: float) -> str:
    return f"step b_slow {slow} s, step c_mid 2.0 s, step a_fast 1.0 s"


@pytest.mark.usefixtures("fresh_throttle")
def test_reconcile_slow_passes_warn_throttled(
    env: Env, steps: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=reconcile.__name__)
    _add(steps, "a_fast", 1.0)
    _add(steps, "b_slow", 5.0)
    _add(steps, "c_mid", 2.0)
    _add(steps, "d_tiny", 0.5)
    _pass(env)  # 8.5 s: fast
    assert _warnings(caplog) == []
    assert any(r.getMessage().startswith("reconcile pass took 8.5 s") for r in caplog.records)

    SECONDS["b_slow"] = 20.0
    _pass(env)  # 23.5 s
    SECONDS["b_slow"] = 25.0
    _pass(env)  # 28.5 s, within the hour and not doubled
    SECONDS["b_slow"] = 45.0
    _pass(env)  # 48.5 s, doubled
    assert _warnings(caplog) == [
        f"slow reconcile pass: 23.5 s (limit 20 s); {_tail(20.0)}",
        f"slow reconcile pass: 48.5 s (limit 20 s); {_tail(45.0)}",
    ]


@pytest.mark.usefixtures("fresh_throttle")
def test_reconcile_failing_step_is_timed_and_pass_goes_on(
    env: Env, steps: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    _add(steps, "a_bad", 21.0, fail=True)
    _add(steps, "b_ok", 1.0)
    out = _pass(env)
    assert any(s.startswith("step ") and "a_bad" in s for s in out.skipped)
    [warning] = _warnings(caplog)
    assert warning.startswith(
        "slow reconcile pass: 22.0 s (limit 20 s); step a_bad 21.0 s, step b_ok 1.0 s"
    )
    assert "ticket text" not in warning
