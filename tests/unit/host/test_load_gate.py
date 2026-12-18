"""The load gate (LOAD-GATE): how many new runs a worker may start, from its machine's load."""

from __future__ import annotations

import pytest

from torca.config.schema import GuardsConfig, HostConfig
from torca.host import watchkeeper
from torca.host.load import LoadReading
from torca.host.load_gate import ENV_VAR, SETTLE_S, STEP, GateSettings, LoadGate


class FakeSampler:
    """Gives ``reading`` at every sample, or raises ``error``."""

    def __init__(self) -> None:
        self.reading = LoadReading(cpu_pct=10.0, mem_pct=20.0)
        self.error: Exception | None = None

    def sample(self) -> LoadReading:
        if self.error is not None:
            raise self.error
        return self.reading


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def gate(step: int = STEP, settle_s: float = SETTLE_S) -> tuple[LoadGate, FakeSampler, Clock]:
    sampler, clock = FakeSampler(), Clock()
    g = LoadGate(
        GateSettings(70.0, 60.0, start_step=step, start_settle_s=settle_s),
        sampler=sampler,  # type: ignore[arg-type]
        clock=clock,
    )
    return g, sampler, clock


def test_defaults_are_documented_numbers() -> None:
    assert (STEP, SETTLE_S) == (2, 60.0)
    g = GuardsConfig()
    assert (g.start_step, g.start_settle_s) == (STEP, SETTLE_S)


def test_busy_takes_none() -> None:
    g, sampler, _ = gate()
    sampler.reading = LoadReading(cpu_pct=85.0, mem_pct=20.0)
    assert g.measure() is True
    assert g.reason == "CPU 85 %"
    assert g.allowance(running=1) == 0
    assert g.allowance(running=5) == 0


def test_busy_and_idle_worker_takes_one() -> None:
    g, sampler, clock = gate()
    sampler.reading = LoadReading(cpu_pct=20.0, mem_pct=90.0)
    g.measure()
    assert g.allowance(running=0) == 1
    g.started(1)
    # Prefect has not counted its slot yet: the settling run still counts.
    assert g.allowance(running=0) == 0
    clock.now += SETTLE_S
    assert g.allowance(running=0) == 1


def test_at_most_the_step_per_window() -> None:
    g, _, clock = gate()
    g.measure()
    assert g.allowance(running=0) == 2
    g.started(2)
    assert g.allowance(running=2) == 0
    clock.now += 30
    g.measure()
    assert g.allowance(running=2) == 0  # still settling: the CPU window does not show them yet
    clock.now += 30
    g.measure()
    assert g.allowance(running=2) == 2


def test_a_partial_step_leaves_the_rest() -> None:
    g, _, clock = gate(step=3)
    g.measure()
    g.started(1)
    assert g.allowance(running=1) == 2
    clock.now += 20
    g.started(2)
    clock.now += SETTLE_S - 20
    assert g.allowance(running=3) == 1  # the first one has settled, the other two not yet


def test_free_again_only_below_the_lower_limit() -> None:
    g, sampler, _ = gate()
    sampler.reading = LoadReading(cpu_pct=75.0, mem_pct=20.0)
    assert g.measure()
    sampler.reading = LoadReading(cpu_pct=65.0, mem_pct=20.0)
    assert g.measure()
    assert g.allowance(running=1) == 0
    sampler.reading = LoadReading(cpu_pct=55.0, mem_pct=20.0)
    assert not g.measure()
    assert g.allowance(running=1) == 2


def test_unknown_or_failed_reading_is_not_busy() -> None:
    g, sampler, _ = gate()
    sampler.reading = LoadReading()
    assert not g.measure()
    sampler.error = OSError("no /proc")
    assert not g.measure()
    assert g.allowance(running=4) == 2


def test_settings_travel_in_the_environment() -> None:
    s = GateSettings(80.0, 50.0, start_step=3, start_settle_s=45.0)
    assert GateSettings.from_env({ENV_VAR: s.to_env()}) == s
    assert GateSettings.from_env({}) is None
    assert GateSettings.from_env({ENV_VAR: '{"busy_above_pct": 70, "resume_below_pct": 60}'}) == (
        GateSettings(70.0, 60.0)
    )


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "{}",
        '{"busy_above_pct": 70, "resume_below_pct": 60, "start_step": 0}',
        '{"busy_above_pct": 60, "resume_below_pct": 70}',
    ],
)
def test_bad_settings_raise(raw: str) -> None:
    with pytest.raises((ValueError, KeyError, TypeError)):
        LoadGate(GateSettings.from_env({ENV_VAR: raw}))  # type: ignore[arg-type]


def test_watchkeeper_passes_the_guards_to_the_child() -> None:
    host = HostConfig.model_validate(
        {"name": "host-a", "guards": {"busy_above_pct": 80, "start_step": 3}}
    )
    env = watchkeeper.load_gate_env(host)
    assert GateSettings.from_env(env) == GateSettings(80.0, 60.0, 3, 60.0)


def test_off_turns_the_gate_off() -> None:
    host = HostConfig.model_validate({"name": "host-a", "guards": {"busy_above_pct": "off"}})
    assert watchkeeper.load_gate_env(host) == {}
    with pytest.raises(ValueError, match="start_step"):
        GuardsConfig.model_validate({"start_step": 0})
