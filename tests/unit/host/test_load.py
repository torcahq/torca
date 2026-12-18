"""LOAD-MEASURE: the sampler, the busy state, the settings and the host report."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from torca.config.schema import GuardsConfig
from torca.contracts.hostreport import HOSTREPORT_MAX_BYTES, HostReport, SlotInfo
from torca.host.load import TEST_READING_ENV, BusyState, LoadReading, LoadSampler

MEMINFO = "MemTotal:       16000000 kB\nMemFree:  100 kB\nMemAvailable:   {avail} kB\n"


def stat(busy: int, idle: int) -> str:
    # user nice system idle iowait irq softirq steal
    return f"cpu  {busy} 0 0 {idle} 0 0 0 0\ncpu0 1 2 3 4 5 6 7 8\nintr 1\n"


class Source:
    """A scripted /proc and clock."""

    def __init__(self) -> None:
        self.stat = stat(0, 0)
        self.meminfo = MEMINFO.format(avail=16000000)
        self.now = 0.0

    def sampler(self) -> LoadSampler:
        def read_stat() -> str:
            if isinstance(self.stat, Exception):
                raise self.stat
            return self.stat

        return LoadSampler(
            stat=read_stat, meminfo=lambda: self.meminfo, clock=lambda: self.now, window_s=30
        )


def test_first_reading_has_no_cpu_yet() -> None:
    src = Source()
    src.stat = stat(10, 90)
    reading = src.sampler().sample()
    assert reading.cpu_pct is None
    assert reading.mem_pct == 0.0


def test_idle_and_full() -> None:
    src = Source()
    sampler = src.sampler()
    src.stat = stat(10, 90)
    sampler.sample()
    src.now, src.stat = 30, stat(10, 390)
    assert sampler.sample().cpu_pct == 0.0
    src.now, src.stat = 60, stat(310, 390)
    assert sampler.sample().cpu_pct == 100.0  # base is the reading at t=30


def test_full_load() -> None:
    src = Source()
    sampler = src.sampler()
    src.stat = stat(0, 0)
    sampler.sample()
    src.now, src.stat = 30, stat(300, 0)
    assert sampler.sample().cpu_pct == 100.0


def test_window_is_average_of_about_30_seconds() -> None:
    src = Source()
    sampler = src.sampler()
    sampler.sample()  # t=0
    src.now, src.stat = 10, stat(0, 100)
    sampler.sample()
    src.now, src.stat = 20, stat(100, 100)
    assert sampler.sample().cpu_pct == 50.0  # from t=0
    src.now, src.stat = 45, stat(100, 300)
    # base is the newest reading 30 s or more old (t=10): 100 busy of 300 ticks
    assert sampler.sample().cpu_pct == pytest.approx(33.3, abs=0.05)


def test_memory_percent_uses_memavailable() -> None:
    src = Source()
    src.meminfo = MEMINFO.format(avail=4000000)
    reading = src.sampler().sample()
    assert reading.mem_pct == 75.0
    assert reading.mem_free_gb == pytest.approx(4000000 / 1024**2)
    assert reading.mem_total_gb == pytest.approx(16000000 / 1024**2)


def arcstats(size: int, c_min: int) -> str:
    return (
        "13 1 0x01 147 39984 5 6\nname                            type data\n"
        f"c_min                           4    {c_min}\n"
        f"size                            4    {size}\n"
        "compressed_size                 4    999999999999\n"
    )


def test_a_full_zfs_cache_is_not_used_memory() -> None:
    gib = 1024**3
    meminfo = f"MemTotal: {125 * 1024**2} kB\nMemAvailable: {20 * 1024**2} kB\n"

    def read(text: str) -> LoadReading:
        return LoadSampler(stat=lambda: "", meminfo=lambda: meminfo, arcstats=lambda: text).sample()

    assert read("").mem_pct == 84.0  # no ZFS
    full = read(arcstats(84 * gib, 4 * gib))
    assert full.mem_pct == 20.0
    assert full.mem_free_gb == pytest.approx(100)
    assert BusyState(70, 60).update(None, full.mem_pct) is False
    assert read(arcstats(1 * gib, 4 * gib)).mem_pct == 84.0  # below its minimum: nothing to give
    assert read(arcstats(500 * gib, 4 * gib)).mem_pct == 0.0  # never more than the machine has
    assert read("garbage\nsize 4 x\n").mem_pct == 84.0


def test_unreadable_files_are_unknown() -> None:
    src = Source()
    sampler = src.sampler()
    sampler.sample()
    src.stat = OSError("gone")  # type: ignore[assignment]
    src.meminfo = "garbage"
    src.now = 30
    reading = sampler.sample()
    assert (reading.cpu_pct, reading.mem_pct, reading.mem_total_gb) == (None, None, None)


def test_garbled_stat_is_unknown() -> None:
    src = Source()
    src.stat = "cpu  a b c d\n"
    assert src.sampler().sample().cpu_pct is None


def test_counter_going_backwards_starts_a_new_window() -> None:
    src = Source()
    sampler = src.sampler()
    src.stat = stat(500, 500)
    sampler.sample()
    src.now, src.stat = 30, stat(10, 20)  # e.g. after a counter reset
    assert sampler.sample().cpu_pct is None
    src.now, src.stat = 60, stat(20, 20 + 10)
    assert sampler.sample().cpu_pct == 50.0


def test_macos_readers() -> None:
    top = (
        "CPU usage: 1.0% user, 2.0% sys, 97.0% idle\nCPU usage: 10.0% user, 20.0% sys, 70.0% idle\n"
    )
    vm = (
        "Mach Virtual Memory Statistics: (page size of 4096 bytes)\n"
        "Pages free:  1000.\nPages inactive:  1000.\n"
    )
    sampler = LoadSampler(top=lambda: top, vm_stat=lambda: vm, memsize=lambda: 8000 * 4096)
    reading = sampler.sample()
    assert reading.cpu_pct == 30.0
    assert reading.mem_pct == 75.0


# ------------------------------------------------------------------------------------ busy state


def test_busy_above_stays_at_65_free_below_60() -> None:
    state = BusyState(70, 60)
    assert state.update(70, 10) is False  # not above
    assert state.update(72, 10) is True
    assert state.reason == "CPU 72 %"
    assert state.update(65, 10) is True
    assert state.reason == "CPU 65 %"
    assert state.update(59, 10) is False
    assert state.reason == ""


def test_memory_alone_makes_busy_and_both_must_drop() -> None:
    state = BusyState(70, 60)
    assert state.update(5, 85) is True
    assert state.reason == "memory 85 %"
    assert state.update(5, 65) is True
    assert state.update(65, 5) is True
    assert state.update(59, 59) is False
    assert state.update(75, 75) is True
    assert state.reason == "CPU 75 %, memory 75 %"


def test_off_is_never_busy() -> None:
    state = BusyState(None, 60)
    assert state.update(100, 100) is False
    assert state.reason == ""


def test_unknown_never_makes_busy() -> None:
    state = BusyState(70, 60)
    assert state.update(None, None) is False
    assert state.update(None, 90) is True
    assert state.update(None, None) is False


def test_state_refuses_bad_limits() -> None:
    with pytest.raises(ValueError, match="below"):
        BusyState(60, 60)


# ----------------------------------------------------------------------------------- settings


def test_settings_defaults_and_off() -> None:
    cfg = GuardsConfig.model_validate({})
    assert (cfg.busy_above_pct, cfg.resume_below_pct) == (70, 60)
    assert GuardsConfig.model_validate({"busy_above_pct": "off"}).busy_above_pct is None


@pytest.mark.parametrize(
    "data",
    [
        {"busy_above_pct": 60},
        {"busy_above_pct": 50, "resume_below_pct": 55},
        {"resume_below_pct": 70},
        {"busy_above_pct": 101},
        {"resume_below_pct": 0},
    ],
)
def test_settings_refuse_lower_limit_not_below_upper(data: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        GuardsConfig.model_validate(data)


def test_settings_off_allows_any_lower_limit() -> None:
    assert GuardsConfig.model_validate({"busy_above_pct": "off", "resume_below_pct": 90})


# ------------------------------------------------------------------------------------- report

NOW = datetime(2026, 1, 1, tzinfo=UTC)
OLD_REQUIRED = {"host", "ts", "accepting", "slots"}


def test_report_parses_with_previous_required_fields_only() -> None:
    fixture = json.loads(
        (Path(__file__).parents[2] / "contracts" / "v1" / "hostreport.json").read_text()
    )
    report = HostReport.model_validate(
        {
            "host": "h",
            "ts": NOW.isoformat(),
            "accepting": True,
            "slots": {"limit": 1, "used": 0},
        }
    )
    assert (report.cpu_pct, report.mem_pct, report.busy, report.busy_reason) == (None,) * 4
    assert HostReport.model_validate(fixture).busy is None


def test_new_report_is_readable_by_an_old_reader_and_fits() -> None:
    report = HostReport(
        host="h",
        ts=NOW,
        accepting=True,
        slots=SlotInfo(limit=1, used=0),
        cpu_pct=99.9,
        mem_pct=88.8,
        busy=True,
        busy_reason="CPU 100 %, memory 89 %",
    )
    data = json.loads(report.compact_json())
    # an older reader knows none of the new fields and drops them
    old = {k: v for k, v in data.items() if k not in {"cpu_pct", "mem_pct", "busy", "busy_reason"}}
    assert HostReport.model_validate(old).accepting is True
    assert HostReport.model_validate(data) == report
    assert report.compact_size() <= HOSTREPORT_MAX_BYTES


# --------------------------------------------------------------- injected reading (tests only)


def test_injected_reading_replaces_the_machine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "load.json"
    monkeypatch.setenv(TEST_READING_ENV, str(path))
    sampler = LoadSampler()
    assert sampler.sample() == LoadReading()  # no file yet: unknown
    path.write_text('{"cpu_pct": 72, "mem_pct": 40.5, "mem_free_gb": 8, "mem_total_gb": 16}')
    assert sampler.sample() == LoadReading(
        cpu_pct=72.0, mem_pct=40.5, mem_free_gb=8.0, mem_total_gb=16.0
    )
    path.write_text("not json")
    assert sampler.sample() == LoadReading()


def test_injected_reading_ignored_with_readers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "load.json"
    path.write_text('{"cpu_pct": 99, "mem_pct": 99}')
    monkeypatch.setenv(TEST_READING_ENV, str(path))
    meminfo = "MemTotal: 1048576 kB\nMemAvailable: 524288 kB\n"
    reading = LoadSampler(stat=lambda: "cpu 1 0 1 8 0 0 0 0\n", meminfo=lambda: meminfo).sample()
    assert reading.mem_pct == 50.0
