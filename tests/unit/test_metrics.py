"""``torca.metrics``: collect from the store and the Prefect double, render Prometheus text."""

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca import metrics
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, SlotInfo
from torca.model import Pause, PauseReason, PauseScope
from torca.prefect_io import JOB_DEPLOYMENT
from torca.store import Store
from torca.testing.fake_prefect_io import FakePrefectIO

NOW = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
CONFIG = TorcaConfig.model_validate({"bridge": {"installation": "inst01"}})


def _host(name: str, age_s: int, **changes: object) -> HostReport:
    report = HostReport(
        host=name,
        ts=NOW - timedelta(seconds=age_s),
        accepting=True,
        slots=SlotInfo(limit=3, used=1),
    )
    return report.model_copy(update=changes)


def _pause(scope: str, until: datetime | None = None) -> Pause:
    return Pause(
        scope=PauseScope.parse(scope),
        reason=PauseReason.MANUAL,
        since=NOW - timedelta(hours=2),
        until=until,
        set_by="cli:octo-maintainer",
        auto_resume=False,
    )


@pytest.fixture
def store(tmp_path: Path) -> Store:
    store = Store(tmp_path / "torca.db", clock=lambda: NOW)
    for title in ("First", "Second"):
        store.add_ticket(project="api", title=title, created_by="cli:octo-maintainer")
    for key, outcome, cost in (("a", "succeeded", 1.25), ("b", "failed", None), ("c", "failed", 2)):
        data = {"project": "api", "outcome": outcome, "cost_usd": cost}
        store.append_event("job.finished", dedup_key=key, data=data)
    store.append_event("pause.set", data={"project": "api"})
    store.upsert_quota_windows(
        "claude",
        [("five_hour", 0.5, NOW + timedelta(hours=1)), ("old", 0.9, NOW - timedelta(hours=1))],
        seen_at=NOW,
    )
    return store


@pytest.fixture
def prefect() -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    for key, tags in (
        ("k1", ["torca", "torca-key:k1", "torca-route:default"]),
        ("report", ["torca", "torca-report"]),
    ):
        fake._create(
            JOB_DEPLOYMENT,
            parameters={},
            idempotency_key=key,
            name=None,
            tags=tags,
            work_queue_name=None,
            scheduled_time=None,
        )
    fake.publish_host_report(
        _host(
            "host-a",
            5,
            slots=SlotInfo(limit=3, used=1, max=8),
            cpu_pct=72.5,
            mem_pct=40.0,
            busy=True,
            busy_reason="CPU 72 %",
        )
    )
    fake.publish_host_report(_host("host-b", 5, draining=True))
    fake.publish_host_report(_host("host-c", 3600))
    held = [_pause("project:api"), _pause("all", until=NOW - timedelta(hours=1))]
    fake.update_pauses(lambda env: env.model_copy(update={"pauses": held}))
    return fake


def _text(store: Store, prefect: FakePrefectIO) -> str:
    return metrics.render(metrics.collect(CONFIG, store, prefect, clock=lambda: NOW))


GOLDEN = """\
# HELP torca_info Version and installation id of torca; always 1.
# TYPE torca_info gauge
torca_info{version="1.2.3",installation="inst01"} 1
# HELP torca_up 1 if the component answered.
# TYPE torca_up gauge
torca_up{component="prefect"} 1
# HELP torca_tickets Tickets in the store.
# TYPE torca_tickets gauge
torca_tickets{state="ready",project="api"} 2
# HELP torca_quota_utilization Last seen use of a quota window of a runner account (1 is all of it).
# TYPE torca_quota_utilization gauge
torca_quota_utilization{account="claude",window="five_hour"} 0.5
# HELP torca_jobs_finished_total Finished job runs.
# TYPE torca_jobs_finished_total counter
torca_jobs_finished_total{project="api",outcome="failed"} 2
torca_jobs_finished_total{project="api",outcome="succeeded"} 1
# HELP torca_cost_usd_total Cost of finished job runs in US dollars.
# TYPE torca_cost_usd_total counter
torca_cost_usd_total{project="api"} 3.25
# HELP torca_runs_unfinished Job runs not finished.
# TYPE torca_runs_unfinished gauge
torca_runs_unfinished{route="default",state="scheduled"} 1
# HELP torca_hosts Worker hosts by the age of their last report.
# TYPE torca_hosts gauge
torca_hosts{state="fresh"} 2
torca_hosts{state="stale"} 1
# HELP torca_host_free_slots Free job slots of a host; 0 if it takes no new jobs.
# TYPE torca_host_free_slots gauge
torca_host_free_slots{host="host-a"} 2
torca_host_free_slots{host="host-b"} 0
# HELP torca_host_slots Job slots of a host: used, effective (what fits now) and max (the limit).
# TYPE torca_host_slots gauge
torca_host_slots{host="host-a",kind="effective"} 3
torca_host_slots{host="host-a",kind="max"} 8
torca_host_slots{host="host-a",kind="used"} 1
torca_host_slots{host="host-b",kind="effective"} 3
torca_host_slots{host="host-b",kind="used"} 1
# HELP torca_host_cpu_percent CPU use of the whole host.
# TYPE torca_host_cpu_percent gauge
torca_host_cpu_percent{host="host-a"} 72.5
# HELP torca_host_memory_percent Memory use of the whole host.
# TYPE torca_host_memory_percent gauge
torca_host_memory_percent{host="host-a"} 40.0
# HELP torca_host_busy 1 if the host is busy and takes no new job, else 0.
# TYPE torca_host_busy gauge
torca_host_busy{host="host-a"} 1
# HELP torca_host_state 1 for the state a host is in: free, full, busy, paused, draining or broken.
# TYPE torca_host_state gauge
torca_host_state{host="host-a",state="broken"} 0
torca_host_state{host="host-a",state="busy"} 1
torca_host_state{host="host-a",state="draining"} 0
torca_host_state{host="host-a",state="free"} 0
torca_host_state{host="host-a",state="full"} 0
torca_host_state{host="host-a",state="paused"} 0
torca_host_state{host="host-b",state="broken"} 0
torca_host_state{host="host-b",state="busy"} 0
torca_host_state{host="host-b",state="draining"} 1
torca_host_state{host="host-b",state="free"} 0
torca_host_state{host="host-b",state="full"} 0
torca_host_state{host="host-b",state="paused"} 0
# HELP torca_pauses_active Pauses in force.
# TYPE torca_pauses_active gauge
torca_pauses_active{scope_kind="account"} 0
torca_pauses_active{scope_kind="all"} 0
torca_pauses_active{scope_kind="host"} 0
torca_pauses_active{scope_kind="project"} 1
torca_pauses_active{scope_kind="queue"} 0
torca_pauses_active{scope_kind="runner"} 0
"""


def test_render_golden(
    store: Store, prefect: FakePrefectIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metrics, "__version__", "1.2.3")
    assert _text(store, prefect) == GOLDEN


def test_account_pause_counted(store: Store, prefect: FakePrefectIO) -> None:
    # Quota outcomes pause ``account:<provider>/<label>`` (M2-E7-S3).
    held = [_pause("account:anthropic/main"), _pause("runner:codex")]
    prefect.update_pauses(lambda env: env.model_copy(update={"pauses": held}))
    text = _text(store, prefect)
    assert 'torca_pauses_active{scope_kind="account"} 1' in text
    assert 'torca_pauses_active{scope_kind="runner"} 1' in text
    assert 'torca_pauses_active{scope_kind="project"} 0' in text


def test_prefect_down_still_renders(store: Store, prefect: FakePrefectIO) -> None:
    prefect.unavailable = True
    text = _text(store, prefect)
    assert 'torca_up{component="prefect"} 0\n' in text
    assert 'torca_tickets{state="ready",project="api"} 2\n' in text
    assert 'torca_cost_usd_total{project="api"} 3.25\n' in text
    for name in ("torca_runs_unfinished", "torca_hosts", "torca_host_free", "torca_pauses"):
        assert name not in text


def test_label_escaping() -> None:
    sample = metrics.Sample((("project", 'a\\b"c\nd'),), 1)
    family = metrics.Metric("torca_x", "one\\two\nthree", "gauge", (sample,))
    assert metrics.render([family]) == (
        "# HELP torca_x one\\\\two\\nthree\n"
        "# TYPE torca_x gauge\n"
        'torca_x{project="a\\\\b\\"c\\nd"} 1\n'
    )


def test_metric_names_documented(store: Store, prefect: FakePrefectIO) -> None:
    doc = (Path(__file__).resolve().parents[2] / "docs" / "metrics.md").read_text("utf-8")
    families = metrics.collect(CONFIG, store, prefect, clock=lambda: NOW)
    documented = set(re.findall(r"^\| `(torca_\w+)` \|", doc, re.MULTILINE))
    # The merger's families exist only with the merger on (tests/unit/test_merger_observability.py).
    merger = {name for name in documented if name.startswith("torca_merger_")}
    assert documented - merger == {f.name for f in families}
    for family in families:
        row = next(line for line in doc.splitlines() if line.startswith(f"| `{family.name}` |"))
        assert f"| {family.type} |" in row
        for sample in family.samples:
            assert all(f"`{label}`" in row for label, _ in sample.labels)
