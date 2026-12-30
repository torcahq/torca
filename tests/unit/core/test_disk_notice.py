"""The reconcile step ``disk_notice``: one ``disk_pressure`` notice per host and day."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from torca_testing.fake_prefect_io import FakePrefectIO

from torca.contracts.hostreport import DiskInfo, HostReport, SlotInfo
from torca.core.reconcile_steps import StepContext
from torca.core.steps import disk_notice
from torca.plugins import Notification
from torca.store import Store

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)


def report(host: str, pressure: bool) -> HostReport:
    return HostReport(
        host=host,
        ts=NOW,
        accepting=True,
        slots=SlotInfo(limit=1, used=0),
        scratch=DiskInfo(path="/scratch", free_gb=3.0, total_gb=100.0),
        disk_pressure=pressure,
    )


def test_notice_once_per_day(tmp_path: Path) -> None:
    prefect = FakePrefectIO()
    prefect.publish_host_report(report("host-a", True))
    prefect.publish_host_report(report("host-b", False))
    store = Store(tmp_path / "torca.db")
    notices: list[Notification] = []

    def run(now: datetime) -> None:
        deps = SimpleNamespace(prefect=prefect, store=store)
        ctx = StepContext(
            deps=cast("Any", deps), now=now, notice=notices.append, repair=lambda *a: None
        )
        disk_notice.step(ctx)

    run(NOW)
    run(NOW + timedelta(hours=6))
    assert [(n.kind, n.dedup_key) for n in notices] == [("disk_pressure", "disk:host-a:2026-12-17")]
    assert notices[0].facts["free_gb"] == "3"

    run(NOW + timedelta(days=1))
    assert [n.dedup_key for n in notices][1:] == ["disk:host-a:2026-12-18"]

    # No notice once the report no longer says so.
    prefect.publish_host_report(report("host-a", False))
    run(NOW + timedelta(days=2))
    assert len(notices) == 2
