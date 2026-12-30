"""The reconcile step ``host_forget``."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

from torca_testing.fake_prefect_io import FakePrefectIO

from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, SlotInfo
from torca.core.reconcile_steps import StepContext
from torca.core.steps import host_forget
from torca.plugins import Notification

NOW = datetime(2026, 1, 20, tzinfo=UTC)
LONG_AGO = NOW - timedelta(days=8)
RECENT = NOW - timedelta(days=6)


def report(host: str, ts: datetime) -> HostReport:
    return HostReport(
        host=host,
        version="0.0.0",
        ts=ts,
        accepting=True,
        draining=False,
        routes=[],
        capabilities=[],
        running=[],
        slots=SlotInfo(limit=1, used=0),
        guards=[],
        runners={},
    )


class Pass:
    def __init__(self) -> None:
        self.prefect = FakePrefectIO()
        self.prefect.workers["torca"] = {}
        self.notices: list[Notification] = []
        self.repairs: list[tuple[str, str, str]] = []

    def run(self) -> None:
        deps = SimpleNamespace(
            config=TorcaConfig.model_validate({}), prefect=self.prefect, pool_name=lambda: "torca"
        )
        step = StepContext(
            deps=cast("Any", deps),
            now=NOW,
            notice=self.notices.append,
            repair=lambda *args: self.repairs.append(args),
        )
        host_forget.step(step)


def test_host_forgotten_after_silence() -> None:
    run = Pass()
    run.prefect.publish_host_report(report("host-a", LONG_AGO))
    run.prefect.set_worker("torca", "host-a", LONG_AGO)
    run.prefect.set_worker("torca", "host-b", LONG_AGO)  # a worker without a report

    run.run()

    assert run.prefect.read_host_reports() == {}
    assert run.prefect.list_workers("torca") == []
    assert [n.kind for n in run.notices] == ["host_forgotten", "host_forgotten"]
    assert [kind for kind, _, _ in run.repairs] == ["host_forgotten", "host_forgotten"]

    run.run()
    assert len(run.notices) == 2


def test_fresh_host_kept() -> None:
    run = Pass()
    run.prefect.publish_host_report(report("host-a", RECENT))
    # Either sign of life is enough.
    run.prefect.publish_host_report(report("host-b", LONG_AGO))
    run.prefect.set_worker("torca", "host-b", RECENT)
    run.prefect.set_worker("torca", "host-c", None)  # never seen: no silence to measure

    run.run()

    assert set(run.prefect.read_host_reports()) == {"host-a", "host-b"}
    assert {w.name for w in run.prefect.list_workers("torca")} == {"host-b", "host-c"}
    assert run.notices == []
