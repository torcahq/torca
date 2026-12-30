"""A budget of 3 jobs a day, set on the only repository and copied once to its queue (the default
one), stops the fourth with reason ``budget`` and resumes after
midnight in ``window_tz`` (SPEC §4.8, §13 M2 acceptance 2).

Intake passes run on the real torca tickets tracker and the Prefect double, with an injected
clock. Each submitted job "finishes" at once: its run completes and a ``job.finished`` event is
stored, which is what the budget counts.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, intake_pass
from torca.core.report import FINISHED_EVENT, parse_job_key
from torca.model import PauseReason
from torca.plugins import CheckResult, Notification
from torca.prefect_io import StateType
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

pytestmark = pytest.mark.integration

# 20:00 in Berlin (UTC+2 in June); local midnight is 22:00 UTC.
START = datetime(2026, 6, 1, 18, 0, tzinfo=UTC)
LOCAL_MIDNIGHT = datetime(2026, 6, 1, 22, 0, tzinfo=UTC)


class Recorder:
    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def send(self, n: Notification) -> bool:
        self.sent.append(n)
        return True

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


def test_jobs_per_day_3(tmp_path: Path) -> None:
    now = [START]

    def clock() -> datetime:
        return now[0]

    config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "budget": {"window_tz": "Europe/Berlin"},
            "intake": {"max_claims_per_pass": 1},
            "projects": {
                "app": {
                    "repo": "https://example.org/example-org/app.git",
                    "publisher": "github",
                    "budget": {"day": {"max_jobs": 3}},
                },
            },
        }
    )
    store = Store(tmp_path / DB_NAME, clock=clock)
    queue_store.ensure_route_queues(store, config)  # as the Bridge does at its start
    prefect = FakePrefectIO(installation="inst01", clock=clock)
    channel = Recorder()
    deps = IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=clock,
        notifiers={"test": channel},
    )
    for i in range(5):
        store.add_ticket(project="app", title=f"Ticket {i}", created_by="cli:test")

    def run_pass() -> list[str]:
        prefect.publish_host_report(
            HostReport(
                host="host-a",
                ts=now[0] - timedelta(seconds=5),
                accepting=True,
                routes=["default"],
                slots=SlotInfo(limit=1, used=0),
                runners={
                    "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
                },
            )
        )
        done = intake_pass(deps)
        for c in done.selected:
            run = prefect.run_by_key(c.spec.job_key)
            assert run is not None
            prefect.set_run_state(run.id, StateType.COMPLETED)
            store.append_event(
                FINISHED_EVENT,
                job_key=c.spec.job_key,
                ticket_id=int(parse_job_key(c.spec.job_key).id),
                data={"project": "app", "outcome": "success", "cost_usd": 0.5},
            )
        now[0] += timedelta(minutes=10)
        return list(done.waiting.values())

    for _ in range(3):
        run_pass()
    assert len(prefect.runs) == 3

    # The fourth waits with reason `budget`, however often intake runs before midnight.
    for _ in range(5):
        waiting = run_pass()
        assert waiting, "the fourth ticket should wait"
        assert all("over its day budget" in w for w in waiting), waiting
    assert len(prefect.runs) == 3
    (pause,) = prefect.read_pauses().pauses
    assert pause.reason is PauseReason.BUDGET
    assert pause.until == LOCAL_MIDNIGHT
    assert [n.kind for n in channel.sent] == ["budget_reached"]

    # The test clock crosses midnight in Berlin: the pause has run out and the fourth starts.
    now[0] = LOCAL_MIDNIGHT + timedelta(minutes=1)
    run_pass()
    assert len(prefect.runs) == 4
    assert len(channel.sent) == 1
