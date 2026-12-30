"""Fair share over many jobs: two queues, one per project, with weights 2:1 split the work about
40:20 (SPEC §13 M2 acceptance 1).

Intake passes run on the real torca tickets tracker and the Prefect double. A fake host with three
slots runs the jobs: after each pass the oldest running job completes, queued jobs start while a
slot is free, and the host report shows the busy slots. Both projects always have ready tickets.
"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, intake_pass
from torca.prefect_io import StateType
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

pytestmark = pytest.mark.integration

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
SLOTS = 3
JOBS = 60
TICKETS_PER_PROJECT = JOBS + 10


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "web": {
                    "repo": "https://example.org/example-org/web.git",
                    "publisher": "github",
                },
                "api": {
                    "repo": "https://example.org/example-org/app.git",
                    "publisher": "github",
                },
            },
            "intake": {"lookahead": 1},
        }
    )


def _report(prefect: FakePrefectIO, used: int) -> None:
    prefect.publish_host_report(
        HostReport(
            host="host-a",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=SLOTS, used=used),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )


def _project(tags: list[str]) -> str:
    return next(t.removeprefix("torca-project:") for t in tags if t.startswith("torca-project:"))


def test_fair_share_2_to_1(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    prefect = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    deps = IntakeDeps(
        config=_config(),
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: NOW,
    )
    queue_store.ensure_route_queues(store, deps.config)
    for project, weight in (("web", 2), ("api", 1)):  # the share is a queue's weight now
        queue_store.add_queue(
            store, project, weight=weight, projects=[project], config=deps.config, actor="cli:test"
        )
    # "api" has the older tickets, so the plain priority order would serve only "api".
    for project in ("api", "web"):
        for i in range(TICKETS_PER_PROJECT):
            store.add_ticket(project=project, title=f"{project} {i}", created_by="cli:test")

    completed: Counter[str] = Counter()
    running: list[str] = []  # run ids, oldest first
    _report(prefect, 0)
    for _ in range(4 * JOBS):
        if sum(completed.values()) >= JOBS:
            break
        intake_pass(deps)
        queued = [r for r in prefect.runs.values() if r.state.type is StateType.SCHEDULED]
        for run in sorted(queued, key=lambda r: r.expected_start_time):
            if len(running) < SLOTS:
                prefect.set_run_state(run.id, StateType.RUNNING)
                running.append(run.id)
        if running:
            done = running.pop(0)
            prefect.set_run_state(done, StateType.COMPLETED)
            completed[_project(prefect.runs[done].tags)] += 1
        _report(prefect, len(running))

    assert sum(completed.values()) == JOBS
    # 40:20 within ±10 % of the jobs.
    assert abs(completed["web"] - 40) <= JOBS * 0.1, completed
    assert abs(completed["api"] - 20) <= JOBS * 0.1, completed
