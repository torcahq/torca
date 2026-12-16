"""The ``report`` flow on a real Prefect server: requeue submit, replay and intake trigger."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca import prefect_io
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.parts import ItemRef
from torca.core.report import INTAKE_DEPLOYMENT, ReportDeps
from torca.flows import report as report_module
from torca.model import ItemState, Outcome, job_key
from torca.store import DB_NAME, Store
from torca.testing.fake_notifier import FakeNotifier
from torca.testing.prefect_harness import PrefectServer
from torca.trackers.tickets import TicketsTracker

pytestmark = pytest.mark.integration

INST = "it01"
POOL = "torca-report-it"


async def _deploy(server: PrefectServer) -> None:
    """The job and intake deployments, with no worker: their runs stay Scheduled."""
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        for full_name in (prefect_io.JOB_DEPLOYMENT, INTAKE_DEPLOYMENT):
            flow_name, dep_name = full_name.split("/")
            flow_id = await client.create_flow_from_name(flow_name)
            await client.create_deployment(
                flow_id=flow_id,
                name=dep_name,
                entrypoint=f"torca.flows.{flow_name}:{flow_name}",
                work_pool_name=POOL,
                pull_steps=[],
            )


@pytest.fixture(scope="module")
def server(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[PrefectServer]:
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
        installation=INST,
    )
    try:
        asyncio.run(_deploy(prefect_server))
        yield prefect_server
    finally:
        prefect_io.reset()


@dataclass
class Bridge:
    store: Store
    tracker: TicketsTracker
    config: TorcaConfig
    ticket: int

    def state(self) -> ItemState:
        item = self.tracker.get(ItemRef(tracker="tickets", id=str(self.ticket)))
        assert item is not None
        return item.state


@pytest.fixture
def bridge(server: PrefectServer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Bridge:
    config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "projects": {
                "api": {"repo": "https://example.com/example-org/api.git", "publisher": "github"}
            },
            "publishers": {"github": {"type": "github"}},
        }
    )
    store = Store(tmp_path / DB_NAME)
    tracker = TicketsTracker(store=store)
    ticket, _ = store.add_ticket(project="api", title="Fix login", created_by="cli:tester")
    deps = ReportDeps(
        config=config,
        tracker=tracker,
        store=store,
        prefect=prefect_io,
        notifiers={"fake": FakeNotifier(tmp_path / "notices.json")},
    )
    monkeypatch.setattr(report_module, "deps_factory", lambda: deps)
    return Bridge(store, tracker, config, ticket.id)


def _start(bridge: Bridge, installation: str) -> str:
    """Claim run 1 and submit its job run, as intake does; return its job key.

    Each test passes its own installation id, so job keys differ between tests on one server.
    """
    item = bridge.tracker.get(ItemRef(tracker="tickets", id=str(bridge.ticket)))
    assert item is not None
    assert bridge.tracker.claim(item, "intake-1", 1).ok
    spec = resolve_job(item, "api", bridge.config, 1, installation)
    prefect_io.submit_job(spec)
    return spec.job_key


def _runs(tag: str) -> list[prefect_io.RunInfo]:
    return prefect_io.find_runs([tag])


def _intake_runs() -> int:
    return len([r for r in _runs("torca") if r.idempotency_key is None])


def test_report_flow_requeues_on_server_once(bridge: Bridge) -> None:
    installation = f"{INST}a"
    key = _start(bridge, installation)
    result = JobResult(job_key=key, outcome=Outcome.INFRA_FAILURE, host="worker-1")
    intake_before = _intake_runs()
    before = datetime.now(UTC)

    out: dict[str, Any] = report_module.report(result.model_dump(mode="json", by_alias=True))
    again: dict[str, Any] = report_module.report(result.model_dump(mode="json", by_alias=True))

    next_key = job_key(installation, "tickets", str(bridge.ticket), 2)
    assert out["next_job_key"] == next_key
    assert (out["state"], again["state"], again["replayed"]) == ("claimed", "claimed", True)
    runs = _runs(f"torca-key:{next_key}")
    assert len(runs) == 1
    run = runs[0]
    assert run.state is not None
    assert run.state.type is prefect_io.StateType.SCHEDULED
    assert run.expected_start_time is not None
    first_backoff = bridge.config.retry.infra_backoff[0]
    assert run.expected_start_time >= before + timedelta(seconds=first_backoff - 1)
    assert run.parameters["spec"]["run"] == 2
    assert _intake_runs() == intake_before + 2
    assert bridge.state() is ItemState.CLAIMED


def test_report_flow_success_and_flags(bridge: Bridge) -> None:
    installation = f"{INST}b"
    key = _start(bridge, installation)
    result = JobResult(
        job_key=key,
        outcome=Outcome.SUCCESS,
        pr_url="https://example.com/example-org/api/pull/3",
        summary_md="Done.\nDECIDE: keep the flag?\n",
    )
    out = report_module.report(result.model_dump(mode="json", by_alias=True))
    assert out["state"] == "in_review"
    assert out["flags"] == ["DECIDE: keep the flag?"]
    assert bridge.state() is ItemState.IN_REVIEW
    assert [t.id for t in bridge.store.tickets_needing_attention()] == [bridge.ticket]


def test_report_flow_has_flow_retries() -> None:
    assert report_module.report.retries == 5
    assert report_module.report.retry_delay_seconds == 360
    assert report_module.report.name == "report"
