"""The ``intake`` flow against a real Prefect server: a ready ticket becomes a job run (SPEC §8.3).

No worker runs here: the job run is only created and stays Scheduled on its route's work queue.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from torca_testing.prefect_harness import PrefectServer

from torca import prefect_io, queue_store
from torca.flows.intake import intake
from torca.prefect_io import StateType
from torca.store import Store

pytestmark = pytest.mark.integration

POOL = "torca-intake"
ROUTE = "gpu"
INSTALLATION = "it01"

CONFIG = f"""\
[bridge]
installation = "{INSTALLATION}"

[publishers.github]
type = "github"

[routes.{ROUTE}]

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"
route = "{ROUTE}"
"""


async def _deploy(server: PrefectServer) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        await client.create_work_queue(name=ROUTE, work_pool_name=POOL)
        flow_name, dep_name = prefect_io.JOB_DEPLOYMENT.split("/")
        flow_id = await client.create_flow_from_name(flow_name)
        await client.create_deployment(
            flow_id=flow_id,
            name=dep_name,
            entrypoint="torca.flows.job:job",
            work_pool_name=POOL,
            pull_steps=[],
        )


@pytest.fixture
def bridge(
    prefect_server: PrefectServer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Store]:
    config = tmp_path / "torca.toml"
    config.write_text(CONFIG, encoding="utf-8")
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_CONFIG", str(config))
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path / "prefect-client",
        state_dir=tmp_path / "state",
        installation=INSTALLATION,
    )
    from prefect.settings import PREFECT_LOGGING_TO_API_ENABLED, temporary_settings

    try:
        asyncio.run(_deploy(prefect_server))
        # The flow runs in this process; its log handler must not outlive the module's server.
        with temporary_settings(updates={PREFECT_LOGGING_TO_API_ENABLED: False}):
            yield Store.in_data_dir()
    finally:
        prefect_io.reset()


def test_intake_flow_submits_job_run(bridge: Store) -> None:
    from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo

    prefect_io.publish_host_report(
        HostReport(
            host="host-a",
            ts=datetime.now(UTC),
            accepting=True,
            routes=[ROUTE],
            slots=SlotInfo(limit=1, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    ticket, _ = bridge.add_ticket(project="api", title="Fix the login", created_by="cli:it")
    key = f"torca:{INSTALLATION}:tickets:{ticket.id}:r1"

    summary = intake()

    assert summary["submitted"] == [key]
    (run,) = prefect_io.find_runs([f"torca-key:{key}"])
    assert run.idempotency_key == key
    assert run.work_queue_name == f"{ROUTE}@claude"
    assert run.state is not None
    assert run.state.type is StateType.SCHEDULED
    assert run.name == f"api:{ticket.id}:r1"
    (queue,) = [q for q in queue_store.list_queues(bridge) if q.route == ROUTE]
    assert set(run.tags) == {
        "torca",
        "torca-project:api",
        f"torca-ticket:tickets/{ticket.id}",
        f"torca-key:{key}",
        "torca-runner:claude",
        f"torca-route:{ROUTE}",
        f"torca-queue:{queue.id}",
    }
    assert run.parameters["spec"]["job_key"] == key
    claimed = bridge.get_ticket(ticket.id)
    assert claimed is not None
    assert (claimed.state.value, claimed.runs) == ("claimed", 1)
    assert [e.type for e in bridge.list_events(ticket.id) if e.type != "ticket.added"] == [
        "item.claimed",
        "job.submitted",
    ]

    # A second pass finds nothing ready and creates no second run.
    assert intake()["submitted"] == []
    assert len(prefect_io.find_runs([f"torca-key:{key}"])) == 1
