"""Tier fallback at hand-out against a real Prefect server (R29): with the first step's runner
paused, the intake flow submits the job to the second step's ``<route>@<runner>`` queue.

Two fake runner names, two hosts (each reports one of them); no worker runs, so the job run
stays Scheduled on its queue.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca import prefect_io
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.flows.intake import intake
from torca.model import Pause, PauseReason
from torca.prefect_io import StateType
from torca.store import Store
from torca.testing.prefect_harness import PrefectServer

pytestmark = pytest.mark.integration

POOL = "torca-fallback"
ROUTE = "default"
RUNNERS = ("alpha", "beta")
INSTALLATION = "it02"

CONFIG = f"""\
[bridge]
installation = "{INSTALLATION}"

[defaults]
tier = "high"

[publishers.github]
type = "github"

[runners.alpha]
type = "fake"

[runners.beta]
type = "fake"

[tiers.high]
describe = "Hard"
chain = [{{ runner = "alpha", model = "m1" }}, {{ runner = "beta", model = "m2" }}]

[projects.app]
repo = "https://example.org/example-org/app.git"
publisher = "github"
"""


async def _deploy(server: PrefectServer) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        for runner in RUNNERS:
            await client.create_work_queue(
                name=prefect_io.queue_for(ROUTE, runner), work_pool_name=POOL
            )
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
    monkeypatch.setenv("TORCA_CONFIG", str(config))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path / "prefect-client",
        state_dir=tmp_path / "state",
        installation=INSTALLATION,
    )
    from prefect.settings import PREFECT_LOGGING_TO_API_ENABLED, temporary_settings

    try:
        asyncio.run(_deploy(prefect_server))
        with temporary_settings(updates={PREFECT_LOGGING_TO_API_ENABLED: False}):
            yield Store.in_data_dir()
    finally:
        prefect_io.reset()


def _host(name: str, runner: str) -> HostReport:
    return HostReport(
        host=name,
        ts=datetime.now(UTC),
        accepting=True,
        routes=[ROUTE],
        slots=SlotInfo(limit=1, used=0),
        runners={runner: RunnerStatus(type="fake", available=True, authenticated=True)},
    )


def test_two_fake_runners_first_paused(bridge: Store) -> None:
    prefect_io.publish_host_report(_host("host-a", "alpha"))
    prefect_io.publish_host_report(_host("host-b", "beta"))
    pause = Pause(
        scope="runner:alpha",
        reason=PauseReason.MANUAL,
        since=datetime.now(UTC),
        set_by="cli:tester",
    )
    prefect_io.update_pauses(lambda env: env.model_copy(update={"pauses": [pause]}))
    ticket, _ = bridge.add_ticket(project="app", title="Fix the login", created_by="cli:it")
    key = f"torca:{INSTALLATION}:tickets:{ticket.id}:r1"

    summary = intake()

    assert summary["submitted"] == [key]
    (run,) = prefect_io.find_runs([f"torca-key:{key}"])
    assert run.work_queue_name == prefect_io.queue_for(ROUTE, "beta")
    assert run.state is not None
    assert run.state.type is StateType.SCHEDULED
    assert "torca-runner:beta" in run.tags
    assert run.parameters["spec"]["runner"]["name"] == "beta"
    assert run.parameters["spec"]["runner"]["model"] == "m2"
    (submitted,) = [e for e in bridge.list_events(ticket.id) if e.type == "job.submitted"]
    assert (submitted.data["tier"], submitted.data["tier_step"]) == ("high", 1)
    assert submitted.data["runner"] == "beta"
