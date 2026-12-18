"""torca's process worker (SPREAD): Prefect's ``process`` worker that takes only its share.

The worker overrides ``BaseWorker._get_scheduled_flow_runs``, a private Prefect method. These tests
guard that: Prefect must still call it from ``get_and_submit_flow_runs`` and submit only the runs it
returns, and ``--type process`` must still resolve to torca's class.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from typing import Any

import anyio
import pytest
from prefect.client.schemas.objects import FlowRun
from prefect.client.schemas.responses import WorkerFlowRunResponse
from prefect.utilities.dispatch import lookup_type
from prefect.workers.base import BaseWorker

from torca.host import spread, watchkeeper, worker_child
from torca.host.worker_child import TorcaProcessWorker
from torca.prefect_io import PrefectUnavailable, RunInfo

Q = "general@fake"
PEER = spread.Peer("host-b", 8, frozenset({"general"}), frozenset({"fake"}))


def responses(n: int) -> list[WorkerFlowRunResponse]:
    return [
        WorkerFlowRunResponse(
            work_pool_id=uuid.uuid4(),
            work_queue_id=uuid.uuid4(),
            flow_run=FlowRun(
                id=uuid.uuid4(), name=f"run-{i}", flow_id=uuid.uuid4(), work_queue_name=Q
            ),
        )
        for i in range(n)
    ]


class _Setting:
    def __init__(self, value: float) -> None:
        self._value = value

    def value(self) -> float:
        return self._value


class Harness:
    """A worker whose poll returns ``waiting`` and whose submissions are recorded."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, limit: int | None = 8) -> None:
        self.waiting: list[WorkerFlowRunResponse] = []
        self.submitted: list[list[str]] = []
        self.snapshot: tuple[list[spread.Peer], list[RunInfo]] | Exception = ([PEER], [])
        self.clock = 1000.0

        async def scheduled(_self: BaseWorker) -> list[WorkerFlowRunResponse]:
            return list(self.waiting)

        def snapshot(me: str) -> tuple[list[spread.Peer], list[RunInfo]]:
            assert me == "host-a"
            if isinstance(self.snapshot, Exception):
                raise self.snapshot
            return self.snapshot

        monkeypatch.setattr(BaseWorker, "_get_scheduled_flow_runs", scheduled)
        monkeypatch.setattr(worker_child, "_shared_snapshot", snapshot)
        monkeypatch.setattr(worker_child, "_monotonic", lambda: self.clock)
        monkeypatch.setattr(worker_child, "PREFECT_WORKER_QUERY_SECONDS", _Setting(10))
        self.limiter: anyio.CapacityLimiter | None = None
        self.held: set[uuid.UUID] = set()
        self.worker = TorcaProcessWorker(
            work_pool_name="torca", work_queues=[Q], name="host-a", limit=limit
        )

        async def submit(flow_run_response: list[WorkerFlowRunResponse]) -> list[Any]:
            self.submitted.append([r.flow_run.name for r in flow_run_response])
            for r in flow_run_response:  # as Prefect does: one slot per run it submits
                if r.flow_run.id not in self.held:
                    self.held.add(r.flow_run.id)
                    self.worker.limiter.acquire_on_behalf_of_nowait(r.flow_run.id)
            return []

        self.worker._submit_scheduled_flow_runs = submit  # type: ignore[method-assign]
        self.worker._has_successfully_synced = True

    def poll(self) -> list[str]:
        async def go() -> None:
            if self.limiter is None:
                self.limiter = anyio.CapacityLimiter(8)
            self.worker._limiter = self.limiter
            await self.worker.get_and_submit_flow_runs()

        asyncio.run(go())
        return self.submitted[-1]


def test_process_type_resolves_to_torca_worker() -> None:
    assert lookup_type(BaseWorker, "process") is TorcaProcessWorker


def test_prefect_submits_only_the_share(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.waiting = responses(6)
    assert h.poll() == ["run-0", "run-2", "run-4"]


def test_left_runs_are_taken_once_overdue(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.waiting = responses(4)
    assert h.poll() == ["run-0", "run-2"]
    h.waiting = [r for r in h.waiting if r.flow_run.name in {"run-1", "run-3"}]
    h.clock += 10
    assert h.poll() == []  # host-b still counts as idle, and has had one poll only
    h.clock += 15
    assert h.poll() == ["run-1", "run-3"]


def test_no_peer_means_every_run(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.snapshot = ([], [])
    h.waiting = responses(5)
    assert len(h.poll()) == 5


def test_prefect_errors_fail_open(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.snapshot = PrefectUnavailable("down")
    h.waiting = responses(5)
    assert len(h.poll()) == 5


def test_runs_being_submitted_are_passed_on_and_not_counted_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch)
    h.waiting = responses(2)
    assert h.poll() == ["run-0"]
    # run-0 is still Scheduled while Prefect submits it: it stays in the list (Prefect skips it).
    assert h.poll() == ["run-0"]


def test_without_limit_every_run(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, limit=None)
    h.waiting = responses(3)
    assert len(h.poll()) == 3


def test_main_runs_prefect_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    import prefect.cli

    seen: list[list[str]] = []
    monkeypatch.setattr(prefect.cli, "app", lambda: seen.append(list(sys.argv)))
    monkeypatch.setattr(sys, "argv", ["x"])
    worker_child.main(["worker", "start", "--pool", "torca"])
    assert seen == [["prefect", "worker", "start", "--pool", "torca"]]


def test_watchkeeper_starts_the_torca_worker() -> None:
    from torca.config.schema import HostConfig

    host = HostConfig.model_validate({"name": "host-a", "limit": 3})
    argv = watchkeeper.worker_command(host, [Q])
    assert argv[:3] == [sys.executable, "-m", "torca.host.worker_child"]
    assert argv[3:] == [
        "worker",
        "start",
        "--pool",
        "torca",
        "--type",
        "process",
        "--name",
        "host-a",
        "--limit",
        "3",
        "--work-queue",
        Q,
    ]


def test_alone_it_takes_no_more_than_its_free_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.snapshot = ([], [])
    h.waiting = responses(10)
    assert h.poll() == [f"run-{i}" for i in range(8)]
    # Prefect could not take run-8 and run-9: they are not this worker's, so a new peer levels them.
    h.snapshot = ([PEER], [])
    h.waiting = h.waiting[8:]
    assert h.poll() == []
