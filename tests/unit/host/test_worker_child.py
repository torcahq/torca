"""torca's process worker (SPREAD): Prefect's ``process`` worker that takes only its share.

The worker overrides ``BaseWorker._get_scheduled_flow_runs``, a private Prefect method. These tests
guard that: Prefect must still call it from ``get_and_submit_flow_runs`` and submit only the runs it
returns, and ``--type process`` must still resolve to torca's class.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from pathlib import Path
from typing import Any

import anyio
import pytest
from prefect.client.schemas.objects import FlowRun
from prefect.client.schemas.responses import WorkerFlowRunResponse
from prefect.utilities.dispatch import lookup_type
from prefect.workers.base import BaseWorker

from torca import paths
from torca.host import slots as slots_mod
from torca.host import spread, watchkeeper, worker_child
from torca.host.load import LoadReading
from torca.host.load_gate import ENV_VAR, SETTLE_S, GateSettings, LoadGate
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
        self.draining = False

        async def scheduled(_self: BaseWorker) -> list[WorkerFlowRunResponse]:
            return list(self.waiting)

        def snapshot(me: str) -> tuple[list[spread.Peer], list[RunInfo]]:
            assert me == "host-a"
            if isinstance(self.snapshot, Exception):
                raise self.snapshot
            return self.snapshot

        monkeypatch.setattr(BaseWorker, "_get_scheduled_flow_runs", scheduled)
        monkeypatch.setattr(worker_child, "_shared_snapshot", snapshot)
        monkeypatch.setattr(worker_child, "_read_machines", lambda: None)
        monkeypatch.setattr(worker_child, "_monotonic", lambda: self.clock)
        monkeypatch.setattr(worker_child, "_draining", lambda: self.draining)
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


# ------------------------------------------------------------------------- load gate (LOAD-GATE)


class _Sampler:
    def __init__(self) -> None:
        self.reading = LoadReading(cpu_pct=10.0, mem_pct=20.0)

    def sample(self) -> LoadReading:
        return self.reading


def gated(monkeypatch: pytest.MonkeyPatch, *, peers: bool = True) -> tuple[Harness, _Sampler]:
    h = Harness(monkeypatch)
    if not peers:
        h.snapshot = ([], [])
    sampler = _Sampler()
    h.worker._torca_gate = LoadGate(
        GateSettings(70.0, 60.0),
        sampler=sampler,  # type: ignore[arg-type]
        clock=lambda: h.clock,
    )
    return h, sampler


def test_a_busy_worker_takes_nothing_and_asks_no_one(monkeypatch: pytest.MonkeyPatch) -> None:
    h, sampler = gated(monkeypatch)
    h.waiting = responses(8)
    assert h.poll() == ["run-0", "run-2"]  # two runs of this worker are going
    h.waiting = [r for r in h.waiting if r.flow_run.name not in {"run-0", "run-2"}]
    sampler.reading = LoadReading(cpu_pct=90.0, mem_pct=20.0)
    h.snapshot = AssertionError("no share is worked out while busy")
    h.clock += SETTLE_S
    assert h.poll() == []
    h.clock += 100  # overdue for long: still left in the queue
    assert h.poll() == []


def test_a_busy_idle_worker_takes_one(monkeypatch: pytest.MonkeyPatch) -> None:
    h, sampler = gated(monkeypatch, peers=False)
    sampler.reading = LoadReading(cpu_pct=20.0, mem_pct=95.0)
    h.waiting = responses(4)
    assert h.poll() == ["run-0"]
    h.clock += 10
    assert h.poll() == ["run-0"]  # it now runs one: no more


def test_runs_start_a_step_at_a_time(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = gated(monkeypatch, peers=False)
    h.waiting = responses(6)
    assert h.poll() == ["run-0", "run-1"]
    h.waiting = h.waiting[2:]
    h.clock += 10
    assert h.poll() == []
    h.clock += SETTLE_S
    assert h.poll() == ["run-2", "run-3"]


def test_the_step_binds_the_share_too(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = gated(monkeypatch)
    h.waiting = responses(8)
    assert h.poll() == ["run-0", "run-2"]


def test_free_again_below_the_lower_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    h, sampler = gated(monkeypatch, peers=False)
    h.waiting = responses(5)
    assert h.poll() == ["run-0", "run-1"]
    h.waiting = h.waiting[2:]
    h.clock += SETTLE_S
    sampler.reading = LoadReading(cpu_pct=75.0, mem_pct=20.0)
    assert h.poll() == []
    sampler.reading = LoadReading(cpu_pct=65.0, mem_pct=20.0)
    assert h.poll() == []
    sampler.reading = LoadReading(cpu_pct=50.0, mem_pct=20.0)
    assert h.poll() == ["run-2", "run-3"]


def test_a_failing_gate_takes_work_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = gated(monkeypatch, peers=False)

    def boom(running: int) -> int:
        raise RuntimeError("broken")

    monkeypatch.setattr(h.worker._torca_gate, "allowance", boom)
    h.waiting = responses(5)
    assert len(h.poll()) == 5


def test_a_failing_share_still_keeps_to_the_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = gated(monkeypatch)
    h.snapshot = PrefectUnavailable("down")
    h.waiting = responses(5)
    assert h.poll() == ["run-0", "run-1"]


def test_gate_settings_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_VAR, GateSettings(80.0, 50.0).to_env())
    g = worker_child._make_gate()
    assert g is not None
    assert g.settings == GateSettings(80.0, 50.0)
    monkeypatch.setenv(ENV_VAR, "garbage")
    assert worker_child._make_gate() is None
    monkeypatch.delenv(ENV_VAR)
    assert worker_child._make_gate() is None


# ------------------------------------------------------------------------ slots (SLOTS-AUTO)


class _Slots:
    """Stands in for :class:`torca.host.slots.Slots`: a number set by the test."""

    def __init__(self, value: int | Exception, limit: int = 8) -> None:
        self.value = value
        self.limit = limit
        self.held: list[int] = []

    def update(self, now: float, held: int = 0) -> int:
        self.held.append(held)
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def sloted(
    monkeypatch: pytest.MonkeyPatch, value: int | Exception, *, peers: bool = False
) -> tuple[Harness, _Slots]:
    h = Harness(monkeypatch)
    if not peers:
        h.snapshot = ([], [])
    slots = _Slots(value)
    h.worker._torca_slots = slots  # type: ignore[assignment]
    return h, slots


def test_effective_slots_bind_below_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    h, slots = sloted(monkeypatch, 3)
    h.waiting = responses(6)
    assert h.poll() == ["run-0", "run-1", "run-2"]
    h.waiting = h.waiting[3:]
    h.clock += 10
    assert h.poll() == []
    assert slots.held == [0, 3]
    slots.value = 5  # the number rose: two more
    h.clock += 10
    assert h.poll() == ["run-3", "run-4"]


def test_a_number_below_the_running_jobs_stops_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    h, slots = sloted(monkeypatch, 4)
    h.waiting = responses(6)
    assert len(h.poll()) == 4
    assert len(h.held) == 4
    slots.value = 1
    h.waiting = h.waiting[4:]
    h.clock += 10
    assert h.poll() == []  # nothing new, and every running run still holds its slot
    assert len(h.held) == 4
    assert h.worker.limiter.borrowed_tokens == 4


def test_the_limit_is_never_exceeded(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = sloted(monkeypatch, 50)
    h.waiting = responses(12)
    assert len(h.poll()) == 8


def test_effective_slots_bind_the_share(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = sloted(monkeypatch, 2, peers=True)
    h.waiting = responses(8)
    assert h.poll() == ["run-0", "run-2"]


def test_effective_slots_bind_the_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = sloted(monkeypatch, 3, peers=True)
    h.snapshot = PrefectUnavailable("down")
    h.waiting = responses(5)
    assert h.poll() == ["run-0", "run-1", "run-2"]


def test_failing_slots_take_work_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    h, _ = sloted(monkeypatch, RuntimeError("broken"))
    h.waiting = responses(5)
    assert len(h.poll()) == 5


def test_fixed_slots_behave_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(slots_mod.ENV_VAR, raising=False)
    h = Harness(monkeypatch)
    assert h.worker._torca_slots is None
    h.snapshot = ([], [])
    h.waiting = responses(10)
    assert len(h.poll()) == 8


def test_slot_settings_come_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = slots_mod.Settings(6, 4.0, str(tmp_path), str(tmp_path))
    monkeypatch.setenv(slots_mod.ENV_VAR, settings.to_env())
    s = worker_child._make_slots(None)
    assert s is not None
    assert s.limit == 6
    monkeypatch.setenv(slots_mod.ENV_VAR, "garbage")
    assert worker_child._make_slots(None) is None


# ---------------------------------------------------------------------------------------- drain


def test_a_draining_worker_takes_nothing_until_undrain(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.draining = True
    h.waiting = responses(3)
    assert h.poll() == []
    h.clock += 3600  # overdue runs, which any worker takes otherwise, stay as well
    assert h.poll() == []
    h.draining = False
    assert h.poll() == ["run-0", "run-1", "run-2"]


def test_a_draining_worker_passes_on_what_it_took_before(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch)
    h.snapshot = ([], [])
    h.waiting = responses(1)
    assert h.poll() == ["run-0"]
    h.draining = True
    h.waiting += responses(2)
    assert h.poll() == ["run-0"]


@pytest.mark.parametrize("case", ["no peers", "no limit", "snapshot fails", "slots fail", "idle"])
def test_drain_holds_on_every_path(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    if case == "idle":  # a busy worker with no job still takes one; a draining one does not
        h, sampler = gated(monkeypatch)
        sampler.reading = LoadReading(cpu_pct=99.0, mem_pct=20.0)
    else:
        h = Harness(monkeypatch, limit=None if case == "no limit" else 8)
    if case == "no peers":
        h.snapshot = ([], [])
    if case == "snapshot fails":
        h.snapshot = PrefectUnavailable("down")
    if case == "slots fail":
        h.worker._torca_slots = _Slots(RuntimeError("boom"))  # type: ignore[assignment]
    h.waiting = responses(4)
    h.draining = True
    assert h.poll() == []


def test_draining_is_the_file_that_torca_worker_drain_writes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(paths, "state_dir", lambda: tmp_path)
    assert not worker_child._draining()
    (tmp_path / watchkeeper.DRAIN_FILE).write_text("by a at b")
    assert worker_child._draining()


def test_the_watchkeepers_hold_file_also_stops_taking_work(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(paths, "state_dir", lambda: tmp_path)
    assert not worker_child._draining()
    (tmp_path / paths.HOLD_FILE).write_text("a hard host check fails\n")
    assert worker_child._draining()


# ------------------------------------------------------------------------- pause (HOST-PAUSE-SAFE)


@pytest.mark.parametrize(
    "why",
    ["paused (host:host-a): manual", "disk_free: 1.0 GB free, need 20"],
    ids=["pause", "disk"],
)
def test_a_held_host_takes_no_new_run_while_a_job_runs_and_takes_them_after(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, why: str
) -> None:
    real = worker_child._draining
    h = Harness(monkeypatch)
    monkeypatch.setattr(worker_child, "_draining", real)  # the files, not the harness flag
    monkeypatch.setattr(paths, "state_dir", lambda: tmp_path)
    h.snapshot = ([], [])
    runs = responses(3)
    h.waiting = runs[:1]
    assert h.poll() == ["run-0"]  # one job runs

    # The Watchkeeper holds the host (a host pause or a failed disk check): two runs wait.
    (tmp_path / paths.HOLD_FILE).write_text(why + "\n")
    h.waiting = runs[1:]
    for _ in range(3):
        h.clock += 10
        assert h.poll() == []  # neither, however long they wait
    assert len(h.held) == 1

    # Resumed: the next check removes the file and the next poll takes both, no restart.
    (tmp_path / paths.HOLD_FILE).unlink()
    h.clock += 10
    assert h.poll() == ["run-1", "run-2"]


def test_an_unreadable_hold_file_takes_work(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def broken() -> Path:
        raise PermissionError("no access")

    monkeypatch.setattr(paths, "state_dir", broken)
    assert not worker_child._draining()
