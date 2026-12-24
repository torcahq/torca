"""An in-memory double of :mod:`torca.prefect_io` for unit tests (SPEC §12.1).

:class:`FakePrefectIO` has the same public functions as ``torca.prefect_io`` (with the same
signatures, checked by ``tests/unit/test_fake_prefect_io.py``) and the same idempotency-key
semantics: a key is used up once a run exists, whatever its state, and is unique per flow (the part
of the deployment name before ``/``). Pass an instance wherever ``torca.prefect_io`` itself is
passed as a dependency.

Extras for tests: :meth:`FakePrefectIO.add_deployment`, :meth:`FakePrefectIO.set_worker`,
:attr:`FakePrefectIO.unavailable` (every call raises ``PrefectUnavailable``) and
:meth:`FakePrefectIO.inside_run` (the ``*_self`` functions act on that run).

It imports no Prefect code.
"""

from __future__ import annotations

import contextlib
import json
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

from torca import prefect_io as _io
from torca.contracts.hostreport import HostReport, fit_host_report, host_variable_name
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.prefect_io import (
    JsonValue,
    LogLine,
    RunInfo,
    StateInfo,
    StateType,
    TerminalState,
    WorkerInfo,
)

__all__ = ["FakePrefectIO", "FakeRun"]


@dataclass
class FakeRun:
    """A flow run held by the double."""

    id: str
    deployment: str
    name: str
    tags: list[str]
    idempotency_key: str | None
    work_queue_name: str | None
    parameters: dict[str, JsonValue]
    expected_start_time: datetime
    history: list[StateInfo] = field(default_factory=list)

    @property
    def state(self) -> StateInfo:
        return self.history[-1]

    def info(self) -> RunInfo:
        return RunInfo(
            id=self.id,
            name=self.name,
            state=self.state,
            tags=tuple(self.tags),
            idempotency_key=self.idempotency_key,
            work_queue_name=self.work_queue_name,
            deployment_id=self.deployment,
            parameters=dict(self.parameters),
            expected_start_time=self.expected_start_time,
            start_time=next(
                (s.timestamp for s in self.history if s.type is StateType.RUNNING), None
            ),
            run_count=sum(1 for s in self.history if s.type is StateType.RUNNING),
        )


class FakePrefectIO:
    """In-memory Prefect: runs, variables and workers in dictionaries."""

    # The plain names of torca.prefect_io, so code can use either object the same way.
    JOB_DEPLOYMENT = _io.JOB_DEPLOYMENT
    REPORT_DEPLOYMENT = _io.REPORT_DEPLOYMENT
    PAUSES_VARIABLE = _io.PAUSES_VARIABLE
    HOST_REPORT_PREFIX = _io.HOST_REPORT_PREFIX
    VARIABLE_MAX_BYTES = _io.VARIABLE_MAX_BYTES
    LOG_OVERLAP = _io.LOG_OVERLAP
    FENCING_TIMEOUT_S = _io.FENCING_TIMEOUT_S
    OUTCOME_PREFECT_STATE = _io.OUTCOME_PREFECT_STATE
    PrefectError = _io.PrefectError
    PrefectUnavailable = _io.PrefectUnavailable
    RunNotFound = _io.RunNotFound
    DeclineUnsupported = _io.DeclineUnsupported
    PauseStoreMissing = _io.PauseStoreMissing
    VariableTooLarge = _io.VariableTooLarge

    queue_for = staticmethod(_io.queue_for)
    parse_queue = staticmethod(_io.parse_queue)
    outcome_for_run = staticmethod(_io.outcome_for_run)
    torca_cancel_message = staticmethod(_io.torca_cancel_message)
    torca_cancel_requested = staticmethod(_io.torca_cancel_requested)
    TORCA_CANCEL_MARK = _io.TORCA_CANCEL_MARK

    def __init__(
        self,
        *,
        installation: str | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.installation = installation
        self.clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self.runs: dict[str, FakeRun] = {}
        self.deployments: set[str] = {_io.JOB_DEPLOYMENT, _io.REPORT_DEPLOYMENT}
        self.variables: dict[str, JsonValue] = {}
        self.logs: dict[str, list[LogLine]] = {}
        self.workers: dict[str, dict[str, WorkerInfo]] = {}
        self.unavailable = False
        self._keys: dict[tuple[str, str], str] = {}
        self._current_run: str | None = None
        self._lock = threading.RLock()

    # ----------------------------------------------------------------------- test controls

    def add_deployment(self, name: str) -> None:
        """Make ``<flow>/<deployment>`` exist (job and report deployments exist from the start)."""
        self.deployments.add(name)

    def set_worker(
        self,
        pool: str,
        name: str,
        last_heartbeat_time: datetime | None,
        status: str = "ONLINE",
        heartbeat_interval_seconds: int | None = 30,
    ) -> None:
        """Add or replace a worker of ``pool``."""
        self.workers.setdefault(pool, {})[name] = WorkerInfo(
            name=name,
            status=status,
            last_heartbeat_time=last_heartbeat_time,
            heartbeat_interval_seconds=heartbeat_interval_seconds,
        )

    @contextlib.contextmanager
    def inside_run(self, run_id: str) -> Iterator[None]:
        """Act as the flow-run process of ``run_id`` (for ``add_tags_self`` and friends)."""
        previous, self._current_run = self._current_run, run_id
        try:
            yield
        finally:
            self._current_run = previous

    def run_by_key(self, idempotency_key: str, flow: str = "job") -> FakeRun | None:
        """The run created with ``idempotency_key`` for ``flow``, if any."""
        run_id = self._keys.get((flow, idempotency_key))
        return self.runs[run_id] if run_id is not None else None

    # ---------------------------------------------------------------------------- internals

    def _check(self) -> None:
        if self.unavailable:
            raise _io.PrefectUnavailable("fake Prefect API is unavailable")

    def _run(self, run_id: str) -> FakeRun:
        run = self.runs.get(str(run_id))
        if run is None:
            raise _io.RunNotFound(f"no flow run {run_id!r}")
        return run

    def _state(
        self, kind: StateType, name: str | None = None, message: str | None = None
    ) -> StateInfo:
        return StateInfo(
            type=kind, name=name or kind.value.title(), message=message, timestamp=self.clock()
        )

    def _create(
        self,
        deployment: str,
        *,
        parameters: dict[str, JsonValue],
        idempotency_key: str | None,
        name: str | None,
        tags: list[str],
        work_queue_name: str | None,
        scheduled_time: datetime | None,
    ) -> RunInfo:
        self._check()
        with self._lock:
            if deployment not in self.deployments:
                raise _io.PrefectError(f"deployment {deployment!r} does not exist")
            flow = deployment.split("/", 1)[0]
            if idempotency_key is not None:
                existing = self._keys.get((flow, idempotency_key))
                if existing is not None:
                    return self.runs[existing].info()
            run_id = str(uuid.uuid4())
            start = scheduled_time or self.clock()
            scheduled = self._state(StateType.SCHEDULED)
            run = FakeRun(
                id=run_id,
                deployment=deployment,
                name=name or f"fake-{run_id[:8]}",
                tags=list(tags),
                idempotency_key=idempotency_key,
                work_queue_name=work_queue_name,
                parameters=parameters,
                expected_start_time=start,
                history=[scheduled],
            )
            self.runs[run_id] = run
            if idempotency_key is not None:
                self._keys[(flow, idempotency_key)] = run_id
            return run.info()

    # ------------------------------------------------------------------------- job runs

    def submit_job(
        self,
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo:
        return self._create(
            _io.JOB_DEPLOYMENT,
            parameters={"spec": spec.model_dump(mode="json", by_alias=True)},
            idempotency_key=spec.job_key,
            name=_io.job_run_name(spec),
            tags=_io.job_tags(spec, queue, machines=machines),
            work_queue_name=_io.queue_for(spec.route, spec.runner.name),
            scheduled_time=scheduled_time,
        )

    def submit_report(self, result: JobResult) -> RunInfo:
        return self._create(
            _io.REPORT_DEPLOYMENT,
            parameters={"result": result.model_dump(mode="json", by_alias=True)},
            idempotency_key=_io.report_key(result.job_key),
            name=_io.report_key(result.job_key),
            tags=_io.report_tags(result),
            work_queue_name=None,
            scheduled_time=None,
        )

    def trigger(
        self, deployment: str, parameters: Mapping[str, JsonValue] | None = None
    ) -> RunInfo:
        return self._create(
            deployment,
            parameters=dict(parameters or {}),
            idempotency_key=None,
            name=None,
            tags=["torca"],
            work_queue_name=None,
            scheduled_time=None,
        )

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = 200,
        newest_first: bool = False,
        queues: Iterable[str] | None = None,
    ) -> list[RunInfo]:
        self._check()
        names = None if queues is None else set(queues)
        wanted = set(tags)
        kinds = None if states is None else set(states)
        found = [
            r
            for r in self.runs.values()
            if wanted <= set(r.tags)
            and (kinds is None or r.state.type in kinds)
            and (names is None or r.work_queue_name in names)
        ]
        found.sort(key=lambda r: r.expected_start_time, reverse=newest_first)
        return [r.info() for r in found[:limit]]

    def find_job_run(self, job_key: str) -> RunInfo | None:
        self._check()
        with self._lock:
            run_id = self._keys.get((_io.JOB_DEPLOYMENT.split("/", 1)[0], job_key))
            return None if run_id is None else self.runs[run_id].info()

    def get_run(self, run_id: str) -> RunInfo:
        self._check()
        return self._run(run_id).info()

    def get_run_state(
        self, run_id: str, *, timeout_s: float = _io.FENCING_TIMEOUT_S
    ) -> StateInfo | None:
        self._check()
        return self._run(run_id).state

    def get_run_history(self, run_id: str) -> list[StateInfo]:
        self._check()
        return list(self._run(run_id).history)

    def read_run_logs(
        self, run_id: str, offset: int = 0, limit: int | None = None
    ) -> list[LogLine]:
        if offset < 0 or (limit is not None and limit < 0):
            raise ValueError("offset and limit must not be negative")
        lines = self._sorted_logs(run_id)[offset:]
        return lines if limit is None else lines[:limit]

    def read_run_log_tail(self, run_id: str, lines: int) -> list[LogLine]:
        if lines < 0:
            raise ValueError("lines must not be negative")
        return self._sorted_logs(run_id)[-lines:] if lines else []

    def _sorted_logs(self, run_id: str) -> list[LogLine]:
        # Like Prefect: by time; lines with the same time keep the order they arrived in.
        self._check()
        self._run(run_id)
        return sorted(self.logs.get(str(run_id), []), key=lambda line: line.timestamp)

    def set_run_state(
        self,
        run_id: str,
        state: StateType | TerminalState | StateInfo,
        force: bool = False,
        *,
        message: str | None = None,
    ) -> bool:
        self._check()
        if self._current_run is not None and self._current_run == str(run_id):
            raise ValueError("a flow ends its own run by returning a state, not with set_run_state")
        with self._lock:
            run = self._run(run_id)
            if not force and run.state.type.is_final:
                return False
            if isinstance(state, StateType):
                new = self._state(state, message=message)
            else:
                msg = message if message is not None else getattr(state, "message", None)
                new = self._state(state.type, state.name, msg)
            run.history.append(new)
            return True

    def cancel_run(self, run_id: str, message: str = "cancelled by torca") -> bool:
        self._check()
        message = _io.torca_cancel_message(message)
        with self._lock:
            run = self._run(run_id)
            current = run.state.type
            if current.is_final or current is StateType.CANCELLING:
                return current is StateType.CANCELLING
            if current in (StateType.SCHEDULED, StateType.PAUSED):
                run.history.append(self._state(StateType.CANCELLED, message=message))
            else:
                run.history.append(self._state(StateType.CANCELLING, message=message))
            return True

    # -------------------------------------------------------------------- calls from a flow

    def reschedule_self(self, delay_s: float) -> None:
        _io.reschedule_self(delay_s)

    def add_tags_self(self, tags: Iterable[str]) -> list[str]:
        if self._current_run is None:
            raise RuntimeError("add_tags_self() must be called inside a flow run")
        self._check()
        with self._lock:
            run = self._run(self._current_run)
            run.tags = sorted({*run.tags, *tags})
            return list(run.tags)

    # ---------------------------------------------------------------------------- variables

    def read_variable(self, name: str) -> JsonValue:
        self._check()
        value = self.variables.get(name)
        return None if value is None else json.loads(json.dumps(value))

    def write_variable(self, name: str, value: object) -> None:
        _io.check_variable(name, value)
        self._check()
        self.variables[name] = json.loads(json.dumps(value))

    def delete_variable(self, name: str) -> bool:
        self._check()
        return self.variables.pop(name, None) is not None

    def read_pauses(self) -> PausesEnvelope:
        value = self.read_variable(_io.PAUSES_VARIABLE)
        if value is None:
            if self.installation is None:
                raise _io.PauseStoreMissing(f"{_io.PAUSES_VARIABLE} does not exist")
            return PausesEnvelope(installation=self.installation)
        return PausesEnvelope.model_validate(value)

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope:
        with self._lock:
            new = fn(self.read_pauses())
            self.write_variable(_io.PAUSES_VARIABLE, new.model_dump(mode="json", by_alias=True))
            return new

    def publish_host_report(self, report: HostReport) -> HostReport:
        fitted = fit_host_report(report, _io.VARIABLE_MAX_BYTES)
        self.write_variable(host_variable_name(fitted.host), json.loads(fitted.compact_json()))
        return fitted

    def read_host_reports(self) -> dict[str, HostReport]:
        self._check()
        reports: dict[str, HostReport] = {}
        for name, value in self.variables.items():
            if not name.startswith(_io.HOST_REPORT_PREFIX):
                continue
            with contextlib.suppress(ValueError, TypeError):
                report = HostReport.model_validate(value)
                reports[report.host] = report
        return reports

    # ------------------------------------------------------------------------------ workers

    def list_workers(self, pool: str) -> list[WorkerInfo]:
        self._check()
        if pool not in self.workers:
            raise _io.PrefectError(f"work pool {pool!r} does not exist")
        return [replace(w) for w in self.workers[pool].values()]

    def delete_worker(self, pool: str, name: str) -> bool:
        self._check()
        return self.workers.get(pool, {}).pop(name, None) is not None
