"""Every call torca makes to the Prefect API (SPEC §8), with the M0 fallbacks applied.

This is the only module that imports ``prefect.client``. Version drift is fixed here and caught by
``tests/integration/test_prefect_contract.py``; ``docs/prefect-notes.md`` says what each call
relies on. :mod:`torca_testing.fake_prefect_io` is an in-memory double with the same functions.

**Isolation (SPEC §8, R23).** A process calls :func:`configure` once with the API URL and torca's
own ``PREFECT_HOME``. Every inherited ``PREFECT_*`` variable is then removed from the process
environment (``PREFECT_PROFILE`` included), torca's settings are set, and Prefect's global settings
are reloaded from them, so neither the user's ``~/.prefect/profiles.toml`` nor a stray
``PREFECT_API_URL`` is ever used. Each call also builds its client with the explicit API URL and no
API key or auth string from the environment. A child process gets the same settings from
:func:`isolated_env`; a flow-run process (started by a worker that got that environment) finds them
in ``TORCA_PREFECT_API_URL`` and ``TORCA_PREFECT_HOME`` and uses them on first use, leaving its
environment as the worker set it.

**Errors.** A call that cannot reach the API within its budget (``timeout_s`` of
:func:`configure`, 60 s for :func:`get_run_state`) raises :class:`PrefectUnavailable`. Transient
failures (connection errors, timeouts, HTTP 408, 429 and 5xx) are retried inside the budget;
Prefect's own client retries are switched off, so the budget holds.

All functions are synchronous. Prefect is imported lazily, so importing this module is cheap and
its plain types can be shared with the double.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast  # noqa: TID251 - existing cast; remove with the type it narrows
from urllib.parse import quote

from torca import paths
from torca.contracts.base import CONTRACT_MAJOR, ContractSizeError
from torca.contracts.hostreport import (
    HOSTREPORT_MAX_BYTES,
    HostReport,
    fit_host_report,
    host_variable_name,
)
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.control import PrefectUnavailable as _ControlPrefectUnavailable
from torca.model import Outcome

if TYPE_CHECKING:
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.client.schemas.objects import FlowRun, WorkQueue
    from prefect.client.schemas.objects import State as PrefectStateObject

    from torca.config.schema import TorcaConfig

__all__ = [
    "API_URL_VAR",
    "DEFAULT_TIMEOUT_S",
    "FENCING_TIMEOUT_S",
    "HOME_VAR",
    "HOST_REPORT_PREFIX",
    "HOST_TAG_PREFIX",
    "INSTALL_VARIABLE",
    "INTAKE_DEPLOYMENT",
    "JOB_DEPLOYMENT",
    "JOB_ENTRYPOINT",
    "KEY_TAG_PREFIX",
    "LOG_OVERLAP",
    "MIN_WORKER_VERSION",
    "OUTCOME_PREFECT_STATE",
    "PAUSES_LOCK",
    "PAUSES_VARIABLE",
    "POOL",
    "POOL_TYPE",
    "QUEUE_TAG",
    "RECONCILE_DEPLOYMENT",
    "REPORT_DEPLOYMENT",
    "REPORT_TAG_PREFIX",
    "ROUTE_KEY",
    "SERVED_DEPLOYMENT_NAME",
    "TORCA_CANCEL_MARK",
    "VARIABLE_MAX_BYTES",
    "Change",
    "ChangeAction",
    "DeclineUnsupported",
    "JsonValue",
    "LogLine",
    "ObjectKind",
    "PauseStoreMissing",
    "PrefectAuthRefused",
    "PrefectError",
    "PrefectNotConfigured",
    "PrefectUnavailable",
    "RouteInfo",
    "RunInfo",
    "RunNotFound",
    "StateInfo",
    "StateType",
    "TerminalState",
    "VariableTooLarge",
    "WorkerInfo",
    "add_tags_self",
    "apply",
    "cancel_run",
    "configure",
    "delete_variable",
    "delete_worker",
    "find_job_run",
    "find_runs",
    "get_run",
    "get_run_history",
    "get_run_state",
    "isolated_env",
    "key_tag",
    "list_workers",
    "outcome_for_run",
    "parse_queue",
    "publish_host_report",
    "queue_for",
    "read_host_reports",
    "read_pauses",
    "read_routes",
    "read_run_log_tail",
    "read_run_logs",
    "read_variable",
    "report_key",
    "report_tag",
    "reschedule_self",
    "reset",
    "set_run_state",
    "submit_job",
    "submit_report",
    "torca_cancel_message",
    "torca_cancel_requested",
    "trigger",
    "update_pauses",
    "write_variable",
]

# ------------------------------------------------------------------------------------- constants

POOL = "torca"
"""Default name of the work pool (``[prefect] pool``)."""

POOL_TYPE = "process"
"""Type of the work pool: no containers, and part of open-source Prefect (SPEC §8.1)."""

JOB_DEPLOYMENT = "job/pool"
"""The job deployment on the pool (flow ``job``, deployment ``pool``; V1)."""

JOB_ENTRYPOINT = "torca.flows.job:job"
"""Module entrypoint of the job deployment: workers import the flow from the installed package,
with no pull steps (V1 confirmed, so no shim directory)."""

SERVED_DEPLOYMENT_NAME = "bridge"
"""Deployment name of the control flows ``torca bridge run`` serves with ``prefect.serve()`` (O5).
They are not on the pool and need no worker."""

INTAKE_DEPLOYMENT = f"intake/{SERVED_DEPLOYMENT_NAME}"
"""The served intake deployment (one dispatcher pass, SPEC §8.4)."""

REPORT_DEPLOYMENT = f"report/{SERVED_DEPLOYMENT_NAME}"
"""The served report deployment (one run per finished job)."""

RECONCILE_DEPLOYMENT = f"reconcile/{SERVED_DEPLOYMENT_NAME}"
"""The served reconcile deployment."""

INSTALL_VARIABLE = "torca_install"
"""The Prefect variable that describes the installation to workers (``worker join``)."""

MIN_WORKER_VERSION = "0.0.0"
"""Oldest torca version a worker may run with this Bridge (published in ``torca_install``).

Any Release 1 build qualifies, including untagged source builds (``0.0.1.devN`` before the first
tag). This is the floor: ``bridge apply`` publishes :func:`torca.compat.required_worker_version`,
which raises it for the features the configuration uses. Raise the floor itself only for a change
that every installation depends on; add a feature to :mod:`torca.compat` otherwise."""

ROUTE_KEY = "torca_route"
"""Key of a route queue's description JSON: ``{"torca_route": {"requires": [...]}}``."""

PAUSES_VARIABLE = "torca_pauses"
"""The Prefect variable that holds the ``torca.pauses/1`` envelope (SPEC §4.8)."""

PAUSES_LOCK = "pauses.lock"
"""The lock file in the state folder that serialises :func:`update_pauses` on the Bridge."""

HOST_REPORT_PREFIX = "torca_host_"
"""Prefix of the host report variables (``torca_host_<name>``)."""

VARIABLE_MAX_BYTES = HOSTREPORT_MAX_BYTES
"""Largest variable value, in bytes of compact JSON (Prefect 3.9, V6)."""

DEFAULT_TIMEOUT_S = 30.0
"""Default budget of one call, retries included."""

FENCING_TIMEOUT_S = 60.0
"""Budget of :func:`get_run_state` (SPEC §9.2 fencing check)."""

API_URL_VAR = "TORCA_PREFECT_API_URL"
HOME_VAR = "TORCA_PREFECT_HOME"
API_KEY_VAR = "PREFECT_API_KEY"
"""The host's gateway token (``host.toml [bridge] token``); Prefect sends it as a bearer token."""

type JsonValue = dict[str, JsonValue] | list[JsonValue] | str | int | float | bool | None
"""A JSON value, as stored in a Prefect variable."""

_VARIABLE_NAME = re.compile(r"[a-z0-9_-]+")
_RETRY_STATUS = frozenset({408, 429, 500, 502, 503, 504})
_MAX_BACKOFF_S = 5.0
_FIND_LIMIT = 200
_LOG_PAGE = 200


# ---------------------------------------------------------------------------------------- errors


class PrefectError(Exception):
    """The Prefect API refused a call, or answered with something torca cannot use."""


class PrefectUnavailable(PrefectError, _ControlPrefectUnavailable):
    """The Prefect API could not be reached within the call's budget.

    Also a :class:`torca.control.PrefectUnavailable`, so the CLI exits with code 3 for it.
    """


class PrefectAuthRefused(PrefectError):
    """The API answered 401: the gateway refuses this host's token (revoked, or not the one it
    issued). Not transient: calling again with the same token gets the same answer."""


class PrefectNotConfigured(PrefectError):
    """No API URL is configured: call :func:`configure`, or start the process with
    :func:`isolated_env`."""


class RunNotFound(PrefectError, LookupError):
    """No flow run has this id."""


class DeclineUnsupported(PrefectError):
    """A flow cannot reschedule its own run (V4 failed for ``set_flow_run_state``).

    End the run by returning ``Cancelled(name="Declined")`` instead (SPEC §8.5).
    """


class PauseStoreMissing(PrefectError, LookupError):
    """``torca_pauses`` does not exist and no installation id was configured to create it."""


class VariableTooLarge(ContractSizeError):
    """A variable value is larger than :data:`VARIABLE_MAX_BYTES` of compact JSON (V6)."""


# ----------------------------------------------------------------------------------- plain types


class StateType(StrEnum):
    """Prefect's state types, as torca reads them."""

    SCHEDULED = "SCHEDULED"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    CRASHED = "CRASHED"
    PAUSED = "PAUSED"
    CANCELLING = "CANCELLING"

    @property
    def is_final(self) -> bool:
        return self in _FINAL


_FINAL = frozenset({StateType.COMPLETED, StateType.FAILED, StateType.CANCELLED, StateType.CRASHED})
# Runs no worker has picked up: cancelled at once. A Pending run may already have a process.
_NOT_PICKED_UP = frozenset({StateType.SCHEDULED, StateType.PAUSED})


@dataclass(frozen=True, slots=True)
class StateInfo:
    """One state of a flow run."""

    type: StateType
    name: str
    message: str | None = None
    timestamp: datetime | None = None


@dataclass(frozen=True, slots=True)
class RunInfo:
    """A flow run as torca sees it."""

    id: str
    name: str
    state: StateInfo | None
    tags: tuple[str, ...] = ()
    idempotency_key: str | None = None
    work_queue_name: str | None = None
    deployment_id: str | None = None
    parameters: Mapping[str, Any] = field(default_factory=dict)
    expected_start_time: datetime | None = None
    start_time: datetime | None = None
    """When the run really started (Prefect's ``start_time``); ``None`` while it has not."""
    run_count: int = 0


@dataclass(frozen=True, slots=True)
class LogLine:
    """One log record of a flow run. ``level`` is a :mod:`logging` level number."""

    timestamp: datetime
    level: int
    message: str


@dataclass(frozen=True, slots=True)
class WorkerInfo:
    """A worker of a work pool. Liveness is ``last_heartbeat_time``, not ``status`` (V7)."""

    name: str
    status: str
    last_heartbeat_time: datetime | None
    heartbeat_interval_seconds: int | None = None


class ObjectKind(StrEnum):
    """The kinds of Prefect object :func:`apply` manages."""

    WORK_POOL = "work_pool"
    WORK_QUEUE = "work_queue"
    DEPLOYMENT = "deployment"
    VARIABLE = "variable"


class ChangeAction(StrEnum):
    """What :func:`apply` did, or would do with ``dry_run``, to one object."""

    CREATE = "create"
    UPDATE = "update"
    UNCHANGED = "unchanged"
    REMOVED = "removed"
    """A route queue whose route or runner is no longer configured. Reported, never deleted."""
    KEPT = "kept"
    """A bare ``<route>`` queue (Release 1) that still has Scheduled or Pending runs: old workers
    still take them. Retired by a later apply once it is empty."""
    RETIRE = "retire"
    """A bare ``<route>`` queue (Release 1) of a configured route with no Scheduled or Pending
    runs left: its ``torca_route`` description is cleared, so it is no longer a route queue.
    It is never deleted: a worker polling a missing queue silently takes no run at all."""


@dataclass(frozen=True, slots=True)
class Change:
    """One line of :func:`apply`'s report."""

    kind: ObjectKind
    name: str
    action: ChangeAction
    detail: str = ""


@dataclass(frozen=True, slots=True)
class RouteInfo:
    """A route as written to its work queues by :func:`apply`."""

    name: str
    requires: tuple[str, ...]
    priority: int | None = None
    queues: tuple[str, ...] = ()
    """The route's work queues in the pool (``<route>@<runner>``, and the bare ``<route>``
    while :func:`apply` keeps it)."""
    tools: tuple[str, ...] = ()
    """Commands the route's jobs need on the worker (``[routes.<r>] tools``)."""
    credentials: Mapping[str, str] = field(default_factory=dict)
    """Runner name → its ``credentials`` secret REFERENCE (never a value), for the runners of this
    route whose ``[runners.<name>]`` sets one; a runner on the machine's login is absent."""


class TerminalState(NamedTuple):
    """The Prefect state a job run ends in for one outcome (type and state name)."""

    type: StateType
    name: str


OUTCOME_PREFECT_STATE: Mapping[Outcome, TerminalState] = {
    Outcome.SUCCESS: TerminalState(StateType.COMPLETED, "Completed"),
    Outcome.NO_CHANGES: TerminalState(StateType.COMPLETED, "NoChanges"),
    Outcome.TASK_FAILED: TerminalState(StateType.FAILED, "Failed"),
    Outcome.TIMEOUT: TerminalState(StateType.FAILED, "TimedOut"),
    Outcome.INFRA_FAILURE: TerminalState(StateType.CRASHED, "Crashed"),
    Outcome.QUOTA_EXHAUSTED: TerminalState(StateType.CANCELLED, "Deferred"),
    Outcome.AUTH_EXPIRED: TerminalState(StateType.CANCELLED, "Deferred"),
    Outcome.DECLINED: TerminalState(StateType.CANCELLED, "Declined"),
    Outcome.CANCELLED: TerminalState(StateType.CANCELLED, "Cancelled"),
}
"""SPEC §8.7: the terminal state a job run ends in for each outcome.

The job flow ends its run by **returning** a state of this type and name (V4), never with
``set_flow_run_state`` on its own run. ``infra_failure`` may also show up as ``Failed`` (an
exception the flow did not catch); the report carries the real outcome.
"""


TORCA_CANCEL_MARK = "[torca cancel]"
"""Start of the message of every ``Cancelling``/``Cancelled`` state :func:`cancel_run` sets: it
tells torca's own cancels (``torca ticket cancel``, a withdrawn ticket) from a ``Cancelling`` that
Prefect sets by itself, for example when a killed worker's flow-run process gets SIGTERM."""


def torca_cancel_message(message: str) -> str:
    """``message`` with :data:`TORCA_CANCEL_MARK` in front (once)."""
    if message.startswith(TORCA_CANCEL_MARK):
        return message
    return f"{TORCA_CANCEL_MARK} {message}"


def torca_cancel_requested(history: Sequence[StateInfo]) -> bool:
    """True if torca asked to cancel the run: a ``Cancelling`` or ``Cancelled`` state of
    ``history`` carries :data:`TORCA_CANCEL_MARK`."""
    return any(
        h.type in (StateType.CANCELLING, StateType.CANCELLED)
        and (h.message or "").startswith(TORCA_CANCEL_MARK)
        for h in history
    )


def outcome_for_run(state: StateInfo | None, history: Sequence[StateInfo] = ()) -> Outcome | None:
    """Read a job run's outcome from its Prefect state when there is no report (SPEC §8.7).

    ``None`` while the run is not final. The report's outcome always wins over this reading;
    ambiguous states read as the first matching row of :data:`OUTCOME_PREFECT_STATE`
    (``Cancelled``/``Deferred`` → ``quota_exhausted``, plain ``Failed`` → ``task_failed``).
    A run that went ``Cancelling`` → ``Crashed`` reads as ``cancelled`` (V16) only when torca asked
    for the cancel (:func:`torca_cancel_requested`): the flow-run process can be marked Crashed when
    it exits quickly after SIGTERM. A ``Cancelling`` torca did not set (Prefect's engine sets one
    when a worker's process group is killed) is not a cancel: that run is an ``infra_failure``.
    """
    if state is None or not state.type.is_final:
        return None
    if state.type is StateType.CRASHED:
        if torca_cancel_requested(history):
            return Outcome.CANCELLED
        return Outcome.INFRA_FAILURE
    for outcome, terminal in OUTCOME_PREFECT_STATE.items():
        if terminal == (state.type, state.name):
            return outcome
    return {
        StateType.COMPLETED: Outcome.SUCCESS,
        StateType.FAILED: Outcome.TASK_FAILED,
        StateType.CANCELLED: Outcome.CANCELLED,
    }[state.type]


QUEUE_RUNNER_SEP = "@"
"""Separates the route from the runner in a work queue name: ``<route>@<runner>``."""


def queue_for(route: str, runner_name: str) -> str:
    """The work queue of a route and runner: ``<route>@<runner>`` (docs/queues.md).

    Only workers that have ``runner_name`` poll it, so a job never reaches a machine without its
    runner. Release 1 used the bare ``<route>``; :func:`parse_queue` reads both.
    """
    if QUEUE_RUNNER_SEP in route:
        raise ValueError(f"route names cannot contain {QUEUE_RUNNER_SEP!r}: {route!r}")
    return f"{route}{QUEUE_RUNNER_SEP}{runner_name}"


def parse_queue(name: str) -> tuple[str, str | None]:
    """``(route, runner)`` of a work queue name; ``runner`` is ``None`` for a bare (Release 1)
    ``<route>`` queue."""
    route, sep, runner = name.partition(QUEUE_RUNNER_SEP)
    if not sep:
        return name, None
    return route, runner


def report_key(job_key: str) -> str:
    """Idempotency key of the report run of ``job_key``."""
    return f"report:{job_key}"


HOST_TAG_PREFIX = "torca-host:"
"""Prefix of the tag a job run adds to itself at start (V5); the host's orphan sweep finds its
runs by it."""


def host_tag(host: str) -> str:
    """The ``torca-host:<name>`` tag of a job run on ``host``."""
    return f"{HOST_TAG_PREFIX}{host}"


KEY_TAG_PREFIX = "torca-key:"
"""Prefix of the tag that carries a job run's key; only the job run has it, not its report run."""

REPORT_TAG_PREFIX = "torca-report:"
"""Prefix of the tag that carries a report run's job key."""


def key_tag(job_key: str) -> str:
    """The ``torca-key:<job_key>`` tag of the job run of ``job_key``."""
    return f"{KEY_TAG_PREFIX}{job_key}"


def report_tag(job_key: str) -> str:
    """The ``torca-report:<job_key>`` tag of the report run of ``job_key``."""
    return f"{REPORT_TAG_PREFIX}{job_key}"


QUEUE_TAG = "torca-queue:"
"""Tag prefix of a job run's ticket queue id (``docs/ticket-queues.md``)."""


def job_tags(spec: JobSpec, queue: str | None = None, *, machines: bool = False) -> list[str]:
    """Tags of a job run (SPEC §8.3 with the R31 cut: no tier tag), and ``torca-queue:<id>`` of
    the ticket queue it was started from, when known. ``machines``: the queue is bound to
    machines, so the run also gets ``torca-machines`` (QUEUES-MACHINES, :mod:`torca.machines`)."""
    tags = [
        "torca",
        f"torca-project:{spec.project}",
        f"torca-ticket:{spec.item.tracker}/{spec.item.id}",
        key_tag(spec.job_key),
        f"torca-runner:{spec.runner.name}",
        f"torca-route:{spec.route}",
    ]
    if queue:
        tags.append(f"{QUEUE_TAG}{queue}")
    if machines:
        tags.append("torca-machines")
    return tags


def job_run_name(spec: JobSpec) -> str:
    return f"{spec.project}:{spec.item.id}:r{spec.run}"


def report_tags(result: JobResult) -> list[str]:
    """Tags of a report run. Not ``torca-key:``, so that tag finds only the job run."""
    return ["torca", "torca-report", report_tag(result.job_key)]


def check_variable(name: str, value: object) -> str:
    """Check a variable name and value (V6) and return the value's compact JSON."""
    if not _VARIABLE_NAME.fullmatch(name):
        raise ValueError(f"variable name {name!r} may only hold a-z, 0-9, '_' and '-'")
    try:
        encoded = json.dumps(value, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"variable {name!r} needs a JSON value: {exc}") from exc
    size = len(encoded.encode("utf-8"))
    if size > VARIABLE_MAX_BYTES:
        raise VariableTooLarge(
            f"variable {name!r} is {size} bytes of compact JSON; the limit is {VARIABLE_MAX_BYTES}"
        )
    return encoded


# ------------------------------------------------------------------------------------- isolation


@dataclass(frozen=True, slots=True)
class _Target:
    api_url: str
    home: Path
    timeout_s: float
    state_dir: Path | None
    installation: str | None
    api_key: str | None = field(default=None, repr=False)


_target_cache: _Target | None = None
_saved_env: dict[str, str] | None = None


def isolated_env(
    api_url: str,
    home: Path | str,
    parent: Mapping[str, str] | None = None,
    *,
    api_key: str | None = None,
) -> dict[str, str]:
    """The environment of a torca process or a Prefect worker child (SPEC §8.5, R23).

    Every ``PREFECT_*`` variable of ``parent`` (default: ``os.environ``) is dropped, then
    ``PREFECT_API_URL``, ``PREFECT_HOME`` and ``PREFECT_PROFILES_PATH`` (a file in torca's home,
    never the user's) are set, together with ``TORCA_PREFECT_API_URL`` and ``TORCA_PREFECT_HOME``
    so that a flow-run process can configure :mod:`torca.prefect_io` by itself.

    With ``api_key`` (the host's gateway token), ``PREFECT_API_KEY`` is set (Prefect's HTTP client
    sends it as ``Authorization: Bearer``) and so is ``PREFECT_CLIENT_CUSTOM_HEADERS`` with the same
    header, because Prefect's events and logs websockets send only custom headers
    (``docs/gateway.md``). Both are ``PREFECT_*`` names, which no agent or verify command gets
    (:func:`torca.host.process.scrub_env`).
    """
    source = os.environ if parent is None else parent
    home_path = Path(home)
    env = {k: v for k, v in source.items() if not k.startswith("PREFECT_")}
    env.update(
        {
            "PREFECT_API_URL": api_url,
            "PREFECT_HOME": str(home_path),
            "PREFECT_PROFILES_PATH": str(home_path / "profiles.toml"),
            API_URL_VAR: api_url,
            HOME_VAR: str(home_path),
        }
    )
    if api_key:
        env[API_KEY_VAR] = api_key
        env["PREFECT_CLIENT_CUSTOM_HEADERS"] = json.dumps({"Authorization": f"Bearer {api_key}"})
    return env


def configure(
    api_url: str,
    home: Path | str,
    *,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    state_dir: Path | str | None = None,
    installation: str | None = None,
    api_key: str | None = None,
) -> None:
    """Point this process at torca's Prefect server, isolated from the user's own Prefect set-up.

    Removes every ``PREFECT_*`` variable from ``os.environ``, sets torca's own (see
    :func:`isolated_env`) and reloads Prefect's global settings from them. ``state_dir`` holds the
    pauses lock (default :func:`torca.paths.state_dir`); ``installation`` is used to create an empty
    pauses envelope when ``torca_pauses`` does not exist yet. ``api_key`` is the host's gateway
    token, sent on torca's own Prefect calls and set in the environment as :func:`isolated_env`
    does.
    """
    global _target_cache, _saved_env
    if timeout_s <= 0:
        raise ValueError("timeout_s must be positive")
    home_path = Path(home)
    home_path.mkdir(parents=True, exist_ok=True)
    if _saved_env is None:
        _saved_env = dict(os.environ)
    new_env = isolated_env(api_url, home_path, api_key=api_key)
    for key in [k for k in os.environ if k.startswith("PREFECT_") and k not in new_env]:
        del os.environ[key]
    os.environ.update(new_env)
    if state_dir is not None:  # flow-run children lock pauses in the same folder (paths.state_dir)
        os.environ[paths.STATE_DIR_VAR] = str(state_dir)
    _refresh_prefect_settings()
    _target_cache = _Target(
        api_url=api_url,
        home=home_path,
        timeout_s=timeout_s,
        state_dir=Path(state_dir) if state_dir is not None else None,
        installation=installation,
        api_key=api_key or None,
    )


def reset() -> None:
    """Forget the configuration and restore the environment :func:`configure` replaced."""
    global _target_cache, _saved_env
    _target_cache = None
    if _saved_env is not None:
        os.environ.clear()
        os.environ.update(_saved_env)
        _saved_env = None
        _refresh_prefect_settings()


def _refresh_prefect_settings() -> None:
    import prefect.context

    prefect.context.refresh_global_settings_context()


def _target() -> _Target:
    global _target_cache
    if _target_cache is None:
        api_url = os.environ.get(API_URL_VAR)
        home = os.environ.get(HOME_VAR)
        if not api_url or not home:
            raise PrefectNotConfigured(
                "torca.prefect_io is not configured: call configure(api_url, home) or start the "
                f"process with isolated_env() ({API_URL_VAR}, {HOME_VAR})"
            )
        # A process started with isolated_env() (a flow run): its environment is already torca's,
        # and the worker's runtime settings (PREFECT__FLOW_RUN_ID …) must stay.
        _target_cache = _Target(
            api_url=api_url,
            home=Path(home),
            timeout_s=DEFAULT_TIMEOUT_S,
            state_dir=None,
            installation=None,
            api_key=os.environ.get(API_KEY_VAR) or None,
        )
    return _target_cache


# ---------------------------------------------------------------------------------- client calls


@contextlib.contextmanager
def _client(target: _Target, timeout_s: float) -> Iterator[SyncPrefectClient]:
    import httpx
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.settings import (
        PREFECT_API_URL,
        PREFECT_CLIENT_MAX_RETRIES,
        PREFECT_HOME,
        temporary_settings,
    )

    updates: dict[Any, Any] = {
        PREFECT_API_URL: target.api_url,
        PREFECT_HOME: target.home,
        PREFECT_CLIENT_MAX_RETRIES: 0,
    }
    with temporary_settings(updates=updates):
        client = SyncPrefectClient(
            target.api_url,
            api_key=target.api_key,
            auth_string=None,
            httpx_settings={"timeout": httpx.Timeout(timeout_s)},
        )
        with client:
            yield client


def _transient(exc: BaseException) -> bool:
    import httpx

    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in _RETRY_STATUS
    return False


def _call[T](op: str, fn: Callable[[SyncPrefectClient], T], budget_s: float | None = None) -> T:
    """Run ``fn`` with a fresh client, retrying transient failures until the budget is spent."""
    import httpx
    from prefect.exceptions import ObjectNotFound

    target = _target()
    budget = target.timeout_s if budget_s is None else budget_s
    deadline = time.monotonic() + budget
    attempt = 0
    while True:
        remaining = deadline - time.monotonic()
        try:
            with _client(target, timeout_s=max(remaining, 0.1)) as client:
                return fn(client)
        except ObjectNotFound as exc:
            raise RunNotFound(f"{op}: not found") from exc
        except Exception as exc:
            if not _transient(exc):
                if isinstance(exc, httpx.HTTPStatusError):
                    status = exc.response.status_code
                    body = exc.response.text[:500]
                    refused = PrefectAuthRefused if status == 401 else PrefectError
                    raise refused(f"{op}: Prefect API answered {status}: {body}") from exc
                raise
            attempt += 1
            pause = min(0.25 * 2**attempt, _MAX_BACKOFF_S, deadline - time.monotonic())
            if pause <= 0:
                raise PrefectUnavailable(
                    f"{op}: Prefect API at {target.api_url} not reachable within {budget:g} s "
                    f"({type(exc).__name__}: {exc})"
                ) from exc
            time.sleep(pause)


def _uuid(run_id: str) -> uuid.UUID:
    try:
        return uuid.UUID(str(run_id))
    except ValueError as exc:
        raise RunNotFound(f"{run_id!r} is not a flow run id") from exc


def _state_info(state: PrefectStateObject | None) -> StateInfo | None:
    if state is None:
        return None
    return StateInfo(
        type=StateType(state.type.value),
        name=state.name or state.type.value.title(),
        message=state.message,
        timestamp=state.timestamp,
    )


def _run_info(run: FlowRun) -> RunInfo:
    return RunInfo(
        id=str(run.id),
        name=run.name,
        state=_state_info(run.state),
        tags=tuple(run.tags),
        idempotency_key=run.idempotency_key,
        work_queue_name=run.work_queue_name,
        deployment_id=str(run.deployment_id) if run.deployment_id else None,
        parameters=dict(run.parameters),
        expected_start_time=run.expected_start_time,
        start_time=run.start_time,
        run_count=run.run_count,
    )


def _prefect_state(
    state: StateType | TerminalState | StateInfo, message: str | None = None
) -> PrefectStateObject:
    from prefect.client.schemas.objects import State
    from prefect.client.schemas.objects import StateType as PrefectStateType

    if isinstance(state, StateType):
        kind, name = state, None
    else:
        kind, name = state.type, state.name
        if isinstance(state, StateInfo) and message is None:
            message = state.message
    return State(type=PrefectStateType(kind.value), name=name, message=message)


def _create_run(
    deployment: str,
    *,
    parameters: dict[str, Any],
    idempotency_key: str | None,
    name: str | None,
    tags: list[str],
    work_queue_name: str | None,
    scheduled_time: datetime | None,
    op: str,
) -> RunInfo:
    from prefect.states import Scheduled

    def create(client: SyncPrefectClient) -> RunInfo:
        dep = client.read_deployment_by_name(deployment)
        run = client.create_flow_run_from_deployment(
            dep.id,
            parameters=parameters,
            state=Scheduled(scheduled_time=scheduled_time) if scheduled_time else None,
            name=name,
            tags=tags,
            idempotency_key=idempotency_key,
            work_queue_name=work_queue_name,
        )
        return _run_info(run)

    try:
        return _call(op, create)
    except RunNotFound as exc:
        raise PrefectError(f"{op}: deployment {deployment!r} does not exist") from exc


# --------------------------------------------------------------------------------- job runs


def submit_job(
    spec: JobSpec,
    scheduled_time: datetime | None = None,
    *,
    queue: str | None = None,
    machines: bool = False,
) -> RunInfo:
    """Create the job run of ``spec`` (SPEC §8.3), or return the existing one for its key (V2).

    ``queue`` is the id of the ticket queue the job was started from (tag ``torca-queue:<id>``).

    The idempotency key is ``spec.job_key``; a repeated key returns the run that already exists,
    whatever its state, and the repeated call's parameters, queue, tags and name are ignored.
    """
    return _create_run(
        JOB_DEPLOYMENT,
        parameters={"spec": spec.model_dump(mode="json", by_alias=True)},
        idempotency_key=spec.job_key,
        name=job_run_name(spec),
        tags=job_tags(spec, queue, machines=machines),
        work_queue_name=queue_for(spec.route, spec.runner.name),
        scheduled_time=scheduled_time,
        op="submit_job",
    )


def find_job_run(job_key: str) -> RunInfo | None:
    """The run of the ``job`` flow whose idempotency key is ``job_key``, or None.

    The idempotency key is set when the run is created and cannot be changed afterwards, unlike
    tags, name and parameters; Prefect keeps it unique per flow, so there is at most one.
    """
    from prefect.client.schemas.filters import (
        FlowFilter,
        FlowFilterName,
        FlowRunFilter,
        FlowRunFilterIdempotencyKey,
    )

    flows = FlowFilter(name=FlowFilterName(any_=[JOB_DEPLOYMENT.split("/", 1)[0]]))
    runs = FlowRunFilter(idempotency_key=FlowRunFilterIdempotencyKey(any_=[job_key]))

    def read(client: SyncPrefectClient) -> list[RunInfo]:
        found = client.read_flow_runs(flow_filter=flows, flow_run_filter=runs, limit=2)
        return [_run_info(r) for r in found]

    found = _call("find_job_run", read)
    return found[0] if len(found) == 1 else None


def submit_report(result: JobResult) -> RunInfo:
    """Create the report run of ``result`` (key ``report:<job_key>``; a replay is a no-op, V2)."""
    return _create_run(
        REPORT_DEPLOYMENT,
        parameters={"result": result.model_dump(mode="json", by_alias=True)},
        idempotency_key=report_key(result.job_key),
        name=report_key(result.job_key),
        tags=report_tags(result),
        work_queue_name=None,
        scheduled_time=None,
        op="submit_report",
    )


def trigger(deployment: str, parameters: Mapping[str, Any] | None = None) -> RunInfo:
    """Start a run of ``deployment`` (``<flow>/<deployment>``) now, with no idempotency key."""
    return _create_run(
        deployment,
        parameters=dict(parameters or {}),
        idempotency_key=None,
        name=None,
        tags=["torca"],
        work_queue_name=None,
        scheduled_time=None,
        op=f"trigger {deployment}",
    )


def find_runs(
    tags: Iterable[str],
    states: Iterable[StateType] | None = None,
    *,
    limit: int = _FIND_LIMIT,
    newest_first: bool = False,
    queues: Iterable[str] | None = None,
) -> list[RunInfo]:
    """Flow runs that carry every tag in ``tags`` and, if given, are in one of ``states`` and
    in one of the work queues ``queues``.

    Sorted by expected start time, oldest first unless ``newest_first``; ``limit`` cuts the end.
    """
    from prefect.client.schemas.filters import (
        FlowRunFilter,
        FlowRunFilterState,
        FlowRunFilterStateType,
        FlowRunFilterTags,
        FlowRunFilterWorkQueueName,
    )
    from prefect.client.schemas.objects import StateType as PrefectStateType
    from prefect.client.schemas.sorting import FlowRunSort

    tag_list = sorted(set(tags))
    flt = FlowRunFilter(tags=FlowRunFilterTags(all_=tag_list) if tag_list else None)
    if states is not None:
        flt.state = FlowRunFilterState(
            type=FlowRunFilterStateType(any_=[PrefectStateType(s.value) for s in states])
        )

    if queues is not None:
        flt.work_queue_name = FlowRunFilterWorkQueueName(any_=sorted(set(queues)))

    order = (
        FlowRunSort.EXPECTED_START_TIME_DESC
        if newest_first
        else FlowRunSort.EXPECTED_START_TIME_ASC
    )

    def read(client: SyncPrefectClient) -> list[RunInfo]:
        runs = client.read_flow_runs(flow_run_filter=flt, sort=order, limit=limit)
        return [_run_info(r) for r in runs]

    return _call("find_runs", read)


def get_run(run_id: str) -> RunInfo:
    """One flow run."""
    rid = _uuid(run_id)
    return _call("get_run", lambda c: _run_info(c.read_flow_run(rid)))


def get_run_state(run_id: str, *, timeout_s: float = FENCING_TIMEOUT_S) -> StateInfo | None:
    """The current state of a run, for the fencing check (SPEC §9.2): 60 s budget by default."""
    rid = _uuid(run_id)
    return _call("get_run_state", lambda c: _state_info(c.read_flow_run(rid).state), timeout_s)


def get_run_history(run_id: str) -> list[StateInfo]:
    """Every state of a run, oldest first (for :func:`outcome_for_run`, V16)."""
    rid = _uuid(run_id)

    def read(client: SyncPrefectClient) -> list[StateInfo]:
        states = sorted(client.read_flow_run_states(rid), key=lambda s: s.timestamp)
        return [info for s in states if (info := _state_info(s)) is not None]

    return _call("get_run_history", read)


LOG_OVERLAP = 50
"""Lines a reader that follows a log re-reads before its offset (see :func:`read_run_logs`)."""


def read_run_logs(run_id: str, offset: int = 0, limit: int | None = None) -> list[LogLine]:
    """The log records of a flow run, oldest first: from line ``offset``, at most ``limit``.

    With the defaults this is every line. Prefect orders lines by their time, and its client sends
    them in batches, so a line that arrives late with an older time is put **before** lines
    already read and shifts their offsets by one. A reader that follows a growing log must
    therefore re-read a small overlap (:data:`LOG_OVERLAP` lines before its offset) and drop the
    lines it already has, or it skips the late line.
    """
    if offset < 0 or (limit is not None and limit < 0):
        raise ValueError("offset and limit must not be negative")
    from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId
    from prefect.client.schemas.sorting import LogSort

    flt = LogFilter(flow_run_id=LogFilterFlowRunId(any_=[_uuid(run_id)]))

    def read(client: SyncPrefectClient) -> list[LogLine]:
        lines: list[LogLine] = []
        while limit is None or len(lines) < limit:
            size = _LOG_PAGE if limit is None else min(_LOG_PAGE, limit - len(lines))
            page = client.read_logs(
                log_filter=flt, limit=size, offset=offset + len(lines), sort=LogSort.TIMESTAMP_ASC
            )
            lines += [LogLine(log.timestamp, log.level, log.message) for log in page]
            if len(page) < size:
                break
        return lines

    return _call("read_run_logs", read)


def read_run_log_tail(run_id: str, lines: int) -> list[LogLine]:
    """The last ``lines`` log records of a flow run, oldest first (fewer if the log is shorter)."""
    if lines < 0:
        raise ValueError("lines must not be negative")
    from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId
    from prefect.client.schemas.sorting import LogSort

    flt = LogFilter(flow_run_id=LogFilterFlowRunId(any_=[_uuid(run_id)]))

    def read(client: SyncPrefectClient) -> list[LogLine]:
        newest: list[LogLine] = []
        while len(newest) < lines:
            size = min(_LOG_PAGE, lines - len(newest))
            page = client.read_logs(
                log_filter=flt, limit=size, offset=len(newest), sort=LogSort.TIMESTAMP_DESC
            )
            newest += [LogLine(log.timestamp, log.level, log.message) for log in page]
            if len(page) < size:
                break
        return newest[::-1]

    return _call("read_run_log_tail", read)


def set_run_state(
    run_id: str,
    state: StateType | TerminalState | StateInfo,
    force: bool = False,
    *,
    message: str | None = None,
) -> bool:
    """Set the state of **another** run (orphan sweep, lease repair); True if accepted.

    A flow never sets its own state this way: the engine overwrites it when the flow returns (V4).
    It returns the state instead (:data:`OUTCOME_PREFECT_STATE`). Calling this for the current
    flow run raises ``ValueError``.
    """
    from prefect.client.schemas.responses import SetStateStatus

    rid = _uuid(run_id)
    own = _current_run_id()
    if own is not None and own == str(rid):
        raise ValueError("a flow ends its own run by returning a state, not with set_run_state")
    new_state = _prefect_state(state, message)

    def put(client: SyncPrefectClient) -> bool:
        res = client.set_flow_run_state(rid, new_state, force=force)
        return bool(res.status == SetStateStatus.ACCEPT)

    return _call("set_run_state", put)


def cancel_run(run_id: str, message: str = "cancelled by torca") -> bool:
    """Cancel a run; True if the server accepted it.

    A run a worker has picked up (Pending, Running) goes to ``Cancelling``; its worker then sends
    SIGTERM (V16). A run no worker has picked up (Scheduled, Paused) goes straight to
    ``Cancelled``. A final run is left alone (False). The state's message starts with
    :data:`TORCA_CANCEL_MARK`, so a later reading knows torca asked for the cancel.
    """
    rid = _uuid(run_id)
    message = torca_cancel_message(message)
    from prefect.client.schemas.responses import SetStateStatus
    from prefect.states import Cancelled, Cancelling

    def cancel(client: SyncPrefectClient) -> bool:
        run = client.read_flow_run(rid)
        current = _state_info(run.state)
        if current is not None and (current.type.is_final or current.type is StateType.CANCELLING):
            return current.type is StateType.CANCELLING
        target_state: PrefectStateObject
        if current is None or current.type in _NOT_PICKED_UP:
            target_state = Cancelled(message=message)
        else:
            target_state = Cancelling(message=message)
        res = client.set_flow_run_state(rid, target_state, force=False)
        return bool(res.status == SetStateStatus.ACCEPT)

    return _call("cancel_run", cancel)


# ------------------------------------------------------------------------- calls from a flow run


def _current_run_id() -> str | None:
    from prefect.context import FlowRunContext

    ctx = FlowRunContext.get()
    if ctx is None or ctx.flow_run is None:
        return None
    return str(ctx.flow_run.id)


def reschedule_self(delay_s: float) -> None:
    """Not available: V4 showed that a flow cannot set its own run back to Scheduled.

    Always raises :class:`DeclineUnsupported`. The job flow declines by **returning**
    ``Cancelled(name="Declined")`` (``OUTCOME_PREFECT_STATE[Outcome.DECLINED]``) and reports
    ``declined``; intake submits the next run number (SPEC §8.5).
    """
    raise DeclineUnsupported(
        f"cannot reschedule the own run by {delay_s:g} s (V4); return "
        'Cancelled(name="Declined") and report `declined` instead'
    )


def add_tags_self(tags: Iterable[str]) -> list[str]:
    """Add ``tags`` to the current flow run (V5) and return its new tag list.

    ``update_flow_run(tags=…)`` replaces the whole list, so the run's current tags are read and the
    union is sent. Raises ``RuntimeError`` outside a flow run.
    """
    run_id = _current_run_id()
    if run_id is None:
        raise RuntimeError("add_tags_self() must be called inside a flow run")
    rid = uuid.UUID(run_id)
    extra = set(tags)

    def update(client: SyncPrefectClient) -> list[str]:
        current = client.read_flow_run(rid)
        merged = sorted({*current.tags, *extra})
        if merged != sorted(current.tags):
            client.update_flow_run(rid, tags=merged)
        return merged

    return _call("add_tags_self", update)


# ------------------------------------------------------------------------------------- variables


def read_variable(name: str) -> JsonValue:
    """The JSON value of variable ``name``, or ``None`` if it does not exist."""

    def read(client: SyncPrefectClient) -> JsonValue:
        var = client.read_variable_by_name(name)
        return None if var is None else cast("JsonValue", var.value)

    return _call(f"read_variable {name}", read)


def write_variable(name: str, value: object) -> None:
    """Create or overwrite variable ``name``.

    Checked first: names are ``[a-z0-9_-]`` and values at most :data:`VARIABLE_MAX_BYTES` of
    compact JSON (V6, :class:`VariableTooLarge`).
    """
    from prefect.client.schemas.actions import VariableCreate, VariableUpdate
    from prefect.exceptions import ObjectAlreadyExists

    check_variable(name, value)

    def write(client: SyncPrefectClient) -> None:
        if client.read_variable_by_name(name) is None:
            try:
                client.create_variable(VariableCreate(name=name, value=value))
                return
            except ObjectAlreadyExists:
                pass  # Created by someone else in between: overwrite it.
        client.update_variable(VariableUpdate(name=name, value=value))

    _call(f"write_variable {name}", write)


def delete_variable(name: str) -> bool:
    """Delete variable ``name``; False if it did not exist."""
    from prefect.exceptions import ObjectNotFound

    def delete(client: SyncPrefectClient) -> bool:
        try:
            client.delete_variable_by_name(name)
        except ObjectNotFound:
            return False
        return True

    return _call(f"delete_variable {name}", delete)


def _variables_with_prefix(prefix: str) -> list[tuple[str, JsonValue]]:
    def read(client: SyncPrefectClient) -> list[tuple[str, JsonValue]]:
        return [(v.name, v.value) for v in client.read_variables() if v.name.startswith(prefix)]

    return _call("read_variables", read)


# ---------------------------------------------------------------------------------------- pauses


def read_pauses() -> PausesEnvelope:
    """The pauses envelope (``torca_pauses``).

    If the variable does not exist yet, an empty envelope for the configured installation; without
    one, :class:`PauseStoreMissing`.
    """
    value = read_variable(PAUSES_VARIABLE)
    if value is None:
        installation = _target().installation
        if installation is None:
            raise PauseStoreMissing(f"{PAUSES_VARIABLE} does not exist; run `torca bridge apply`")
        return PausesEnvelope(installation=installation)
    return PausesEnvelope.model_validate(value)


def _lock_path() -> Path:
    target = _target()
    folder = target.state_dir if target.state_dir is not None else paths.state_dir()
    folder.mkdir(parents=True, exist_ok=True)
    return folder / PAUSES_LOCK


def update_pauses(fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope:
    """Read, change and write ``torca_pauses`` under an exclusive lock on ``state_dir/pauses.lock``.

    Only Bridge processes call this, so a file lock on the Bridge is enough (no Prefect
    concurrency limit as a mutex, R31). ``fn`` gets the current envelope and returns the new one.
    """
    with _lock_path().open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            new = fn(read_pauses())
            write_variable(PAUSES_VARIABLE, new.model_dump(mode="json", by_alias=True))
            return new
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


# ---------------------------------------------------------------------------------- host reports


def publish_host_report(report: HostReport) -> HostReport:
    """Write ``report`` to ``torca_host_<name>``, trimmed to the variable limit first (V6).

    Returns the report as written. Raises :class:`~torca.contracts.hostreport.HostReportTooLarge`
    if it cannot be made to fit.
    """
    fitted = fit_host_report(report, VARIABLE_MAX_BYTES)
    write_variable(host_variable_name(fitted.host), json.loads(fitted.compact_json()))
    return fitted


def read_host_reports() -> dict[str, HostReport]:
    """Every readable host report, by host name. Unreadable values (for example of another
    contract major) are skipped."""
    reports: dict[str, HostReport] = {}
    for _name, value in _variables_with_prefix(HOST_REPORT_PREFIX):
        with contextlib.suppress(ValueError, TypeError):
            report = HostReport.model_validate(value)
            reports[report.host] = report
    return reports


# --------------------------------------------------------------------------------------- workers


def list_workers(pool: str) -> list[WorkerInfo]:
    """The workers of ``pool`` with their last heartbeat (V7)."""

    def read(client: SyncPrefectClient) -> list[WorkerInfo]:
        return [
            WorkerInfo(
                name=w.name,
                status=w.status.value if w.status is not None else "UNKNOWN",
                last_heartbeat_time=w.last_heartbeat_time,
                heartbeat_interval_seconds=w.heartbeat_interval_seconds,
            )
            for w in client.read_workers_for_work_pool(pool)
        ]

    try:
        return _call(f"list_workers {pool}", read)
    except RunNotFound as exc:
        raise PrefectError(f"work pool {pool!r} does not exist") from exc


def delete_worker(pool: str, name: str) -> bool:
    """Delete the record of worker ``name`` in ``pool``; False if there was none."""
    import httpx

    path = f"/work_pools/{quote(pool, safe='')}/workers/{quote(name, safe='')}"

    def delete(client: SyncPrefectClient) -> bool:
        try:
            client._client.delete(path)  # the client has no method for this route
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                return False
            raise
        return True

    return _call(f"delete_worker {name}", delete)


# ----------------------------------------------------------------------------------- bridge apply


def route_description(
    requires: Iterable[str], tools: Iterable[str] = (), credentials: str = "host_login"
) -> str:
    """The description of a route's work queue: ``{"torca_route": {"requires": [...]}}``, with
    ``"tools": [...]`` when the route names any, and ``"credentials": "<reference>"`` when the
    queue's runner has an API key reference (the reference, never the key: the Watchkeeper builds
    its health probe of the runner with it)."""
    route: dict[str, Any] = {"requires": list(requires)}
    if names := list(tools):
        route["tools"] = names
    if credentials != "host_login":
        route["credentials"] = credentials
    return json.dumps({ROUTE_KEY: route}, separators=(",", ":"))


def parse_route_description(description: str | None) -> tuple[str, ...] | None:
    """The ``requires`` list of a route queue's description, or ``None`` if it is not one."""
    if not description:
        return None
    try:
        data = json.loads(description)
    except ValueError:
        return None
    route = data.get(ROUTE_KEY) if isinstance(data, dict) else None
    requires = route.get("requires") if isinstance(route, dict) else None
    if not isinstance(requires, list) or not all(isinstance(r, str) for r in requires):
        return None
    return tuple(requires)


def parse_route_tools(description: str | None) -> tuple[str, ...]:
    """The ``tools`` list of a route queue's description; empty if it names none."""
    if parse_route_description(description) is None:
        return ()
    tools = json.loads(description or "")[ROUTE_KEY].get("tools")
    return tuple(t for t in tools if isinstance(t, str)) if isinstance(tools, list) else ()


def parse_route_credentials(description: str | None) -> str:
    """The runner ``credentials`` reference of a route queue's description; ``host_login`` when it
    names none (a queue written by an older Bridge, or a runner on the machine's login)."""
    if parse_route_description(description) is None:
        return "host_login"
    ref = json.loads(description or "")[ROUTE_KEY].get("credentials")
    return ref if isinstance(ref, str) and ref else "host_login"


def _route_info(queue: WorkQueue) -> RouteInfo | None:
    requires = parse_route_description(queue.description)
    if requires is None:
        return None
    route, runner = parse_queue(queue.name)
    ref = parse_route_credentials(queue.description)
    return RouteInfo(
        name=route,
        requires=requires,
        priority=queue.priority,
        queues=(queue.name,),
        tools=parse_route_tools(queue.description),
        credentials={runner: ref} if runner is not None and ref != "host_login" else {},
    )


def _merge_routes(infos: Iterable[RouteInfo]) -> dict[str, RouteInfo]:
    """One :class:`RouteInfo` per route from the infos of its queues. ``requires`` and
    ``priority`` come from a runner queue when there is one (the bare queue may be stale)."""
    by_route: dict[str, RouteInfo] = {}
    for info in sorted(infos, key=lambda i: (parse_queue(i.queues[0])[1] is None, i.queues)):
        have = by_route.get(info.name)
        if have is None:
            by_route[info.name] = info
        else:
            by_route[info.name] = replace(
                have,
                queues=(*have.queues, *info.queues),
                credentials={**have.credentials, **info.credentials},
            )
    merged = sorted(
        by_route.values(), key=lambda i: (i.priority if i.priority is not None else 0, i.name)
    )
    return {i.name: i for i in merged}


def read_routes(pool: str = POOL) -> dict[str, RouteInfo]:
    """The routes of ``pool``, read from its queues' names and descriptions (SPEC §11.2 step 4).

    The queues ``<route>@<runner>`` (and a bare ``<route>``) make one route; ``queues`` lists
    them. Queues without a ``torca_route`` description are skipped. Ordered by priority, then
    name. A pool that does not exist has no routes.
    """
    from prefect.exceptions import ObjectNotFound

    def read(client: SyncPrefectClient) -> list[WorkQueue]:
        try:
            return client.read_work_queues(work_pool_name=pool)
        except ObjectNotFound:
            return []

    infos = [i for q in _call(f"read_routes {pool}", read) if (i := _route_info(q)) is not None]
    return _merge_routes(infos)


@dataclass(frozen=True, slots=True)
class _QueueSpec:
    name: str
    priority: int
    description: str


@dataclass(frozen=True, slots=True)
class _DeploymentSpec:
    work_pool_name: str
    work_queue_name: str
    entrypoint: str
    parameter_openapi_schema: dict[str, Any]

    def fields(self) -> dict[str, Any]:
        return {
            "work_pool_name": self.work_pool_name,
            "work_queue_name": self.work_queue_name,
            "entrypoint": self.entrypoint,
            "parameter_openapi_schema": self.parameter_openapi_schema,
            "pull_steps": [],
        }


@dataclass(frozen=True, slots=True)
class _Desired:
    pool: str
    queues: tuple[_QueueSpec, ...]
    deployment: _DeploymentSpec
    pauses: dict[str, Any]
    install: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _Current:
    pool_type: str | None
    queues: Mapping[str, WorkQueue]
    deployment: Mapping[str, Any] | None
    waiting: Mapping[str, int]
    """Scheduled and Pending runs of each bare ``<route>`` queue (Release 1)."""
    pauses_exists: bool
    install: JsonValue


def _job_parameter_schema() -> dict[str, Any]:
    from prefect.utilities.callables import parameter_schema

    from torca.flows.job import job

    return parameter_schema(job).model_dump(exclude_unset=True)


def _desired(cfg: TorcaConfig, installation: str | None) -> _Desired:
    from torca.compat import required_worker_version  # it imports this module

    if installation is None:
        installation = cfg.bridge.installation or paths.installation_id(
            paths.data_dir(cfg.bridge.data_dir)
        )
    pauses = PausesEnvelope(installation=installation).model_dump(mode="json", by_alias=True)
    install = {
        "installation": installation,
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": required_worker_version(cfg),
    }
    check_variable(PAUSES_VARIABLE, pauses)
    check_variable(INSTALL_VARIABLE, install)
    if bad := sorted(name for name in cfg.routes if QUEUE_RUNNER_SEP in name):
        raise ValueError(f"route names cannot contain {QUEUE_RUNNER_SEP!r}: {', '.join(bad)}")
    queues = tuple(
        _QueueSpec(
            name=queue_for(name, runner),
            priority=route.priority,
            description=route_description(
                route.requires, route.tools, cfg.runners[runner].credentials
            ),
        )
        for name, route in sorted(cfg.routes.items())
        for runner in sorted(cfg.runners)
    )
    deployment = _DeploymentSpec(
        work_pool_name=cfg.prefect.pool,
        # Every job run names its queue; this one only serves runs created without one.
        work_queue_name=queue_for(cfg.defaults.route, cfg.defaults.runner),
        entrypoint=JOB_ENTRYPOINT,
        parameter_openapi_schema=_job_parameter_schema(),
    )
    return _Desired(cfg.prefect.pool, queues, deployment, pauses, install)


_WAITING_STATES = (StateType.SCHEDULED, StateType.PENDING)
_POOL_DEFAULT_QUEUE_DESCRIPTION = "The work pool's default queue."
"""What Prefect writes on the ``default`` queue it creates with every pool."""
_RETIRED_QUEUE_DESCRIPTION = "A retired torca route queue (Release 1); no runs are sent here."
"""What :func:`apply` writes on a bare ``<route>`` queue it retires (not a route description)."""


def _count_waiting(client: SyncPrefectClient, pool: str, queue: str) -> int:
    """Scheduled and Pending runs of ``queue`` in ``pool``."""
    from prefect.client.schemas.filters import (
        FlowRunFilter,
        FlowRunFilterState,
        FlowRunFilterStateType,
        FlowRunFilterWorkQueueName,
        WorkPoolFilter,
        WorkPoolFilterName,
    )
    from prefect.client.schemas.objects import StateType as PrefectStateType

    return client.count_flow_runs(
        flow_run_filter=FlowRunFilter(
            work_queue_name=FlowRunFilterWorkQueueName(any_=[queue]),
            state=FlowRunFilterState(
                type=FlowRunFilterStateType(
                    any_=[PrefectStateType(s.value) for s in _WAITING_STATES]
                )
            ),
        ),
        work_pool_filter=WorkPoolFilter(name=WorkPoolFilterName(any_=[pool])),
    )


def _is_bare_route_queue(queue: WorkQueue) -> bool:
    """A Release 1 ``<route>`` queue written by :func:`apply` (no ``@<runner>``)."""
    return parse_queue(queue.name)[1] is None and _route_info(queue) is not None


def _read_current(pool: str) -> _Current:
    from prefect.exceptions import ObjectNotFound

    def read(client: SyncPrefectClient) -> _Current:
        try:
            pool_type: str | None = client.read_work_pool(pool).type
            queues = {q.name: q for q in client.read_work_queues(work_pool_name=pool)}
        except ObjectNotFound:
            pool_type, queues = None, {}
        waiting = {
            name: _count_waiting(client, pool, name)
            for name, q in queues.items()
            if _is_bare_route_queue(q)
        }
        try:
            dep = client.read_deployment_by_name(JOB_DEPLOYMENT)
            deployment: dict[str, Any] | None = {
                "work_pool_name": dep.work_pool_name,
                "work_queue_name": dep.work_queue_name,
                "entrypoint": dep.entrypoint,
                "parameter_openapi_schema": dep.parameter_openapi_schema,
                "pull_steps": dep.pull_steps or [],
            }
        except ObjectNotFound:
            deployment = None
        pauses = client.read_variable_by_name(PAUSES_VARIABLE)
        install = client.read_variable_by_name(INSTALL_VARIABLE)
        return _Current(
            pool_type=pool_type,
            queues=queues,
            deployment=deployment,
            waiting=waiting,
            pauses_exists=pauses is not None,
            install=None if install is None else cast("JsonValue", install.value),
        )

    return _call("apply: read", read)


def _queue_diff(want: _QueueSpec, have: WorkQueue) -> list[str]:
    diff = []
    if have.priority != want.priority:
        diff.append(f"priority {have.priority} -> {want.priority}")
    if parse_route_description(have.description) != parse_route_description(want.description) or (
        parse_route_tools(have.description) != parse_route_tools(want.description)
        or parse_route_credentials(have.description) != parse_route_credentials(want.description)
    ):
        diff.append(f"description {have.description!r} -> {want.description!r}")
    return diff


def _plan(desired: _Desired, current: _Current) -> list[Change]:
    changes: list[Change] = []
    if current.pool_type is None:
        changes.append(Change(ObjectKind.WORK_POOL, desired.pool, ChangeAction.CREATE, POOL_TYPE))
    elif current.pool_type != POOL_TYPE:
        raise PrefectError(
            f"work pool {desired.pool!r} has type {current.pool_type!r}, not {POOL_TYPE!r}; "
            "delete it or choose another [prefect] pool"
        )
    else:
        changes.append(Change(ObjectKind.WORK_POOL, desired.pool, ChangeAction.UNCHANGED))

    for want in desired.queues:
        have = current.queues.get(want.name)
        if have is None:
            action, detail = ChangeAction.CREATE, f"priority {want.priority}"
        elif diff := _queue_diff(want, have):
            action, detail = ChangeAction.UPDATE, "; ".join(diff)
        else:
            action, detail = ChangeAction.UNCHANGED, ""
        changes.append(Change(ObjectKind.WORK_QUEUE, want.name, action, detail))
    configured = {q.name for q in desired.queues}
    routes = {parse_queue(q.name)[0] for q in desired.queues}
    for name in sorted(current.queues):
        if name in current.waiting and name in routes:
            # A Release 1 queue: old workers still poll it and upgraded ones too (docs/queues.md).
            left = current.waiting[name]
            if left:
                changes.append(
                    Change(
                        ObjectKind.WORK_QUEUE,
                        name,
                        ChangeAction.KEPT,
                        f"queue {name} kept: {left} runs left (old workers)",
                    )
                )
            else:
                changes.append(
                    Change(
                        ObjectKind.WORK_QUEUE,
                        name,
                        ChangeAction.RETIRE,
                        "no runs left; no longer a route queue (not deleted)",
                    )
                )
        elif name not in configured and _route_info(current.queues[name]) is not None:
            changes.append(
                Change(
                    ObjectKind.WORK_QUEUE,
                    name,
                    ChangeAction.REMOVED,
                    "route or runner no longer configured; the queue is kept "
                    "(delete it by hand once empty)",
                )
            )

    want_dep = desired.deployment.fields()
    if current.deployment is None:
        dep_action, dep_detail = ChangeAction.CREATE, JOB_ENTRYPOINT
    else:
        differ = sorted(k for k, v in want_dep.items() if current.deployment.get(k) != v)
        dep_action = ChangeAction.UPDATE if differ else ChangeAction.UNCHANGED
        dep_detail = ", ".join(differ)
    changes.append(Change(ObjectKind.DEPLOYMENT, JOB_DEPLOYMENT, dep_action, dep_detail))

    if current.pauses_exists:
        changes.append(Change(ObjectKind.VARIABLE, PAUSES_VARIABLE, ChangeAction.UNCHANGED))
    else:
        changes.append(Change(ObjectKind.VARIABLE, PAUSES_VARIABLE, ChangeAction.CREATE))
    install_detail = ""
    if current.install is None:
        install_action = ChangeAction.CREATE
    elif current.install != desired.install:
        install_action = ChangeAction.UPDATE
        old_min = (
            current.install.get("min_worker_version") if isinstance(current.install, dict) else None
        )
        new_min = desired.install.get("min_worker_version")
        if old_min != new_min:
            install_detail = f"min_worker_version {old_min} -> {new_min}"
    else:
        install_action = ChangeAction.UNCHANGED
    changes.append(Change(ObjectKind.VARIABLE, INSTALL_VARIABLE, install_action, install_detail))
    return changes


def _ensure_pool(pool: str) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.exceptions import ObjectAlreadyExists
    from prefect.workers.process import ProcessWorker

    template = ProcessWorker.get_default_base_job_template()

    def create(client: SyncPrefectClient) -> None:
        # Concurrent applies race here; the type is checked by the next apply.
        with contextlib.suppress(ObjectAlreadyExists):
            client.create_work_pool(
                WorkPoolCreate(name=pool, type=POOL_TYPE, base_job_template=template)
            )

    _call(f"apply: work pool {pool}", create)


def _ensure_queues(pool: str, queues: Sequence[_QueueSpec]) -> None:
    from prefect.exceptions import ObjectAlreadyExists

    def converge(client: SyncPrefectClient) -> None:
        existing = {q.name for q in client.read_work_queues(work_pool_name=pool)}
        for want in queues:
            if want.name not in existing:
                with contextlib.suppress(ObjectAlreadyExists):
                    client.create_work_queue(
                        name=want.name,
                        description=want.description,
                        priority=want.priority,
                        work_pool_name=pool,
                    )
        # Creating a queue with a priority another queue already has moves that queue down;
        # updating does not. So set every priority again once all queues exist.
        current = {q.name: q for q in client.read_work_queues(work_pool_name=pool)}
        for want in queues:
            have = current[want.name]
            if _queue_diff(want, have):
                client.update_work_queue(
                    have.id, priority=want.priority, description=want.description
                )

    _call(f"apply: work queues of {pool}", converge)


def _retire_empty_queues(pool: str, names: Iterable[str]) -> list[str]:
    """Retire each queue of ``names`` that has no Scheduled or Pending run; returns the ones kept.

    A retired queue keeps existing but loses its ``torca_route`` description, so
    :func:`read_routes` no longer lists it and workers stop polling it at their next start. It is
    not deleted: Prefect answers 404 to a worker's whole poll when one of its queues is missing,
    and a worker started while the queue existed would then silently take no run at all. Counted
    again right before retiring: a queue with runs stays a route queue. The pool's default queue
    (named ``default``, so it was the ``default`` route of Release 1) gets Prefect's original
    description back."""
    from prefect.exceptions import ObjectNotFound

    def retire(client: SyncPrefectClient) -> list[str]:
        kept: list[str] = []
        default_id = client.read_work_pool(pool).default_queue_id
        for name in names:
            if _count_waiting(client, pool, name):
                kept.append(name)
                continue
            with contextlib.suppress(ObjectNotFound):
                queue = client.read_work_queue_by_name(name, work_pool_name=pool)
                description = (
                    _POOL_DEFAULT_QUEUE_DESCRIPTION
                    if queue.id == default_id
                    else _RETIRED_QUEUE_DESCRIPTION
                )
                client.update_work_queue(queue.id, description=description)
        return kept

    return _call(f"apply: old queues of {pool}", retire)


def _ensure_deployment(spec: _DeploymentSpec) -> None:
    flow_name, name = JOB_DEPLOYMENT.split("/", 1)

    def upsert(client: SyncPrefectClient) -> None:
        flow_id = client.create_flow_from_name(flow_name)
        client.create_deployment(flow_id=flow_id, name=name, **spec.fields())

    _call(f"apply: deployment {JOB_DEPLOYMENT}", upsert)


def _create_variable_if_missing(name: str, value: object) -> None:
    from prefect.client.schemas.actions import VariableCreate
    from prefect.exceptions import ObjectAlreadyExists

    def create(client: SyncPrefectClient) -> None:
        if client.read_variable_by_name(name) is None:
            with contextlib.suppress(ObjectAlreadyExists):
                client.create_variable(VariableCreate(name=name, value=value))

    _call(f"apply: variable {name}", create)


def apply(
    cfg: TorcaConfig, dry_run: bool = False, *, installation: str | None = None
) -> list[Change]:
    """Create or update every Prefect object a worker needs (SPEC §8.1, R31); idempotent.

    - the work pool ``[prefect] pool`` (type ``process``);
    - one work queue ``<route>@<runner>`` per route and configured runner (:func:`queue_for`),
      with the route's ``priority`` and the description ``{"torca_route": {"requires": [...]}}``
      (read back by :func:`read_routes`);
    - the ``job/pool`` deployment: module entrypoint :data:`JOB_ENTRYPOINT`, no pull steps, no
      schedule, default queue ``[defaults] route`` @ ``[defaults] runner``;
    - the variable ``torca_pauses`` (an empty envelope; created if missing, never overwritten);
    - the variable ``torca_install`` (``{installation, contract_major, min_worker_version}``).

    The control flows are not on the pool: ``torca bridge run`` serves them (O5). A queue whose
    route or runner is no longer configured is reported as ``removed`` and kept. A bare
    ``<route>`` queue of Release 1 is ``kept`` while it has Scheduled or Pending runs and retired
    (its route description cleared, never deleted) once it has none (docs/queues.md). With
    ``dry_run`` nothing is written and the changes that would be made are returned.
    ``installation`` defaults to ``[bridge] installation``, else this machine's generated id
    (:func:`torca.paths.installation_id`).
    """
    desired = _desired(cfg, installation)
    changes = _plan(desired, _read_current(desired.pool))
    if dry_run:
        return changes
    todo = {
        (c.kind, c.name) for c in changes if c.action in (ChangeAction.CREATE, ChangeAction.UPDATE)
    }
    if (ObjectKind.WORK_POOL, desired.pool) in todo:
        _ensure_pool(desired.pool)
    if any(kind is ObjectKind.WORK_QUEUE for kind, _ in todo):
        _ensure_queues(desired.pool, desired.queues)
    if (ObjectKind.DEPLOYMENT, JOB_DEPLOYMENT) in todo:
        _ensure_deployment(desired.deployment)
    if old := [c.name for c in changes if c.action is ChangeAction.RETIRE]:
        kept = set(_retire_empty_queues(desired.pool, old))
        changes = [
            Change(c.kind, c.name, ChangeAction.KEPT, f"queue {c.name} kept: runs arrived")
            if c.action is ChangeAction.RETIRE and c.name in kept
            else c
            for c in changes
        ]
    if (ObjectKind.VARIABLE, PAUSES_VARIABLE) in todo:
        _create_variable_if_missing(PAUSES_VARIABLE, desired.pauses)
    if (ObjectKind.VARIABLE, INSTALL_VARIABLE) in todo:
        write_variable(INSTALL_VARIABLE, desired.install)
    return changes
