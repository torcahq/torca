"""The ``job`` flow: runs one job on a worker (SPEC §8.5, §8.7, §9.2).

Deployed on the pool as ``job/pool`` by :func:`torca.prefect_io.apply` with this module as its
entrypoint (:data:`torca.prefect_io.JOB_ENTRYPOINT`). The flow is a thin Prefect wrapper around
:func:`torca.core.job.run_job`; :class:`PrefectJobPorts` connects the core to Prefect:

- ``guards`` runs the host's Release 1 guards (:func:`~torca.host.guards.run_guards`) with the
  pauses read from ``torca_pauses`` and a probe of the job's runner;
- ``decline`` first asks :func:`~torca.prefect_io.reschedule_self` for a delay of
  ``decline_delay_s`` ± 30 %. V4 showed that a flow cannot put its own run back to Scheduled
  (``docs/prefect-notes.md``), so that raises :class:`~torca.prefect_io.DeclineUnsupported` and the
  flow takes the chosen fallback: it **returns** ``Cancelled(name="Declined")`` and reports
  ``declined``; intake submits the next run number, and the report flow's policy counts declines up
  to ``max_declines`` (then ``infra_failure``);
- ``report`` submits the report run (key ``report:<job_key>``);
- ``fence`` reads the run's own state (60 s budget): anything but Running, or no answer, is
  fenced;
- at start the run gets the tag ``torca-host:<name>`` (V5).

The run ends by **returning** the state of :data:`~torca.prefect_io.OUTCOME_PREFECT_STATE` for the
outcome (V4). A Prefect cancel arrives as ``TerminationSignal`` (V16): the core reports
``cancelled`` only if torca asked for the cancel (:func:`~torca.prefect_io.torca_cancel_requested`
on the run's state history); any other SIGTERM, such as a restarted Watchkeeper killing the process
group of its dead predecessor's worker, is an ``infra_failure``. The agent's process group recorded
in ``meta.json`` is killed in ``finally``.
A fenced job reports nothing and ends ``Crashed`` (the reconciler owns its outcome).

The host's settings come from ``host.toml`` in the torca config folder (``TORCA_CONFIG_DIR``), the
state folder from ``XDG_STATE_HOME``, as for every torca process on the host.
"""

from __future__ import annotations

import contextlib
import logging
import os
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from prefect import flow
from prefect.exceptions import TerminationSignal

from torca import paths, prefect_io
from torca.config.load import load_host_config
from torca.config.schema import HostConfig, RetryConfig
from torca.config.secrets import SecretError, SecretResolver
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import PUBLISH_NONE, JobSpec
from torca.core.job import (
    JOB_ID_ENV,
    SLOT_ENV,
    JobFenced,
    ReportUndelivered,
    RunnerCredentialsError,
    RunnerFactory,
    RunnerSetup,
    default_runner_factory,
    parse_spec,
    run_job,
    scratch_path,
)
from torca.host.guards import GuardContext, GuardResult, default_guards, run_guards
from torca.host.process import kill_group
from torca.host.workspace import job_dir_name, read_job_meta
from torca.model import JobPhase, Outcome, Pause
from torca.plugins import Publisher, PublisherError, RunnerProbe, auth_key, load
from torca.policy import decline_backoff
from torca.prefect_io import host_tag
from torca.publishers.bridge_tokens import BridgeTokens
from torca.redact import get_redactor

__all__ = [
    "FAKE_PUBLISHER_ROOT_VAR",
    "PrefectJobPorts",
    "bridge_tokens",
    "host_tag",
    "job",
    "publisher_factory",
    "terminal_state",
]

log = logging.getLogger(__name__)

FAKE_PUBLISHER_ROOT_VAR = "TORCA_FAKE_PUBLISHER_ROOT"
"""Folder of the ``fake`` publisher's remotes on this host (default ``<state>/fake_publisher``)."""

DEFAULT_TOKEN_SECRET = "github_token"  # noqa: S105 - the name of a host.toml secret, not a token
"""``host.toml`` ``[secrets]`` entry used for the publisher's token when there is none named after
the publisher."""

_MESSAGE_MAX = 500


def _logger() -> logging.Logger | logging.LoggerAdapter[logging.Logger]:
    """Prefect's run logger inside a flow run (shipped to the API), else this module's."""
    from prefect import get_run_logger
    from prefect.exceptions import MissingContextError

    try:
        return get_run_logger()
    except MissingContextError:
        return log


def _run_id() -> str | None:
    from prefect.runtime import flow_run

    rid = flow_run.id
    return str(rid) if rid else None


# ------------------------------------------------------------------------------------- publisher


def publisher_factory(host_cfg: HostConfig, state_dir: Path) -> Callable[[JobSpec], Publisher]:
    """Build the job's publisher from ``publish.type``, ``publish.publisher`` and ``host.toml``.

    ``publish.type`` chooses the kind: ``"github"`` publishes with the host-side ``github``
    publisher (R31 Q-A), whose token is the ``host.toml`` secret named like the publisher, else
    ``github_token``. Without
    ``publish.type`` (a JobSpec from an older Bridge) the name decides: ``fake`` selects the test
    publisher on local bare repositories under ``TORCA_FAKE_PUBLISHER_ROOT``, anything else
    ``github``. ``"none"`` builds the publisher of ``publish.clone_type`` (the job pushes nothing,
    see :func:`torca.core.job.publish`). Any other type is a :class:`~torca.plugins.PublisherError`.
    """

    def build(spec: JobSpec) -> Publisher:
        name = spec.publish.publisher
        kind = spec.publish.type
        if kind == PUBLISH_NONE:
            # Publishes nothing (core.job.publish); the publisher only lends the clone its
            # credentials.
            kind = spec.publish.clone_type
            spec = spec.model_copy(
                update={"publish": spec.publish.model_copy(update={"type": kind})}
            )
        if kind is None and name == "fake":
            root = os.environ.get(FAKE_PUBLISHER_ROOT_VAR) or str(state_dir / "fake_publisher")
            cls = load("publisher", "fake")
            return cls(root)  # type: ignore[return-value]
        if kind not in (None, "github"):
            raise PublisherError(f"unknown publish.type {kind!r} for publisher {name!r}")
        cls = load("publisher", "github")
        if spec.publish.credentials == "bridge":
            lease = bridge_tokens(host_cfg, spec.job_key)
            return cls(lease=lease, workflow_push=spec.publish.workflow_push)  # type: ignore[return-value]
        token = host_cfg.secrets.get(name) or host_cfg.secrets.get(DEFAULT_TOKEN_SECRET, "")
        entry = name if host_cfg.secrets.get(name) else DEFAULT_TOKEN_SECRET if token else None
        hint = no_token_hint(host_cfg.name, spec.project, entry)
        return cls(token=token, workflow_push=spec.publish.workflow_push, no_token_hint=hint)  # type: ignore[return-value]

    return build


def no_token_hint(host: str, repo: str, entry: str | None = None) -> str:
    """The failure detail of a worker that has no GitHub token, or cannot read the one its
    ``[secrets]`` ``entry`` names: what to do, and how to go on. It starts with
    :data:`~torca.contracts.cause.PUBLISHER_NO_TOKEN_DETAIL` (after the prefix)."""
    if entry is not None:
        return (
            f"no token: the worker {host} cannot read its GitHub token; check {entry} under "
            f"[secrets] in its host.toml, then `torca resume repo:{repo}`"
        )
    return (
        f"no token: the worker {host} has no GitHub token; add "
        f'{DEFAULT_TOKEN_SECRET} = "file:..." under [secrets] in its host.toml, '
        f"then `torca resume repo:{repo}`"
    )


def bridge_tokens(host_cfg: HostConfig, job_key: str) -> BridgeTokens:
    """The client that borrows the GitHub tokens of ``job_key`` from the Bridge's gateway, with
    ``[bridge] token``. Without one: a :class:`~torca.plugins.PublisherError` that says so."""
    found = _gateway(host_cfg)
    if not found:
        raise PublisherError(
            'this job\'s GitHub token comes from the Bridge (auth = "app"), but host.toml has '
            "no [bridge] token; join the host through the gateway (torca worker join --token)"
        )
    return BridgeTokens(found["gateway_url"], found["gateway_token"], job_key)


def _gateway(host_cfg: HostConfig) -> dict[str, str]:
    """``gateway_url`` and ``gateway_token`` when ``[bridge] token`` is set: the gateway is
    ``[bridge] api_url`` without its ``/api``."""
    ref = host_cfg.bridge.token
    if not ref:
        return {}
    try:
        token = SecretResolver().resolve(ref).get_secret_value()
    except SecretError as error:
        raise PublisherError(f"host.toml [bridge] token: {error}") from None
    base = host_cfg.bridge.api_url.rstrip("/").removesuffix("/api")
    return {"gateway_url": base, "gateway_token": token}


# ----------------------------------------------------------------------------------------- ports


class PrefectJobPorts:
    """:class:`~torca.core.job.JobPorts` on Prefect, for one job run."""

    def __init__(
        self,
        host_cfg: HostConfig,
        *,
        spec: JobSpec | None,
        state_dir: Path,
        scratch: Path,
        run_id: str | None,
        runner_factory: RunnerFactory = default_runner_factory,
        environ: dict[str, str] | None = None,
        io: Any = prefect_io,  # noqa: ANN401 - the module or its test double
    ) -> None:
        self._host = host_cfg
        self._spec = spec
        self._state_dir = state_dir
        self._scratch = scratch
        self._run_id = run_id
        self._runner_factory = runner_factory
        self._environ = dict(os.environ if environ is None else environ)
        self._io = io
        # Taken here, in the flow's thread: the run logger needs the flow context, which the
        # runner's watcher thread does not have.
        self._run_logger = _logger()
        self.cancel = threading.Event()
        self.declined: str | None = None
        self.reports: list[JobResult] = []

    def _probes(self) -> dict[str, Callable[[], RunnerProbe]]:
        spec = self._spec
        if spec is None or not self._reference_resolves(spec.runner.credentials):
            # A reference this worker cannot resolve is not a sign-in problem of the machine: no
            # probe, so no decline; the job itself fails and names the reference.
            return {}
        setup = RunnerSetup(
            name=spec.runner.name,
            type=spec.runner.type,
            state_dir=self._state_dir,
            environ=self._environ,
            pass_env=(*self._host.pass_env, SLOT_ENV, JOB_ID_ENV),
            credentials=spec.runner.credentials,
        )
        factory = self._runner_factory
        if setup.credentials != "host_login":
            # A runner type that cannot take the key must fail the job (in ``_work``, naming the
            # cause), not raise inside the sign-in guard, which would decline it again and again.
            try:
                factory(setup)
            except RunnerCredentialsError:
                return {}
        return {spec.runner.name: lambda: factory(setup).probe()}

    def _reference_resolves(self, ref: str) -> bool:
        if ref == "host_login":
            return True
        try:
            SecretResolver(environ=self._environ).resolve(ref)
        except SecretError:
            return False
        return True

    def _probe_keys(self) -> dict[str, str]:
        """A runner with a key reference has a probe answer of its own, apart from the machine's
        login (which the health checks read)."""
        spec = self._spec
        if spec is None or spec.runner.credentials == "host_login":
            return {}
        return {spec.runner.name: auth_key(spec.runner.name, spec.runner.credentials)}

    def _pauses(self) -> list[Pause]:
        try:
            return list(self._io.read_pauses().pauses)
        except prefect_io.PauseStoreMissing:
            return []
        except Exception as exc:
            _logger().warning("could not read the pauses, checking without them: %s", exc)
            return []

    def guards(self) -> list[GuardResult]:
        ctx = GuardContext(
            host=self._host,
            scratch_path=self._scratch,
            running_jobs=0,
            job=self._spec,
            pauses=self._pauses(),
        )
        return run_guards(ctx, default_guards(self._state_dir, self._probes(), self._probe_keys()))

    def decline(self, reason: str) -> None:
        """Try to put the run back (V4); in Release 1 that is refused and the flow ends the run
        ``Cancelled``/``Declined`` instead."""
        self.declined = reason
        key = self._spec.job_key if self._spec is not None else "unknown"
        delay = decline_backoff(key, RetryConfig().decline_delay_s)
        try:
            self._io.reschedule_self(delay)
        except prefect_io.DeclineUnsupported:
            _logger().warning("declined (%s): ending the run Cancelled/Declined (V4)", reason)

    def report(self, result: JobResult) -> None:
        self._io.submit_report(result)
        self.reports.append(result)

    def set_phase(self, phase: JobPhase) -> None:
        _logger().info("phase %s", phase.value)

    def run_log(self, text: str) -> None:
        """Console lines of the agent into the flow run's log (``RunContext.log_lines``).

        Safe from any thread. ``%s`` keeps a ``%`` in the text from being taken as a format.
        """
        self._run_logger.info("%s", text)

    def fence(self) -> bool:
        """True while the run is still Running on the server (SPEC §9.2)."""
        if self._run_id is None:
            return True
        try:
            state = self._io.get_run_state(self._run_id)
        except Exception as exc:
            _logger().warning("fenced: cannot read the run's state: %s", exc)
            return False
        if state is None or state.type is not prefect_io.StateType.RUNNING:
            what = "none" if state is None else f"{state.type.value}/{state.name}"
            _logger().warning("fenced: the run is %s, not Running", what)
            return False
        return True

    def cancel_requested(self) -> bool:
        """True once the job is to stop.

        While a ``TerminationSignal`` is being handled, the run's state history on the server
        decides: SIGTERM is a cancel only if torca asked for one (V16). That costs one API call,
        made only then; the agent runner's polling never reaches the server.
        """
        if self.cancel.is_set():
            return True
        if isinstance(sys.exc_info()[1], TerminationSignal) and self.torca_cancelled():
            self.cancel.set()
            return True
        return False

    def torca_cancelled(self) -> bool:
        """True if torca asked to cancel this run (its history carries torca's cancel mark)."""
        if self._run_id is None:
            return False
        try:
            history = self._io.get_run_history(self._run_id)
        except Exception as exc:
            _logger().warning("cannot read the run's states, taking SIGTERM as no cancel: %s", exc)
            return False
        return bool(prefect_io.torca_cancel_requested(history))


# ------------------------------------------------------------------------------------ the flow


def terminal_state(outcome: Outcome, message: str = "") -> Any:  # noqa: ANN401 - a Prefect State
    """The Prefect state a job run returns for ``outcome`` (SPEC §8.7, V4)."""
    from prefect.states import Cancelled, Completed, Crashed, Failed

    kind, name = prefect_io.OUTCOME_PREFECT_STATE[outcome]
    build = {
        prefect_io.StateType.COMPLETED: Completed,
        prefect_io.StateType.FAILED: Failed,
        prefect_io.StateType.CRASHED: Crashed,
        prefect_io.StateType.CANCELLED: Cancelled,
    }[kind]
    text = get_redactor().redact(message)[:_MESSAGE_MAX] or outcome.value
    return build(name=name, message=text)


def _kill_agent(scratch: Path, job_key: str | None) -> None:
    """Kill the agent's process group recorded in ``meta.json``, if it survived (V16)."""
    if not job_key:
        return
    meta = scratch / "jobs" / job_dir_name(job_key) / "meta.json"
    try:
        pgid = read_job_meta(meta).pgid
    except (OSError, ValueError):
        return
    if isinstance(pgid, int) and pgid > 1:
        with contextlib.suppress(OSError, ValueError):
            if kill_group(pgid):
                _logger().warning("killed the agent's process group %d", pgid)


def _job_key(spec: Any) -> str | None:  # noqa: ANN401 - the raw parameter
    if isinstance(spec, dict):
        key = spec.get("job_key")
        return key if isinstance(key, str) and key else None
    return None


@flow(name="job", retries=0, persist_result=False)
def job(spec: dict[str, Any]) -> object:
    """Run the job described by ``spec`` (a ``torca.jobspec/1`` payload, SPEC §4.2)."""
    host_cfg = load_host_config()
    state_dir = paths.state_dir()
    scratch = scratch_path(host_cfg)
    run_id = _run_id()
    logger = _logger()
    try:
        prefect_io.add_tags_self([host_tag(host_cfg.name)])
    except Exception as exc:
        logger.warning("could not tag the run with its host: %s", exc)

    try:
        parsed: JobSpec | None = parse_spec(spec)
    except Exception:
        parsed = None  # run_job declines it
    ports = PrefectJobPorts(
        host_cfg, spec=parsed, state_dir=state_dir, scratch=scratch, run_id=run_id
    )
    key = _job_key(spec)
    try:
        result = run_job(
            spec,
            ports,
            host_cfg,
            state_dir=state_dir,
            scratch=scratch,
            publisher_factory=publisher_factory(host_cfg, state_dir),
            run_ref=run_id or "",
        )
    except JobFenced as exc:
        logger.warning("fenced: %s; the workspace is kept", exc)
        return terminal_state(Outcome.INFRA_FAILURE, f"fenced before the {exc.where}")
    except ReportUndelivered as exc:
        logger.error("the report of %s was not delivered; the workspace is kept", key)
        result = exc.result
    except TerminationSignal:
        # A SIGTERM outside the core's own handling (V16): nothing ran that needs a report. Only
        # torca's own cancel is `cancelled`; any other SIGTERM (a killed worker) lost the run.
        if ports.cancel_requested():
            logger.warning("cancelled")
            return terminal_state(Outcome.CANCELLED, "cancelled")
        logger.warning("terminated without a cancel: the run is lost")
        return terminal_state(Outcome.INFRA_FAILURE, "terminated without a cancel")
    finally:
        _kill_agent(scratch, key)
    logger.info("job %s ended %s", result.job_key, result.outcome.value)
    return terminal_state(result.outcome, result.detail)
