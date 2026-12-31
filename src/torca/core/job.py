"""The job core (SPEC §3.3 worker part, §4.7 J1, J2, J4-J9, §4.5, §8.5, §8.7, §11.7 stage 1).

:func:`run_job` runs one JobSpec on this host: it checks that the job may run here, takes a slot,
prepares a fresh workspace, runs the agent through the runner named in the spec, and always ends in
exactly one :class:`~torca.model.Outcome` and one report. It knows nothing about Prefect: everything
it needs from the outside goes through :class:`JobPorts` (the Prefect wrapper of M1-E7-S5 provides
one set, :mod:`torca.core.job_local` another for ``torca dev run-job``).

Steps:

1. Validate the JobSpec (an unknown contract major or an invalid spec is ``declined``), check
   ``host.toml`` ``allowed_repos`` against every URL the job will clone or fetch (main repo,
   context repos, the mirror's origin; :mod:`torca.core.repo_allow`, SPEC §10.4 S6), run
   ``ports.guards()``. Any failure calls ``ports.decline(reason)`` and reports ``declined``
   before any work (J2).
2. Take the first free slot lock ``<state_dir>/slots/<n>.lock`` for ``n`` in ``0…limit-1`` (R31
   F8); none free is ``declined``. The lock is an ``flock``, so a crashed job frees its slot.
3. Create the workspace and clone (three tries on :class:`TransientGitError`, with the local mirror
   and ``start_ref``), then the context repositories (J4).
4. Load the runner from the built-in table and run it (J5) with ``TORCA_JOB_SLOT``,
   ``TORCA_JOB_ID`` and the job's commit identity (``GIT_AUTHOR_*``, ``GIT_COMMITTER_*``) added to
   the environment it scrubs from; the agent's process group is recorded
   in ``meta.json``. With ``[guards] max_workspace_gb`` a :class:`~torca.host.size_watch.SizeWatch`
   measures the workspace meanwhile; once it is over the limit the runner is cancelled and the job
   is ``infra_failure`` (``workspace over <n> GB``) whatever the runner returned, with no publish.
5. Map exceptions to outcomes (J9): a credential in the workspace or a full disk is
   ``infra_failure``, a cancel is ``cancelled``, anything else unexpected is ``infra_failure``.
6. On ``success``, :func:`publish` (M1-E7-S5): the deny-globs and the commit identities (a hit
   is ``task_failed``, ``identity_refused: <n> commit(s)`` for a foreign identity), the
   ``verify`` commands through ProcessHost (``on_fail`` = ``draft_pr`` | ``fail`` | ``ignore``),
   then ``ports.fence()`` right before the push and again before the pull request call (SPEC §9.2),
   and the push and pull request through the job's :class:`~torca.plugins.Publisher` (the run
   branch, or a fast-forward onto ``publish.push_to`` with no new pull request, R31 F4). A failed
   fencing check ends the job with **no report**: the workspace is kept and :class:`JobFenced` is
   raised after step 8. A rejected forge token is ``auth_expired`` (detail ``publisher auth: …``).
   A forge that cannot serve now (rate limit, 5xx, unreachable) is waited out and the publish
   tried again, with no new agent run or verify, for up to :data:`PUBLISH_WAIT_MAX_S`.
7. Build the redacted :class:`JobResult` and ``ports.report(result)``, retried for up to
   ``api_grace_s`` (SPEC §9.3); if it never goes through, the workspace is kept and
   :class:`ReportUndelivered` is raised after step 8.
8. Always: kill a surviving agent group, run ``after_job``, clean-up stage 1, write the final phase
   to ``meta.json``, set the runner's sticky auth flag on ``auth_expired`` (SPEC §9.1), release the
   slot.

Usage (JOB-USAGE): once the slot is taken, a :class:`~torca.host.usage.UsageMeter` samples every
descendant of this process (the job runs in its own process: under Prefect, one flow-run process per
job), plus the agent's process group recorded in ``meta.json`` (an agent process that moved to
another parent). It thus covers the clone, the agent and the verify commands, never another job's
processes, and not the job process itself. It is stopped on every way out, before step 8 kills the
agent's survivors. If the agent was started (``runner.run`` was called, whatever it returned or
raised, including a cancel or a fenced publish), one record goes to
:class:`~torca.host.usage.UsageStore` ``(state_dir)`` under ``JobSpec.project`` (the project's
name, known to the worker before the job starts), with the time from the slot to its release. A
declined job or one that ended before the agent (a failed clone, a cancel while preparing) is not
recorded, nor one of which no sample succeeded. Errors while measuring or writing are logged and
never change the outcome.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import inspect
import json
import logging
import os
import random
import re
import shutil
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable  # noqa: TID251 - existing cast; remove with the type it narrows

from pydantic import ValidationError

from torca import __version__, faults
from torca.config.schema import HostConfig
from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.contracts.base import ContractVersionError, truncate_utf8_tail
from torca.contracts.cause import (
    BASE_MISSING_DETAIL,
    RUNNER_CREDENTIALS_DETAIL,
    Cause,
    cause_of,
)
from torca.contracts.event import JobEvent
from torca.contracts.jobresult import (
    DECLINE_PAUSED,
    DECLINE_SCOPE_HOST,
    VERIFY_TAIL_MAX_BYTES,
    JobResult,
    VerifyResult,
)
from torca.contracts.jobspec import PUBLISH_NONE, JobSpec
from torca.contracts.parts import ItemRef
from torca.core.repo_allow import disallowed
from torca.host.guards import GuardResult, mark_auth_failed
from torca.host.process import ProcessHost, ProcessResult, kill_group, scrub_env
from torca.host.sandbox import Bind, SandboxError, SandboxPlan, wrap
from torca.host.size_watch import GB, SizeWatch
from torca.host.usage import DEFAULT_INTERVAL_S, UsageMeter, UsageStore, write_now
from torca.host.verify_turns import HostBusy, VerifyTurns
from torca.host.workspace import (
    DEFAULT_DENY_GLOBS,
    BaseMissing,
    CredentialLeak,
    DeniedFile,
    Fenced,
    IdentityRefused,
    PushRefused,
    TransientGitError,
    Workspace,
    WorkspaceError,
    identity_env,
)
from torca.model import JobPhase, Outcome
from torca.paths import data_dir
from torca.paths import state_dir as default_state_dir
from torca.plugins import (
    CredentialPlan,
    PluginLoadError,
    Publisher,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PublishRequest,
    PublishResult,
    RunContext,
    Runner,
    RunnerRequest,
    RunnerResult,
    UnknownPluginError,
    WorkflowPushRefused,
    auth_key,
    load,
)
from torca.policy import PUBLISHER_AUTH_DETAIL, WORKFLOW_PUSH_DETAIL
from torca.redact import get_redactor, redact_file, redact_model

__all__ = [
    "CLONE_TRIES",
    "CONSOLE_LOG",
    "CONSOLE_NOT_REDACTED",
    "DEFAULT_API_GRACE_S",
    "JOB_ID_ENV",
    "SLOT_ENV",
    "VERIFY_LOG",
    "JobFenced",
    "JobPorts",
    "PublishOutcome",
    "PublishWait",
    "PublisherFactory",
    "ReportUndelivered",
    "RunnerSetup",
    "Slot",
    "acquire_slot",
    "default_runner_factory",
    "parse_spec",
    "pr_body",
    "publish",
    "redact_console",
    "run_job",
    "run_verify",
    "scratch_path",
]

log = logging.getLogger(__name__)

SLOT_ENV = "TORCA_JOB_SLOT"
JOB_ID_ENV = "TORCA_JOB_ID"
CLONE_TRIES = 3
"""Tries of the clone on a network error (SPEC §8.7)."""
CLONE_BACKOFF_S = 5.0
"""Wait before the second clone try; doubled before each further one."""
DEFAULT_API_GRACE_S = 600.0
"""``[reconcile] api_grace_s`` (SPEC §9.3)."""
REPORT_BACKOFF_S = 2.0
REPORT_BACKOFF_MAX_S = 60.0
MAX_EVENTS = 50
SIZE_WATCH_S = 30.0
"""How often the workspace is measured while the agent runs (``[guards] max_workspace_gb``)."""
_NO_SPACE = (errno.ENOSPC, errno.EDQUOT)
_NO_SPACE_TEXT = "no space left on device"
VERIFY_LOG = "verify.log"
"""File in the job's ``logs/`` that receives the output of the ``verify`` commands."""
CONSOLE_LOG = "console.log"
"""The agent's session in the job's ``logs/`` (written by the ``claude_agent`` child)."""
CONSOLE_NOT_REDACTED = "[cut] not redacted: the file could not be redacted and was removed\n"
"""What replaces ``console.log`` when the job process cannot redact it (it is kept forever)."""
USAGE_INTERVAL_S = DEFAULT_INTERVAL_S
"""How often the job's process tree is sampled for its usage record (JOB-USAGE)."""
AFTER_PUSH_FAULT = "job.after_push"
"""Fault point right after the push, before the pull request (SPEC §12.2)."""
PUBLISH_WAIT_MAX_S = 65 * 60.0
"""The longest a job waits in total, from the first "not now", for the forge to serve its publish
again (PUBLISH-RATE-LIMIT): one full window of GitHub's hourly limit and a little. After it the
job is ``infra_failure`` as before."""
PUBLISH_BACKOFF_S = 30.0
"""The first pause when the forge names no time (5xx, unreachable); doubled after each try."""
PUBLISH_BACKOFF_MAX_S = 600.0
"""The longest single pause when the forge names no time."""
PUBLISH_JITTER_S = (1.0, 30.0)
"""Random seconds added to a time the forge named, so that the workers do not all come back in
the same second."""
PUBLISH_WAIT_STEP_S = 15.0
"""How often a waiting publish checks for a cancel and refreshes ``meta.json``."""


# ------------------------------------------------------------------------------------------ ports


@runtime_checkable
class JobPorts(Protocol):
    """What :func:`run_job` needs from the outside world (Prefect, or the local driver)."""

    def guards(self) -> Sequence[GuardResult]:
        """Run the host's pre-flight guards for this job (J1). A hard failure declines."""
        ...

    def decline(self, reason: str) -> None:
        """The job will not run on this host (J2). Called once, before the ``declined`` report."""
        ...

    def report(self, result: JobResult) -> None:
        """Deliver the job's one result (J8). Raise to have it retried within ``api_grace_s``."""
        ...

    def set_phase(self, phase: JobPhase) -> None:
        """The job moved to ``phase`` (for logs; ``meta.json`` is written by the core)."""
        ...

    def fence(self) -> bool:
        """True while this run may still publish (SPEC §9.2). Used by the publish step."""
        ...

    def cancel_requested(self) -> bool:
        """True once the job is to stop."""
        ...


class ReportUndelivered(Exception):
    """``ports.report`` kept failing for ``api_grace_s``; the workspace was kept (SPEC §9.3)."""

    def __init__(self, result: JobResult) -> None:
        self.result = result
        super().__init__(f"could not report {result.job_key} ({result.outcome.value})")


class JobFenced(Exception):
    """The fencing check failed right before the push or the pull request (SPEC §9.2).

    Nothing more was published and **no report was sent**: the run was reassigned (or the API was
    unreachable for 60 s), so the reconciler owns its outcome. The workspace is kept for
    ``keep_failed_h``.
    """

    def __init__(self, job_key: str, where: str) -> None:
        self.job_key = job_key
        self.where = where
        super().__init__(f"fenced before the {where} of {job_key}; nothing reported")


class _Fenced(Exception):
    """Raised inside the publish step when ``ports.fence()`` says no."""

    def __init__(self, where: str) -> None:
        self.where = where
        super().__init__(where)


class _Cancelled(Exception):
    """Raised between steps when ``ports.cancel_requested()`` turned true."""


# ------------------------------------------------------------------------------------------ slots


@dataclass
class Slot:
    """A held per-host slot (R31 F8). The ``flock`` goes away with the process, so a crashed job
    never leaves its slot taken."""

    index: int
    path: Path
    _fd: int | None = field(default=None, repr=False)

    def release(self) -> None:
        """Free the slot. Calling it twice is harmless."""
        fd, self._fd = self._fd, None
        if fd is None:
            return
        with contextlib.suppress(OSError):
            os.ftruncate(fd, 0)
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def acquire_slot(state_dir: Path, limit: int, holder: str = "") -> Slot | None:
    """Take the first free ``<state_dir>/slots/<n>.lock`` for ``n`` in ``0…limit-1``, or None.

    The lock files are never deleted (that would race with another job taking the same slot);
    ``holder`` (the job key) is written into the held file for people looking at it.
    """
    folder = Path(state_dir) / "slots"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    for n in range(limit):
        path = folder / f"{n}.lock"
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            continue
        except BaseException:
            os.close(fd)
            raise
        with contextlib.suppress(OSError):
            os.ftruncate(fd, 0)
            os.write(fd, f"{holder}\n".encode())
        return Slot(n, path, fd)
    return None


# ----------------------------------------------------------------------------------------- runner


_SHAPED_REF = re.compile(r"(env|file|keyring):\S+")


class RunnerCredentialsError(Exception):
    """The runner's ``credentials`` reference cannot be resolved on this worker. The text names the
    reference (when it is shaped like one: a pasted secret is never echoed) and the reason, never a
    value."""

    def __init__(self, ref: str, reason: str) -> None:
        named = f"reference {ref!r}" if _SHAPED_REF.fullmatch(ref) else "a malformed reference"
        super().__init__(
            f"the runner's credentials {named} cannot be resolved on this worker: {reason}"
        )


@dataclass(frozen=True)
class RunnerSetup:
    """What the core offers a runner's constructor."""

    name: str
    type: str
    state_dir: Path
    environ: Mapping[str, str]
    """The environment the runner scrubs the agent's from; holds the ``TORCA_JOB_*`` variables and
    the job's ``GIT_AUTHOR_*``/``GIT_COMMITTER_*`` identity."""
    pass_env: tuple[str, ...]
    """``host.toml`` ``pass_env`` plus the ``TORCA_JOB_*`` and identity variables."""
    credentials: str = "host_login"
    """``JobSpec.runner.credentials``: ``host_login`` or a secret reference, never the secret."""


RunnerFactory = Callable[[RunnerSetup], Runner]


def default_runner_factory(setup: RunnerSetup) -> Runner:
    """Load ``setup.type`` from the built-in runner table and build it.

    Only the keywords the class accepts are passed (``name``, ``state_dir``, ``environ``,
    ``pass_env``, and ``config``). The runner's ``[runners.<name>]`` table is not on the worker in
    Release 1, so its defaults apply, except ``credentials``, which the job spec carries: for
    ``claude_agent`` the host's own login, or the API key the secret reference points to.
    """
    cls = load("runner", setup.type)
    offered: dict[str, Any] = {
        "name": setup.name,
        "state_dir": setup.state_dir,
        "environ": setup.environ,
        "pass_env": setup.pass_env,
    }
    if setup.credentials != "host_login":
        offered["config"] = {"credentials": setup.credentials}
    keyed = setup.credentials != "host_login"
    try:
        params = inspect.signature(cls).parameters
    except (TypeError, ValueError):
        if keyed:
            # Cannot tell whether it takes `config`: never fall back to the machine's login.
            raise RunnerCredentialsError(
                setup.credentials,
                f"the constructor of runner type {setup.type!r} cannot be read, so it is not known"
                " to take credentials",
            ) from None
        params = {}  # type: ignore[assignment]
    if keyed and "config" not in params:
        # Never fall back to the machine's login for a job that asked for a key.
        raise RunnerCredentialsError(
            setup.credentials, f"runner type {setup.type!r} does not take credentials"
        )
    kwargs = {k: v for k, v in offered.items() if k in params}
    return cast(Runner, cls(**kwargs))


class _AgentProcessHost(ProcessHost):
    """The ProcessHost a runner gets: it also records each started process group."""

    def __init__(
        self,
        on_pgid: Callable[[int], None],
        wrap: Callable[[list[str]], list[str]] | None = None,
    ) -> None:
        super().__init__(wrap=wrap)
        self._on_pgid = on_pgid

    def run(
        self,
        cmd: Sequence[str],
        *,
        timeout_s: float | None,
        log_path: Path,
        env: Mapping[str, str],
        cwd: Path,
        on_start: Callable[[int], None] | None = None,
        stdin: bytes | None = None,
    ) -> ProcessResult:
        def started(pgid: int) -> None:
            self._on_pgid(pgid)
            if on_start is not None:
                on_start(pgid)

        return super().run(
            cmd,
            timeout_s=timeout_s,
            log_path=log_path,
            env=env,
            cwd=cwd,
            on_start=started,
            stdin=stdin,
        )


# ---------------------------------------------------------------------------------------- helpers


def parse_spec(raw: JobSpec | Mapping[str, Any] | str | bytes) -> JobSpec:
    """A :class:`JobSpec` from a model, a mapping or JSON text.

    Raises :class:`~torca.contracts.base.ContractVersionError` for another contract major and
    ``ValueError`` (including pydantic's ``ValidationError``) for anything else that is wrong.
    """
    if isinstance(raw, JobSpec):
        return raw
    data = json.loads(raw) if isinstance(raw, str | bytes) else raw
    if not isinstance(data, Mapping):
        raise ValueError("a JobSpec must be a JSON object")
    return JobSpec.model_validate(dict(data))


def _raw_job_key(raw: object) -> str:
    data: object = raw
    if isinstance(raw, str | bytes):
        try:
            data = json.loads(raw)
        except ValueError:
            return "unknown"
    if isinstance(data, Mapping):
        key = data.get("job_key")
        if isinstance(key, str) and key:
            return key
    return "unknown"


def scratch_path(host_cfg: HostConfig) -> Path:
    """``host.toml`` ``scratch``, else ``<data>/work``."""
    if host_cfg.scratch:
        return Path(host_cfg.scratch).expanduser()
    return data_dir() / "work"


def _no_space(exc: BaseException) -> bool:
    if isinstance(exc, OSError) and exc.errno in _NO_SPACE:
        return True
    return _NO_SPACE_TEXT in str(exc).lower()


def _now() -> datetime:
    return datetime.now(UTC)


MAX_CHANGED_FILES = 500
"""A result lists at most this many changed files, the ``"…"`` entry of a cut list included."""


def _changed_files(ws: Workspace, commit: str) -> list[str]:
    """The files ``commit`` changed since it left the job's base commit, sorted and capped.

    A rename lists both paths. A git error leaves the list empty: the result is already pushed.
    """
    try:
        found = ws._paths("--name-only", f"{ws.base_commit}...{commit}")
    except WorkspaceError as exc:
        log.warning("cannot list changed files: %s", get_redactor().redact(str(exc)))
        return []
    # A path that is not UTF-8 cannot go into JSON as it is.
    paths = sorted(p.encode("utf-8", "surrogateescape").decode("utf-8", "replace") for p in found)
    if len(paths) > MAX_CHANGED_FILES:
        paths = [*paths[: MAX_CHANGED_FILES - 1], "…"]
    return paths


# ---------------------------------------------------------------------------------------- publish

PublisherFactory = Callable[[JobSpec], Publisher]
"""Builds the job's publisher from its spec (``publish.publisher`` names it)."""


def _jitter() -> float:
    return random.uniform(*PUBLISH_JITTER_S)  # noqa: S311 - spreads retries, not a secret


@dataclass
class PublishWait:
    """How :func:`publish` waits when the forge cannot serve it now (PUBLISH-RATE-LIMIT).

    ``check_cancel`` raises to end the wait (a cancel); ``alive`` refreshes the job's liveness
    (``meta.json``); ``say`` writes a line to the job's log. ``sleep`` and ``clock`` are the job's,
    so a test's fake clock never really waits.
    """

    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    check_cancel: Callable[[], None] = lambda: None
    alive: Callable[[], None] = lambda: None
    say: Callable[[str], None] = lambda _text: None
    max_wait_s: float = PUBLISH_WAIT_MAX_S
    jitter: Callable[[], float] = _jitter

    def pause(self, seconds: float) -> None:
        """Wait ``seconds`` in steps of :data:`PUBLISH_WAIT_STEP_S`; a cancel ends it at once."""
        end = self.clock() + seconds
        while True:
            self.check_cancel()
            self.alive()
            left = end - self.clock()
            if left <= 0:
                return
            self.sleep(min(left, PUBLISH_WAIT_STEP_S))


@dataclass(frozen=True)
class PublishOutcome:
    """What the publish step decided: the job's outcome and where the result went."""

    outcome: Outcome
    detail: str
    verify: VerifyResult
    published: PublishResult | None = None
    cause: Cause | None = None
    cause_paths: tuple[str, ...] = ()


_VERIFY_TAIL_SLACK = 256
"""Bytes kept free in the verify tail for the command line, the status line and redaction."""


def run_verify(
    spec: JobSpec,
    ws: Workspace,
    *,
    environ: Mapping[str, str],
    pass_env: Sequence[str] = (),
    process_host: ProcessHost | None = None,
    clock: Callable[[], float] = time.monotonic,
    turns: VerifyTurns | None = None,
) -> VerifyResult:
    """Run ``spec.verify.commands`` in the clone, one ``sh -c`` each, until the first failure.

    ``verify.timeout_s`` is the budget for all commands together; a command stopped by it fails.
    Output goes to ``logs/verify.log``; the result's ``tail`` keeps the end of it (redacted).

    With ``turns`` each command first waits for its turn while the host is busy (VERIFY-TURNS);
    that wait does not count towards ``verify.timeout_s`` and whatever ``turns`` raises (a cancel)
    goes through. A command that started is never held back.
    """
    commands = [c for c in spec.verify.commands if c.strip()]
    if not commands:
        return VerifyResult()
    host = process_host or ProcessHost()
    env = scrub_env(environ, runner_env={}, pass_env=pass_env, job_dir=ws.root, keep_home=False)
    deadline = clock() + spec.verify.timeout_s
    chunks: list[str] = []
    passed = True
    failed: tuple[str, str] | None = None
    for cmd in commands:
        left = deadline - clock()
        if left <= 0:
            chunks.append(f"$ {cmd}\n[torca] verify timed out after {spec.verify.timeout_s} s")
            passed = False
            failed = (cmd, "timed out")
            break
        turn = None
        if turns is not None:
            before = clock()
            turn = turns.wait()
            # The wait (and measuring the load) is not part of verify.timeout_s.
            deadline += clock() - before
        try:
            if turn is not None and turn.reason:
                how = "starting anyway" if turn.gave_up else "then went on"
                chunks.append(
                    f"[torca] waited {turn.waited_s:.0f} s for a verify turn "
                    f"(host busy: {turn.reason}); {how}"
                )
            res = host.run(
                ["/bin/sh", "-c", cmd],
                timeout_s=left,
                log_path=ws.logs / VERIFY_LOG,
                env=env,
                cwd=ws.repo,
            )
        finally:
            if turn is not None:
                turn.release()
        out = "\n".join(t.rstrip("\n") for t in (res.stdout_tail, res.stderr_tail) if t.strip())
        # Leave room for the "$ <cmd>" line and the status line: the tail keeps only the end, and
        # the verify-failure pause reads the failing command from it.
        room = VERIFY_TAIL_MAX_BYTES - len(cmd.encode("utf-8")) - _VERIFY_TAIL_SLACK
        chunks.append(f"$ {cmd}\n{truncate_utf8_tail(out, max(room, 0))}".rstrip("\n"))
        if res.timed_out:
            chunks.append(f"[torca] verify timed out after {spec.verify.timeout_s} s")
            passed = False
            failed = (cmd, "timed out")
            break
        if res.exit_code != 0:
            how = f"exit {res.exit_code}" if res.exit_code is not None else f"signal {res.signal}"
            chunks.append(f"[torca] {how}")
            passed = False
            failed = (cmd, how)
            break
    redactor = get_redactor()
    tail = redactor.redact("\n".join(chunks))
    if failed is None:
        return VerifyResult(ran=True, passed=passed, tail=tail)
    return VerifyResult(
        ran=True,
        passed=passed,
        tail=tail,
        failed_command=redactor.redact(failed[0]),
        failed_status=failed[1],
    )


def pr_body(spec: JobSpec, summary_md: str, verify: VerifyResult) -> str:
    """The pull request body: the agent's summary, the verify tail, the ticket reference
    (redacted)."""
    parts = [summary_md.strip() or "_The agent left no summary._"]
    if verify.ran:
        status = "passed" if verify.passed else "failed"
        tail = verify.tail.strip()
        fence = "```"
        while fence in tail:
            fence += "`"
        parts.append(f"### Verify ({status})\n\n{fence}text\n{tail}\n{fence}")
    ref = spec.item.url or f"{spec.item.tracker}:{spec.item.id}"
    parts.append(f"---\nTicket: {ref} (run {spec.run}, `{spec.job_key}`)")
    return get_redactor().redact("\n\n".join(parts))


def _branch_prefix(spec: JobSpec) -> str:
    """``<prefix>`` of the run branch ``<prefix>/<id>-<slug>/r<run>``."""
    parts = spec.branch.rsplit("/", 2)
    return parts[0] if len(parts) == 3 else spec.branch.split("/", 1)[0]


def _call_publisher(
    publisher: Publisher,
    req: PublishRequest,
    ws: Workspace,
    fence: Callable[[], bool],
    branch_prefix: str,
) -> PublishResult:
    """``publisher.publish(req)`` with the keywords this publisher accepts.

    A host-side publisher pushes from the job's workspace: the ``github`` one takes the
    :class:`Workspace` (and the fencing check, the branch prefix and the deny-globs), the ``fake``
    one the clone's path.
    """
    fn = publisher.publish
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        params = {}  # type: ignore[assignment]
    kwargs: dict[str, Any] = {}
    if "workspace" in params:
        wants_ws = "Workspace" in str(params["workspace"].annotation)
        kwargs["workspace"] = ws if wants_ws else ws.repo
    if "fence" in params:
        kwargs["fence"] = fence
    if "branch_prefix" in params:
        kwargs["branch_prefix"] = branch_prefix
    if "deny_globs" in params:
        kwargs["deny_globs"] = DEFAULT_DENY_GLOBS
    return fn(req, **kwargs)


def publish(
    spec: JobSpec,
    ws: Workspace,
    ports: JobPorts,
    publisher: Publisher | None,
    *,
    summary_md: str = "",
    detail: str = "",
    environ: Mapping[str, str] | None = None,
    pass_env: Sequence[str] = (),
    process_host: ProcessHost | None = None,
    verify_turns: VerifyTurns | None = None,
    wait: PublishWait | None = None,
) -> PublishOutcome:
    """Publish a successful job (SPEC §4.5, §9.1 verify rows, §9.2, §10.2, §5.3; R31 F4).

    1. An added file matching the deny-globs, or a commit whose author or committer e-mail is not
       in ``spec.git.allowed_emails``, is ``task_failed`` (nothing is pushed).
    2. ``verify`` runs; on failure ``on_fail`` decides: ``fail`` → ``task_failed`` with no push,
       ``draft_pr`` → a draft pull request carrying the test output, ``ignore`` → as if it passed.
       With ``verify_turns`` each command waits its turn while the host is busy (VERIFY-TURNS).
    3. ``ports.fence()`` right before the push, then the push through ``publisher`` (the run
       branch, or a fast-forward onto ``publish.push_to``, which opens no pull request), the
       ``job.after_push`` fault point, ``ports.fence()`` again and the pull request call. A failed
       fencing check raises :class:`_Fenced` (the caller sends no report).
    4. With ``wait``, a :class:`PublisherUnavailable` (a used-up rate limit, 5xx, unreachable)
       is waited out and the publishing is tried again, without a new verify: until the time the
       forge named plus a few random seconds, else after a pause that doubles from
       :data:`PUBLISH_BACKOFF_S`. A push that went through is not tried again; the fencing check
       runs again before each call. A cancel during the wait raises at once. After
       ``wait.max_wait_s`` in total it is ``infra_failure``.

    A push refused for workflow files is ``task_failed`` with detail ``workflow_push_refused: …``.
    A rejected forge token is ``auth_expired`` with detail ``publisher auth: …``; any other
    publishing error is ``infra_failure``. With no ``publisher`` the commits stay in the workspace
    (``torca dev run-job``); with ``publish.type = "none"`` nothing is pushed either, whatever the
    publisher (a test of a commit that exists already).
    """
    redact = get_redactor().redact
    try:
        ws.check_deny_globs(None, DEFAULT_DENY_GLOBS)
        ws.check_identity()
    except (DeniedFile, IdentityRefused) as exc:
        return PublishOutcome(Outcome.TASK_FAILED, redact(str(exc)), VerifyResult())

    verify = run_verify(
        spec,
        ws,
        environ=os.environ if environ is None else environ,
        pass_env=pass_env,
        process_host=process_host,
        turns=verify_turns,
    )
    draft = spec.publish.draft
    if verify.ran and not verify.passed:
        on_fail = spec.verify.on_fail
        log.warning("job %s: verify failed (on_fail=%s)", spec.job_key, on_fail)
        if on_fail == "fail":
            return PublishOutcome(Outcome.TASK_FAILED, "verify failed", verify)
        if on_fail == "draft_pr":
            draft = True
            detail = "verify failed; published as a draft pull request"
        else:
            detail = "verify failed (ignored)"

    if spec.publish.type == PUBLISH_NONE:
        log.info("job %s: publish type none; nothing is pushed", spec.job_key)
        return PublishOutcome(Outcome.SUCCESS, detail, verify)
    if publisher is None:
        log.info("job %s: no publisher; the commits stay in the workspace", spec.job_key)
        return PublishOutcome(Outcome.SUCCESS, detail, verify)

    want_pr = spec.publish.open_pr and spec.publish.push_to is None
    req = PublishRequest(
        repo=spec.repo,
        branch=spec.branch,
        base=spec.repo.base_branch,
        title=redact(spec.publish.title or spec.item.title),
        body_md=pr_body(spec, summary_md, verify),
        draft=draft,
        labels=list(spec.publish.pr_labels),
        open_pr=False,
        push_to=spec.publish.push_to,
    )

    def fence() -> bool:
        try:
            return bool(ports.fence())
        except Exception as exc:
            log.warning("fencing check failed: %s", redact(str(exc)))
            return False

    prefix = _branch_prefix(spec)
    pushed: PublishResult | None = None
    first_miss: float | None = None
    backoff = PUBLISH_BACKOFF_S
    tries = 1
    while True:
        try:
            if pushed is None:
                if not fence():
                    raise _Fenced("push")
                pushed = _call_publisher(publisher, req, ws, fence, prefix)
                log.info("job %s: pushed %s at %s", spec.job_key, pushed.branch, pushed.commit)
                faults.hit(AFTER_PUSH_FAULT)
            result = pushed
            if want_pr:
                if not fence():
                    raise _Fenced("pull request")
                result = _call_publisher(
                    publisher, req.model_copy(update={"open_pr": True}), ws, fence, prefix
                )
                log.info("job %s: pull request %s", spec.job_key, result.pr_url)
            break
        except PublisherUnavailable as exc:
            text = redact(str(exc))
            if wait is None:
                return PublishOutcome(Outcome.INFRA_FAILURE, f"publish failed: {text}", verify)
            now = wait.clock()
            first_miss = now if first_miss is None else first_miss
            left = wait.max_wait_s - (now - first_miss)
            if left <= 0:
                waited = (now - first_miss) / 60
                return PublishOutcome(
                    Outcome.INFRA_FAILURE,
                    f"publish failed: {text} (gave up after {tries} tries in {waited:.0f} min)",
                    verify,
                )
            if exc.retry_after_s is not None:
                delay = exc.retry_after_s + wait.jitter()
            else:
                delay, backoff = backoff, min(backoff * 2, PUBLISH_BACKOFF_MAX_S)
            delay = min(delay, left)
            at = (_now() + timedelta(seconds=delay)).isoformat(timespec="seconds")
            stage = "pull request" if pushed is not None else "push"
            wait.say(f"publish ({stage}) waits {delay:.0f} s, next try at {at}: {text}")
            wait.pause(delay)
            tries += 1
        except Fenced as exc:
            raise _Fenced("push") from exc
        except PublisherAuthError as exc:
            text = redact(str(exc))
            if not text.startswith(PUBLISHER_AUTH_DETAIL):
                text = f"{PUBLISHER_AUTH_DETAIL} {text}"
            return PublishOutcome(Outcome.AUTH_EXPIRED, text, verify, cause=Cause.PUBLISHER_AUTH)
        except (DeniedFile, IdentityRefused) as exc:
            return PublishOutcome(Outcome.TASK_FAILED, redact(str(exc)), verify)
        except WorkflowPushRefused as exc:
            paths = tuple(redact(p) for p in exc.paths)
            text = f"{WORKFLOW_PUSH_DETAIL} {redact(', '.join(exc.paths))}"
            return PublishOutcome(
                Outcome.TASK_FAILED,
                text,
                verify,
                cause=Cause.WORKFLOW_PUSH_REFUSED,
                cause_paths=paths,
            )
        except (PushRefused, WorkspaceError, PublisherError) as exc:
            return PublishOutcome(
                Outcome.INFRA_FAILURE, f"publish failed: {redact(str(exc))}", verify
            )
    return PublishOutcome(Outcome.SUCCESS, detail, verify, result)


# -------------------------------------------------------------------------------------------- job


def run_job(
    spec: JobSpec | Mapping[str, Any] | str | bytes,
    ports: JobPorts,
    host_cfg: HostConfig,
    *,
    state_dir: Path | None = None,
    scratch: Path | None = None,
    api_grace_s: float = DEFAULT_API_GRACE_S,
    runner_factory: RunnerFactory | None = None,
    publisher_factory: PublisherFactory | None = None,
    git_token: str | SecretValue | None = None,
    environ: Mapping[str, str] | None = None,
    run_ref: str = "",
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> JobResult:
    """Run one job on this host and return its (redacted) result; see the module docstring.

    ``state_dir`` defaults to the torca state folder, ``scratch`` to :func:`scratch_path`.
    ``publisher_factory`` builds the job's publisher (push and pull request); without one a
    successful job leaves its commits in the workspace. ``git_token`` is handed to git through the
    askpass helper for the clone; when it is None and there is a publisher, the publisher's
    ``git_auth`` is used (None for public, local or SSH remotes). ``environ`` is the environment
    processes are scrubbed from (default ``os.environ``). ``run_ref`` goes into the result (the
    Prefect flow run id under Prefect).

    The result has been reported exactly once when this returns. Raises
    :class:`ReportUndelivered` when ``ports.report`` kept failing for ``api_grace_s``, and
    :class:`JobFenced` (nothing reported) when the fencing check failed before publishing.
    """
    job = _Job(
        ports=ports,
        host_cfg=host_cfg,
        state_dir=Path(state_dir) if state_dir is not None else default_state_dir(),
        scratch=Path(scratch) if scratch is not None else scratch_path(host_cfg),
        api_grace_s=api_grace_s,
        runner_factory=runner_factory or default_runner_factory,
        publisher_factory=publisher_factory,
        git_token=git_token,
        environ=dict(os.environ if environ is None else environ),
        run_ref=run_ref,
        sleep=sleep,
        clock=clock,
    )
    return job.run(spec)


_RUNTIME_DIR = "XDG_RUNTIME_DIR"


def _user_runtime_dir(environ: Mapping[str, str]) -> str:
    """The worker's ``XDG_RUNTIME_DIR``, or ``/run/user/<uid>`` when it is unset."""
    return environ.get(_RUNTIME_DIR) or f"/run/user/{os.getuid()}"


def with_user_runtime_dir(argv: list[str], runtime_dir: str, *, keep: bool = False) -> list[str]:
    """``argv`` (a ``systemd-run … -- cmd`` line) with ``XDG_RUNTIME_DIR`` set for systemd-run only.

    ``systemd-run --user`` finds the user manager through ``XDG_RUNTIME_DIR``, which the scrubbed
    job environment does not carry. It is set in front of ``systemd-run`` and, unless ``keep``
    (the host passes it on through ``pass_env``), unset again inside the scope.
    """
    cut = argv.index("--") + 1
    inner = argv[cut:] if keep else ["env", "-u", _RUNTIME_DIR, *argv[cut:]]
    return ["env", f"{_RUNTIME_DIR}={runtime_dir}", *argv[:cut], *inner]


def redact_console(path: Path) -> None:
    """Redact the agent's console log with every resolved secret; fail closed.

    The child redacted it with what it knew. If this second pass fails, the file is replaced by
    :data:`CONSOLE_NOT_REDACTED` (or removed), never kept as the child wrote it.
    """
    try:
        redact_file(path)
    except Exception as exc:  # any failure: the file must not be kept as it is
        log.warning("cannot redact %s: %s", path.name, get_redactor().redact(str(exc)))
        try:
            path.unlink(missing_ok=True)
            fd = os.open(
                path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600
            )
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(CONSOLE_NOT_REDACTED)
        except OSError as exc2:
            log.warning("cannot remove %s: %s", path.name, get_redactor().redact(str(exc2)))


@dataclass
class _Job:
    ports: JobPorts
    host_cfg: HostConfig
    state_dir: Path
    scratch: Path
    api_grace_s: float
    runner_factory: RunnerFactory
    publisher_factory: PublisherFactory | None
    git_token: str | SecretValue | None
    environ: dict[str, str]
    run_ref: str
    sleep: Callable[[float], None]
    clock: Callable[[], float]

    spec: JobSpec | None = None
    ws: Workspace | None = None
    slot: Slot | None = None
    runner: Runner | None = None
    keep_home: bool = False
    verify: VerifyResult = field(default_factory=VerifyResult)
    published: PublishResult | None = None
    changed_files: list[str] = field(default_factory=list)
    cause: Cause | None = None
    """Why the job ended (``JobResult.cause``), set by the step that ended it."""
    cause_paths: list[str] = field(default_factory=list)
    started_at: datetime = field(default_factory=_now)
    events: deque[JobEvent] = field(default_factory=lambda: deque(maxlen=MAX_EVENTS))
    meter: UsageMeter | None = None
    meter_started: float = 0.0
    agent_ran: bool = False

    # ----------------------------------------------------------------------------------- driver

    def run(self, raw: JobSpec | Mapping[str, Any] | str | bytes) -> JobResult:
        try:
            spec = parse_spec(raw)
        except ContractVersionError as exc:
            return self._decline(_raw_job_key(raw), f"contract major mismatch: {exc}")
        except ValueError as exc:
            return self._decline(_raw_job_key(raw), f"invalid JobSpec: {_brief(exc)}")
        self.spec = spec

        refused = disallowed(
            self._remote_url(spec),
            [c.url for c in spec.context_repos],
            spec.mirror_path,
            self.host_cfg.allowed_repos,
        )
        if refused:
            return self._decline(spec.job_key, refused)
        try:
            results = list(self.ports.guards())
        except Exception as exc:
            results = [GuardResult(name="guards", ok=False, detail=f"guards raised: {exc}")]
        bad = [r for r in results if not r.ok and r.hard]
        if bad:
            detail = "; ".join(f"{r.name}: {r.detail}" for r in bad)
            pauses = [r for r in bad if r.code == DECLINE_PAUSED]
            scope = (
                DECLINE_SCOPE_HOST
                if pauses and all(r.scope == DECLINE_SCOPE_HOST for r in pauses)
                else None
            )
            return self._decline(
                spec.job_key,
                f"guard failed: {detail}",
                DECLINE_PAUSED if pauses else None,
                scope,
            )

        self.slot = acquire_slot(self.state_dir, self.host_cfg.limit, spec.job_key)
        if self.slot is None:
            return self._decline(
                spec.job_key, f"no free slot on this host (limit {self.host_cfg.limit})"
            )
        log.info("job %s accepted in slot %d", spec.job_key, self.slot.index)
        self._start_meter()
        self._phase(JobPhase.ACCEPTED)

        outcome, detail, runner_result = Outcome.INFRA_FAILURE, "job did not finish", None
        delivered = False
        fenced: _Fenced | None = None
        result: JobResult | None = None
        try:
            try:
                outcome, detail, runner_result = self._work(spec)
            except (SystemExit, GeneratorExit):
                raise
            except _Fenced as exc:
                fenced = exc
            except BaseException as exc:
                outcome, detail, cause = self._classify(exc)
                self.cause, self.cause_paths = (
                    cause,
                    ([exc.branch] if isinstance(exc, BaseMissing) else []),
                )
                log.log(
                    logging.INFO if outcome is Outcome.CANCELLED else logging.WARNING,
                    "job %s ended %s: %s",
                    spec.job_key,
                    outcome.value,
                    detail,
                )
            if fenced is None:
                result = self._result(spec.job_key, outcome, detail, runner_result)
                delivered = self._report(result)
            else:
                # SPEC §9.2: the run is no longer ours. Log, keep the workspace, report nothing.
                log.warning(
                    "job %s fenced before the %s: nothing reported", spec.job_key, fenced.where
                )
        finally:
            usage = self._stop_meter()
            try:
                self._finish(spec, outcome, delivered, detail=detail, fenced=fenced is not None)
            finally:
                self._record_usage(spec, usage)
        if fenced is not None:
            raise JobFenced(spec.job_key, fenced.where)
        if result is None:  # pragma: no cover - set whenever the job was not fenced
            raise RuntimeError(f"job {spec.job_key} ended without a result")
        if not delivered:
            raise ReportUndelivered(result)
        return result

    def _remote_url(self, spec: JobSpec) -> str:
        """The URL the clone and push use when not a local entry: the publisher's ``remote_url``
        (the gateway for a repos job on a host with a gateway token), else ``repo.url``."""
        if self.publisher_factory is None or not spec.repo.http_path:
            return spec.repo.url
        try:
            publisher = self.publisher_factory(spec)
        except Exception:  # _work builds it again and reports the error
            return spec.repo.url
        remote = getattr(publisher, "remote_url", None)
        return str(remote(spec.repo)) if callable(remote) else spec.repo.url

    def _decline(
        self, job_key: str, reason: str, code: str | None = None, scope: str | None = None
    ) -> JobResult:
        reason = get_redactor().redact(reason)
        log.warning("job %s declined: %s", job_key, reason)
        try:
            self.ports.decline(reason)
        except Exception as exc:
            log.warning("ports.decline failed: %s", get_redactor().redact(str(exc)))
        self.cause, self.cause_paths = (Cause.PAUSED if code == DECLINE_PAUSED else None), []
        result = self._result(job_key, Outcome.DECLINED, reason, None)
        if code is not None:
            result = result.model_copy(update={"decline_reason": code, "decline_scope": scope})
        if not self._report(result):
            raise ReportUndelivered(result)
        return result

    # ------------------------------------------------------------------------------------- work

    def _work(self, spec: JobSpec) -> tuple[Outcome, str, RunnerResult | None]:
        self._phase(JobPhase.PREPARING)
        self._check_runner_credentials(spec)
        publisher = self.publisher_factory(spec) if self.publisher_factory is not None else None
        # Only git sees the publisher's environment (GIT_SSH_COMMAND for repos); the runner's
        # environment is built from self.environ below.
        git_env = getattr(publisher, "git_env", None)
        base_env = {**self.environ, **git_env()} if callable(git_env) else self.environ
        self.ws = ws = Workspace.create(self.scratch, spec, base_env=base_env)
        self._check_cancel()
        if self.git_token is None and publisher is not None:
            self.git_token = publisher.git_auth(spec.repo)
        self._clone(ws, spec, publisher)
        if spec.context_repos:
            # A publisher that borrows tokens per repository (GH-LEASE) gives each its own.
            per_repo = getattr(publisher, "context_auth", None)
            ws.clone_context_repos(
                spec.context_repos,
                self.git_token,
                token_for=per_repo if callable(per_repo) else None,
            )
        self._check_cancel()

        assert self.slot is not None  # noqa: S101 - taken before _work runs
        identity = identity_env(spec.git)
        environ = {
            **self.environ,
            SLOT_ENV: str(self.slot.index),
            JOB_ID_ENV: spec.job_key,
            **identity,
        }
        setup = RunnerSetup(
            name=spec.runner.name,
            type=spec.runner.type,
            state_dir=self.state_dir,
            environ=environ,
            pass_env=(*self.host_cfg.pass_env, SLOT_ENV, JOB_ID_ENV, *identity),
            credentials=spec.runner.credentials,
        )
        self.runner = runner = self.runner_factory(setup)
        creds: CredentialPlan | None = None
        with contextlib.suppress(Exception):
            creds = runner.credentials()
        self.keep_home = bool(creds is not None and creds.keep_home)
        sandbox = self._sandbox_wrap(ws, spec, creds)
        req = RunnerRequest(
            job_key=spec.job_key,
            workspace=ws.repo,
            prompt=spec.prompt,
            model=spec.runner.model,
            limits=spec.runner.limits,
            options=dict(spec.runner.options),
            log_dir=ws.logs,
        )
        # SPEC §6.2 max_workspace_gb: a runaway workspace cancels the runner and fails the job.
        max_gb = self.host_cfg.guards.max_workspace_gb
        watch = None if max_gb is None else SizeWatch(ws.root, int(max_gb * GB), SIZE_WATCH_S)

        def cancel_requested() -> bool:
            return (watch is not None and watch.exceeded) or self.ports.cancel_requested()

        ctx = RunContext(
            process=_AgentProcessHost(ws.record_pgid, sandbox),
            emit=self._emit,
            cancel_requested=cancel_requested if watch is not None else self.ports.cancel_requested,
            log_dir=ws.logs,
            log_sink=getattr(self.ports, "run_log", None),
        )
        self._phase(JobPhase.AGENT_RUNNING)
        res: RunnerResult | None = None
        try:
            if watch is not None:
                watch.start()
            self.agent_ran = True
            res = runner.run(req, ctx)
        except Exception:
            if watch is None or not watch.exceeded:
                raise
        finally:
            # The child redacted the agent's console log with what it knew; this process knows every
            # resolved secret.
            redact_console(ws.logs / CONSOLE_LOG)
            if watch is not None:
                watch.stop()
        if watch is not None and watch.exceeded:
            detail = f"workspace over {max_gb:g} GB"
            log.warning("job %s stopped: %s", spec.job_key, detail)
            self.cause, self.cause_paths = None, []
            return Outcome.INFRA_FAILURE, detail, res
        assert res is not None  # noqa: S101 - runner.run returned or raised
        outcome, detail = res.outcome, res.detail
        self.cause, self.cause_paths = res.cause, list(res.cause_paths)
        if outcome is Outcome.SUCCESS:
            ws.commit_leftovers()
            if not ws.head_changed():
                outcome, detail = Outcome.NO_CHANGES, "the agent finished without changes"
                self.cause, self.cause_paths = None, []
        if outcome is Outcome.SUCCESS:
            self._check_cancel()
            self._phase(JobPhase.PUBLISHING)
            done = publish(
                spec,
                ws,
                self.ports,
                publisher,
                summary_md=res.summary_md,
                detail=detail,
                environ=self.environ,
                pass_env=self.host_cfg.pass_env,
                process_host=ProcessHost(wrap=sandbox),
                verify_turns=self._verify_turns(ws, spec),
                wait=self._publish_wait(ws, spec),
            )
            self.verify, self.published = done.verify, done.published
            outcome, detail = done.outcome, done.detail
            self.cause, self.cause_paths = done.cause, list(done.cause_paths)
            if self.published is not None and self.published.commit:
                self.changed_files = _changed_files(ws, self.published.commit)
        return outcome, detail, res

    def _publish_wait(self, ws: Workspace, spec: JobSpec) -> PublishWait:
        """How this job waits for a forge that cannot serve it now (PUBLISH-RATE-LIMIT): the
        phase stays ``publishing``, ``meta.json`` stays fresh, a cancel ends the wait, and each
        wait goes to the job's log (and the flow run's log)."""

        def alive() -> None:
            try:
                ws.update_meta()  # refreshes updated_at
            except OSError as exc:
                log.warning("could not refresh meta.json while waiting: %s", exc)

        def say(text: str) -> None:
            log.warning("job %s: %s", spec.job_key, text)
            sink = getattr(self.ports, "run_log", None)
            if callable(sink):
                with contextlib.suppress(Exception):
                    sink(f"[torca] {text}")

        return PublishWait(
            sleep=self.sleep,
            clock=self.clock,
            check_cancel=self._check_cancel,
            alive=alive,
            say=say,
        )

    def _verify_turns(self, ws: Workspace, spec: JobSpec) -> VerifyTurns:
        """The verify turns of this host for this job (VERIFY-TURNS): a waiting command still
        stops on a cancel, refreshes ``meta.json`` and writes to ``verify.log``."""
        guards = self.host_cfg.guards
        verify_log = ws.logs / VERIFY_LOG

        def alive() -> None:
            try:
                ws.update_meta()  # refreshes updated_at
            except OSError as exc:
                log.warning("could not refresh meta.json while waiting: %s", exc)

        def say(text: str) -> None:
            log.info("job %s: %s", spec.job_key, text)
            try:
                verify_log.parent.mkdir(parents=True, exist_ok=True)
                with verify_log.open("a", encoding="utf-8") as f:
                    f.write(f"[torca] {text}\n")
            except OSError as exc:
                log.warning("could not write %s: %s", VERIFY_LOG, exc)

        return VerifyTurns(
            self.state_dir,
            busy=HostBusy(guards.busy_above_pct, guards.resume_below_pct, sleep=self.sleep),
            max_wait_s=guards.verify_wait_max_s,
            check_cancel=self._check_cancel,
            alive=alive,
            say=say,
            sleep=self.sleep,
        )

    def _sandbox_wrap(
        self, ws: Workspace, spec: JobSpec, creds: CredentialPlan | None
    ) -> Callable[[list[str]], list[str]] | None:
        """The ``wrap`` for this job's agent and verify processes; None for ``[sandbox] mode =
        "none"``.

        Writable: the workspace, the job tmp, the job's ``logs/`` (runners write their result
        files there) and the job's ``home/`` (verify's ``HOME`` even when the runner keeps the real
        one; it is job-private). The runner's ``CredentialPlan.binds`` are added with ``~``
        expanded, read-only unless ``writable``; a bind that does not exist is skipped. Raises
        :class:`torca.host.sandbox.SandboxError` for a plan that would undo the sandbox.
        """
        cfg = self.host_cfg.sandbox
        if cfg.mode == "none":
            return None
        binds = [Bind(ws.logs, writable=True), Bind(ws.home, writable=True)]
        home = Path(self.environ.get("HOME") or Path.home())
        for hb in creds.binds if creds is not None else []:
            raw = hb.path
            path = home / raw[2:] if raw.startswith("~/") else home if raw == "~" else Path(raw)
            if not path.exists():
                log.warning("job %s: sandbox bind %s does not exist; skipped", spec.job_key, path)
                continue
            binds.append(Bind(path, writable=hb.writable))
        plan = SandboxPlan(
            workspace=ws.repo,
            job_tmp=ws.tmp,
            binds=binds,
            memory_max=cfg.memory_max,
            cpu_quota=cfg.cpu_quota,
            tasks_max=cfg.tasks_max,
        )
        mode = cfg.mode
        unit = "torca-job-" + re.sub(r"[^A-Za-z0-9_.-]+", "-", spec.job_key)[:100]
        runtime_dir = _user_runtime_dir(self.environ)
        keep_runtime_dir = _RUNTIME_DIR in self.host_cfg.pass_env

        def wrap_argv(argv: list[str]) -> list[str]:
            # A unit name per process: a transient scope's name must be unique while it runs.
            out = wrap(mode, plan, argv, unit_name=f"{unit}-{uuid.uuid4().hex[:8]}")
            if mode in ("systemd", "bwrap+systemd"):
                out = with_user_runtime_dir(out, runtime_dir, keep=keep_runtime_dir)
            return out

        return wrap_argv

    def _clone(self, ws: Workspace, spec: JobSpec, publisher: Publisher | None = None) -> None:
        clone_source = getattr(publisher, "clone_source", None)
        url = (
            clone_source(spec.repo, spec.repo.local_path)
            if callable(clone_source)
            else spec.repo.url
        )
        log.info("job %s: cloning from %s", spec.job_key, get_redactor().redact(url))
        delay = CLONE_BACKOFF_S
        for attempt in range(1, CLONE_TRIES + 1):
            try:
                ws.clone(
                    url,
                    self.git_token,
                    spec.repo.base_branch,
                    start_ref=spec.repo.start_ref,
                    mirror=Path(spec.mirror_path).expanduser() if spec.mirror_path else None,
                )
                return
            except TransientGitError as exc:
                if attempt == CLONE_TRIES:
                    raise
                log.warning(
                    "clone try %d of %d failed, retrying in %g s: %s",
                    attempt,
                    CLONE_TRIES,
                    delay,
                    exc,
                )
                self.sleep(delay)
                delay *= 2
                self._check_cancel()
                for child in ws.repo.iterdir():
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    else:
                        child.unlink()

    def _check_runner_credentials(self, spec: JobSpec) -> None:
        """Resolve the runner's ``credentials`` reference before anything is cloned, so a reference
        this worker cannot resolve fails the job at once (``RunnerCredentialsError``)."""
        ref = spec.runner.credentials
        if ref == "host_login":
            return
        try:
            SecretResolver(environ=self.environ).resolve(ref)
        except SecretError as exc:
            raise RunnerCredentialsError(ref, str(exc)) from None

    def _check_cancel(self) -> None:
        if self.ports.cancel_requested():
            raise _Cancelled("cancel requested")

    def _classify(self, exc: BaseException) -> tuple[Outcome, str, Cause | None]:
        text = get_redactor().redact(str(exc))
        if isinstance(exc, _Cancelled | KeyboardInterrupt):
            return Outcome.CANCELLED, f"cancelled: {text}" if text else "cancelled", None
        if not isinstance(exc, Exception):
            # Prefect's TerminationSignal (SIGTERM): a cancel only if one was asked for. A killed
            # worker's process group gets SIGTERM too; that run was lost, not cancelled.
            with contextlib.suppress(Exception):
                if self.ports.cancel_requested():
                    return Outcome.CANCELLED, f"cancelled: {text}" if text else "cancelled", None
            name = type(exc).__name__
            return Outcome.INFRA_FAILURE, f"terminated without a cancel ({name}: {text})", None
        with contextlib.suppress(Exception):
            if self.ports.cancel_requested():
                return Outcome.CANCELLED, f"cancelled ({type(exc).__name__}: {text})", None
        if isinstance(exc, PublisherAuthError):
            if not text.startswith(PUBLISHER_AUTH_DETAIL):
                text = f"{PUBLISHER_AUTH_DETAIL} {text}"
            return Outcome.AUTH_EXPIRED, text, Cause.PUBLISHER_AUTH
        if isinstance(exc, BaseMissing):
            # Retrying cannot make the branch appear: the ticket is blocked at once.
            branch = get_redactor().redact(exc.branch)
            return (
                Outcome.TASK_FAILED,
                f"{BASE_MISSING_DETAIL} base branch {branch!r} does not exist on the remote",
                Cause.BASE_MISSING,
            )
        if isinstance(exc, RunnerCredentialsError):
            return (
                Outcome.TASK_FAILED,
                f"{RUNNER_CREDENTIALS_DETAIL} {text}",
                Cause.RUNNER_CREDENTIALS,
            )
        if isinstance(exc, CredentialLeak):
            return Outcome.INFRA_FAILURE, f"credential found in the workspace: {text}", None
        if _no_space(exc):
            return Outcome.INFRA_FAILURE, f"disk full: {text}", None
        if isinstance(exc, TransientGitError):
            return Outcome.INFRA_FAILURE, f"clone failed after {CLONE_TRIES} tries: {text}", None
        if isinstance(exc, SandboxError):
            return Outcome.INFRA_FAILURE, f"sandbox: {text}", None
        if isinstance(exc, WorkspaceError):
            return Outcome.INFRA_FAILURE, f"workspace: {text}", None
        if isinstance(exc, UnknownPluginError | PluginLoadError):
            return Outcome.INFRA_FAILURE, f"runner: {text}", None
        if isinstance(exc, PublisherError):
            return Outcome.INFRA_FAILURE, f"publisher: {text}", None
        log.exception("unexpected error in job")
        return Outcome.INFRA_FAILURE, f"unexpected {type(exc).__name__}: {text}", None

    # ----------------------------------------------------------------------------------- events

    def _phase(self, phase: JobPhase) -> None:
        if self.ws is not None and phase is not JobPhase.PREPARING:
            try:
                self.ws.set_phase(phase)
            except OSError as exc:
                log.warning("could not record phase %s: %s", phase.value, exc)
        try:
            self.ports.set_phase(phase)
        except Exception as exc:
            log.warning("ports.set_phase failed: %s", get_redactor().redact(str(exc)))

    def _emit(self, kind: str, data: Mapping[str, Any]) -> None:
        """``RunContext.emit``: never raises."""
        try:
            spec = self.spec
            if kind == "agent_started" and self.ws is not None:
                pgid = data.get("pgid")
                if isinstance(pgid, int):
                    self.ws.record_pgid(pgid)
            clean = json.loads(get_redactor().redact(json.dumps(dict(data), default=str)))
            log.info("job event %s: %s", kind, clean)
            if spec is None:
                return
            self.events.append(
                JobEvent(
                    id=uuid.uuid4().hex,
                    type=f"runner.{kind}",
                    ts=_now(),
                    source=f"host:{self.host_cfg.name}",
                    installation=spec.installation,
                    job_key=spec.job_key,
                    item=ItemRef(tracker=spec.item.tracker, id=spec.item.id),
                    project=spec.project,
                    data=clean,
                )
            )
        except Exception as exc:
            log.debug("dropped runner event %s: %s", kind, exc)

    # ----------------------------------------------------------------------------------- result

    def _result(
        self,
        job_key: str,
        outcome: Outcome,
        detail: str,
        res: RunnerResult | None,
    ) -> JobResult:
        from_runner: dict[str, Any] = {}
        if res is not None:
            from_runner = {
                "summary_md": res.summary_md,
                "usage": res.usage,
                "quota": res.quota,
                "windows": res.windows,
            }
        published: dict[str, Any] = {}
        if self.published is not None:
            published = {
                "branch": self.published.branch,
                "commit": self.published.commit,
                "pr_url": self.published.pr_url,
                "changed_files": self.changed_files,
            }
        result = JobResult(
            job_key=job_key,
            run_ref=self.run_ref,
            outcome=outcome,
            detail=detail,
            cause=self.cause,
            cause_paths=self.cause_paths,
            host=self.host_cfg.name,
            worker_version=__version__,
            started_at=self.started_at,
            ended_at=_now(),
            log_path=str(self.ws.logs) if self.ws is not None else None,
            base_commit=self.ws.base_commit if self.ws is not None else None,
            events=list(self.events),
            verify=self.verify,
            **published,
            **from_runner,
        )
        return redact_model(result)

    def _report(self, result: JobResult) -> bool:
        """``ports.report`` with retries for up to ``api_grace_s``; False if it never went
        through."""
        deadline = self.clock() + self.api_grace_s
        delay = REPORT_BACKOFF_S
        while True:
            try:
                self.ports.report(result)
            except Exception as exc:
                text = get_redactor().redact(str(exc))
                if self.clock() + delay > deadline:
                    log.error("could not report %s, giving up: %s", result.job_key, text)
                    return False
                log.warning(
                    "could not report %s, retrying in %g s: %s", result.job_key, delay, text
                )
                self.sleep(delay)
                delay = min(delay * 2, REPORT_BACKOFF_MAX_S)
                continue
            if self.spec is not None:
                self._phase(JobPhase.REPORTED)
            return True

    # ------------------------------------------------------------------------------------ usage

    def _start_meter(self) -> None:
        """Start sampling this process's descendants and the recorded agent group (JOB-USAGE)."""
        self.meter_started = time.monotonic()
        try:
            meter = UsageMeter(
                os.getpid(),
                interval_s=USAGE_INTERVAL_S,
                groups=self._recorded_groups,
                on_sample=self._write_now,
            )
            meter.start()
        except Exception as exc:
            log.warning("could not start the usage meter: %s", exc)
            return
        self.meter = meter

    def _write_now(self, mem_bytes: int) -> None:
        """Keep the tree's present memory use in the job folder, for SLOTS-AUTO."""
        if self.ws is not None:
            write_now(self.ws.root, mem_bytes)

    def _recorded_groups(self) -> list[int]:
        """The agent's process group from ``meta.json`` (the one the clean-up kills), if any."""
        ws = self.ws
        if ws is None:
            return []
        try:
            pgid = ws.read_meta().get("pgid")
        except Exception:
            return []
        return [pgid] if isinstance(pgid, int) and pgid > 1 else []

    def _stop_meter(self) -> tuple[int, float, int | None] | None:
        """``(peak_bytes, cpu_seconds, avg_bytes)`` of the job, or ``None``."""
        meter, self.meter = self.meter, None
        if meter is None:
            return None
        try:
            peak, cpu = meter.stop()
            if meter.samples == 0:
                log.warning("no usage sample of the job succeeded; nothing recorded")
                return None
            return peak, cpu, meter.avg_bytes
        except Exception as exc:
            log.warning("could not stop the usage meter: %s", exc)
            return None

    def _record_usage(self, spec: JobSpec, usage: tuple[int, float, int | None] | None) -> None:
        """Write the job's usage record when its agent ran; never raises."""
        if usage is None or not self.agent_ran:
            return
        peak, cpu, avg = usage
        try:
            UsageStore(self.state_dir).record_job(
                spec.project,
                peak_bytes=peak,
                cpu_seconds=cpu,
                duration_s=max(0.0, time.monotonic() - self.meter_started),
                avg_bytes=avg,
                repo=spec.repo.url,
            )
        except Exception as exc:
            log.warning("could not record the usage of %s: %s", spec.job_key, exc)

    # ---------------------------------------------------------------------------------- finally

    def _finish(
        self,
        spec: JobSpec,
        outcome: Outcome,
        delivered: bool,
        *,
        detail: str = "",
        fenced: bool = False,
    ) -> None:
        ws = self.ws
        if ws is not None:
            self._kill_agent(ws)
            if spec.after_job:
                try:
                    env = scrub_env(
                        self.environ,
                        runner_env={},
                        pass_env=self.host_cfg.pass_env,
                        job_dir=ws.root,
                        keep_home=False,
                    )
                    ws.run_after_job(
                        spec.after_job, env, slot=self.slot.index if self.slot else None
                    )
                except Exception as exc:
                    log.warning("after_job failed: %s", get_redactor().redact(str(exc)))
            policy = spec.cleanup
            if not delivered:
                # The result never reached the Bridge (or the run was fenced): keep the clone.
                policy = policy.model_copy(update={"delete_repo_on": []})
            try:
                ws.cleanup_stage1(outcome, policy, keep_home=self.keep_home)
            except Exception as exc:
                log.warning("clean-up stage 1 failed: %s", get_redactor().redact(str(exc)))
            try:
                if delivered:
                    ws.set_phase(JobPhase.REPORTED)
                elif fenced:
                    ws.update_meta(fenced=True, report_delivered=False)
                else:
                    ws.update_meta(report_delivered=False)
            except Exception as exc:
                log.warning("could not write the final phase: %s", exc)
        # A runner plug-in may set no cause yet: its text then counts, as for the Bridge's policy.
        cause, _ = cause_of(self.cause, self.cause_paths, detail)
        if outcome is Outcome.AUTH_EXPIRED and cause is not Cause.PUBLISHER_AUTH:
            # The agent's login (SPEC §9.1). A rejected forge token is not this runner's problem.
            self._set_auth_flag(spec.runner.name, spec.runner.credentials)
        if self.slot is not None:
            self.slot.release()

    def _kill_agent(self, ws: Workspace) -> None:
        try:
            pgid = ws.read_meta().get("pgid")
        except (OSError, ValueError):
            return
        if isinstance(pgid, int) and pgid > 1:
            try:
                if kill_group(pgid):
                    log.warning("killed the agent's surviving process group %d", pgid)
            except (OSError, ValueError) as exc:
                log.warning("could not kill process group %d: %s", pgid, exc)

    def _set_auth_flag(self, name: str, credentials: str = "host_login") -> None:
        """The sticky per-machine auth flag (SPEC §9.1): the guards' one, and the runner's own
        flag file when it has one (``claude_agent``: ``<state_dir>/auth_failed/<name>``)."""
        try:
            mark_auth_failed(self.state_dir, auth_key(name, credentials))
        except OSError as exc:
            log.warning("could not set the auth flag of %s: %s", name, exc)
        flag = getattr(self.runner, "auth_flag", None)
        if isinstance(flag, Path):
            try:
                flag.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                flag.write_text(_now().isoformat() + "\n", encoding="utf-8")
            except OSError as exc:
                log.warning("could not write %s: %s", flag, exc)
        log.warning("runner %s lost its login on this host; log in again", name)


def _brief(exc: ValueError) -> str:
    if isinstance(exc, ValidationError):
        return "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or 'spec'}: {e['msg']}" for e in exc.errors()
        )
    return str(exc)
