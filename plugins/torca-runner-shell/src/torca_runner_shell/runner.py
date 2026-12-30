"""The ``shell`` runner (SPEC §5.2): bring your own agent as any command.

``options.command`` is the agent's argv (a list; no shell is involved unless the operator writes
``["bash", "-c", "…"]``). It runs through ``ctx.process`` in the workspace, with the scrubbed
environment plus:

=====================  ===================================================================
``TORCA_PROMPT_FILE``  the prompt, as a UTF-8 file
``TORCA_WORKSPACE``    the repository checkout (also the working directory)
``TORCA_RESULT_FILE``  where the command may write its result (``torca.shellresult/1``)
``TORCA_MODEL``        the job's model, or empty
``TORCA_TIMEOUT_S``    the job's time limit in seconds
=====================  ===================================================================

The result file is JSON::

    {"schema": "torca.shellresult/1", "outcome": "success", "detail": "…", "summary_md": "…",
     "usage": {"input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0, "turns": 1},
     "quota": {"resets_at": "2026-12-17T18:00:00Z", "utilization": 0.97}}

Every key but ``outcome`` is optional. A valid file decides the outcome (unless torca stopped the
command at the time limit or on cancel); a malformed one is an ``infra_failure``
(``bad result file: …``); without one the outcome comes from
:func:`torca_runner_shell.classify.classify` and the ``shell`` pattern table.

Each output line that starts with ``TORCA_PROGRESS `` is sent as a ``progress`` event (its text,
at most :data:`PROGRESS_MAX_CHARS` characters).
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import signal
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from torca.contracts.parts import QuotaKind
from torca.host.process import ProcessResult, scrub_env
from torca.plugins import (
    CredentialPlan,
    Outcome,
    QuotaSignal,
    QuotaWindow,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    SecretResolver,
    SecretValue,
    Usage,
)
from torca_runner_shell.classify import classify, load_patterns, parse_reset

__all__ = [
    "AGENT_LOG",
    "PROGRESS_MAX_CHARS",
    "PROGRESS_PREFIX",
    "PROMPT_FILE",
    "RESULT_FILE",
    "RESULT_SCHEMA",
    "ShellOptions",
    "ShellResultFile",
    "ShellRunner",
]

RESULT_SCHEMA = "torca.shellresult/1"
AGENT_LOG = "agent.log"
PROMPT_FILE = "prompt.md"
RESULT_FILE = "shellresult.json"
PROGRESS_PREFIX = "TORCA_PROGRESS "
PROGRESS_MAX_CHARS = 200
RESULT_MAX_BYTES = 1024 * 1024
"""A larger result file is malformed."""

_POLL_S = 0.25
_CANCEL_GRACE_S = 10.0
_TAIL_CHARS = 8 * 1024
_CONFIG_ONLY = frozenset({"keep_home", "env"})
"""Options that decide what the command may access: a job's options cannot set them."""


# ---------------------------------------------------------------------------------------- models


class _ShellAccess(BaseModel):
    """What the command may access. Read from the runner's config only, never from a job.

    ``keep_home`` runs the command with the service user's real ``HOME`` (for an agent tool that
    keeps its own login there); ``env`` maps variable names to secret references (``env:NAME`` or
    ``file:PATH``) that are resolved into the command's environment.
    """

    model_config = ConfigDict(extra="ignore")

    keep_home: bool = False
    env: dict[str, str] = Field(default_factory=dict)


class ShellOptions(_ShellAccess):
    """The runner's options (``[runners.<name>].options``); other keys are ignored."""

    command: list[str] = Field(min_length=1)


class _ResultUsage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    cost_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    turns: int | None = Field(default=None, ge=0)


class _ResultQuota(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resets_at: datetime | None = None
    utilization: float | None = Field(default=None, ge=0, allow_inf_nan=False)


ResultOutcome = Literal[
    "success",
    "no_changes",
    "task_failed",
    "timeout",
    "infra_failure",
    "quota_exhausted",
    "auth_expired",
]
"""What a command may report; ``declined`` and ``cancelled`` are torca's own."""


class ShellResultFile(BaseModel):
    """``torca.shellresult/1``: what the agent command reports about its run."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    schema_: Literal["torca.shellresult/1"] | None = Field(default=None, alias="schema")
    outcome: ResultOutcome
    detail: str = ""
    summary_md: str = ""
    usage: _ResultUsage = Field(default_factory=_ResultUsage)
    quota: _ResultQuota | None = None


# ---------------------------------------------------------------------------------------- runner


class ShellRunner:
    """Runs one agent command per job (SPEC §5.2, R28).

    ``config`` is the runner's ``[runners.<name>]`` table (its ``options`` are read) or the options
    themselves; a job's ``options`` override it key by key, except ``keep_home`` and ``env``, which
    only the config sets. ``environ`` is the environment the
    command's is scrubbed from (default ``os.environ``); ``pass_env`` names variables of it to keep.
    ``state_dir`` is accepted for the worker's constructor call and not used.
    """

    PLUGIN_NAME: ClassVar[str] = "shell"
    provider: ClassVar[str] = "shell"

    def __init__(
        self,
        name: str = "shell",
        config: Mapping[str, Any] | BaseModel | None = None,
        secrets: SecretResolver | None = None,
        *,
        state_dir: Path | None = None,
        environ: Mapping[str, str] | None = None,
        pass_env: Sequence[str] = (),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        raw = config.model_dump() if isinstance(config, BaseModel) else dict(config or {})
        opts = raw.get("options")
        self.name = name
        self._options: dict[str, Any] = dict(opts) if isinstance(opts, Mapping) else raw
        self._environ = os.environ if environ is None else environ
        self._secrets = secrets or SecretResolver(environ=self._environ)
        self._pass_env = tuple(pass_env)
        self._clock = clock or (lambda: datetime.now(UTC))
        self.last_pgid: int | None = None

    def _resolve_options(self, job: Mapping[str, Any] | None = None) -> ShellOptions:
        allowed = {k: v for k, v in (job or {}).items() if k not in _CONFIG_ONLY}
        return ShellOptions.model_validate({**self._options, **allowed})

    def credentials(self) -> CredentialPlan:
        """``keep_home`` and the ``env`` secret references of the configured options."""
        try:
            # Not ShellOptions: the config may lack ``command``, which then comes with the job.
            opts = _ShellAccess.model_validate(self._options)
        except ValidationError:
            return CredentialPlan()
        return CredentialPlan(keep_home=opts.keep_home, env=dict(opts.env))

    def probe(self) -> RunnerProbe:
        """Available when ``options.command[0]`` is found on ``PATH``; login cannot be told.

        Built without its config (the job flow's runner, whose options arrive with the job), the
        runner cannot tell: it answers available, and :meth:`run` finds a missing command.
        """
        if "command" not in self._options:
            return RunnerProbe(
                available=True, detail="options.command arrives with the job; checked at run time"
            )
        try:
            opts = self._resolve_options()
        except ValidationError as exc:
            return RunnerProbe(available=False, detail=f"invalid shell options: {_brief(exc)}")
        exe = opts.command[0]
        found = shutil.which(exe, path=self._environ.get("PATH"))
        if found is None:
            return RunnerProbe(available=False, detail=f"{exe!r} not found on PATH")
        return RunnerProbe(available=True, authenticated=None, detail=f"command {found}")

    # -------------------------------------------------------------------------------------- run

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        """Run the command once and map its result file or exit status to a result."""
        try:
            opts = self._resolve_options(req.options)
        except ValidationError as exc:
            return RunnerResult(
                outcome=Outcome.TASK_FAILED,
                detail=f"invalid shell options: {_brief(exc)}",
                error_kind="invalid_options",
            )
        log_dir = req.log_dir
        log_dir.mkdir(parents=True, exist_ok=True)
        prompt_file = log_dir / PROMPT_FILE
        result_file = log_dir / RESULT_FILE
        result_file.unlink(missing_ok=True)
        prompt_file.write_text(req.prompt, encoding="utf-8")
        try:
            env = self._env(req, opts, prompt_file, result_file)
        except ValueError as exc:  # an unresolvable secret reference (SecretError)
            return RunnerResult(
                outcome=Outcome.AUTH_EXPIRED,
                detail=f"credential not available: {exc}",
                error_kind="no_credential",
            )

        log_path = log_dir / AGENT_LOG
        progress = _ProgressReader(log_path, ctx.emit)
        stop = threading.Event()
        cancelled = threading.Event()
        pgid_box: list[int] = []

        def on_start(pgid: int) -> None:
            pgid_box.append(pgid)
            self.last_pgid = pgid
            with contextlib.suppress(Exception):
                ctx.emit("agent_started", {"pgid": pgid})

        def watch() -> None:
            cancel_sent: float | None = None
            while not stop.wait(_POLL_S):
                progress.poll()
                if not pgid_box:
                    continue
                if cancel_sent is None and _cancel_requested(ctx):
                    cancelled.set()
                    cancel_sent = time.monotonic()
                    _signal_group(pgid_box[0], signal.SIGTERM)
                elif cancel_sent is not None and time.monotonic() - cancel_sent > _CANCEL_GRACE_S:
                    _signal_group(pgid_box[0], signal.SIGKILL)
                    cancel_sent = float("inf")

        watcher = threading.Thread(target=watch, name=f"torca-shell-{req.job_key}", daemon=True)
        watcher.start()
        proc: ProcessResult
        try:
            proc = ctx.process.run(
                opts.command,
                timeout_s=req.limits.timeout_s,
                log_path=log_path,
                env=env,
                cwd=req.workspace,
                on_start=on_start,
            )
        except OSError as exc:
            return RunnerResult(
                outcome=Outcome.INFRA_FAILURE,
                detail=f"could not start {opts.command[0]!r}: {exc.strerror or exc}",
                error_kind="spawn_failed",
            )
        finally:
            stop.set()
            watcher.join(timeout=5)
            progress.poll(final=True)

        return self._result(proc, result_file, req, cancelled=cancelled.is_set())

    def _result(
        self, proc: ProcessResult, result_file: Path, req: RunnerRequest, *, cancelled: bool
    ) -> RunnerResult:
        exit_info: dict[str, Any] = {
            "exit_code": proc.exit_code,
            "signal": proc.signal,
            "timed_out": proc.timed_out,
        }
        if cancelled:
            return RunnerResult(
                outcome=Outcome.CANCELLED, detail="the job was cancelled", raw=exit_info
            )
        if proc.timed_out:
            return RunnerResult(
                outcome=Outcome.TIMEOUT,
                detail=f"the agent command was stopped after {req.limits.timeout_s} s",
                error_kind="timeout",
                raw=exit_info,
            )
        tail = proc.stderr_tail[-_TAIL_CHARS:] + "\n" + proc.stdout_tail[-_TAIL_CHARS:]
        try:
            parsed = _read_result_file(result_file)
        except ValueError as exc:
            return RunnerResult(
                outcome=Outcome.INFRA_FAILURE,
                detail=f"bad result file: {exc}",
                error_kind="bad_result_file",
                raw=exit_info,
            )
        if parsed is not None:
            return self._from_file(parsed, tail, exit_info)

        outcome, detail = classify(proc.exit_code, proc.timed_out, tail, load_patterns("shell"))
        quota = None
        if outcome is Outcome.QUOTA_EXHAUSTED:
            quota = QuotaSignal(
                kind=QuotaKind.RATE_LIMIT, resets_at=parse_reset(tail, self._clock())
            )
        return RunnerResult(
            outcome=outcome,
            detail=detail,
            quota=quota,
            error_kind=None if outcome is Outcome.SUCCESS else "exit_status",
            raw=exit_info,
        )

    def _from_file(
        self, parsed: ShellResultFile, tail: str, exit_info: dict[str, Any]
    ) -> RunnerResult:
        outcome = Outcome(parsed.outcome)
        usage = Usage(
            tokens_in=parsed.usage.input_tokens,
            tokens_out=parsed.usage.output_tokens,
            cost_usd=parsed.usage.cost_usd,
            turns=parsed.usage.turns,
        )
        q = parsed.quota
        resets_at = _utc(q.resets_at) if q is not None else None
        windows: list[QuotaWindow] = []
        if q is not None and q.utilization is not None:
            windows.append(
                QuotaWindow(window=self.name, utilization=q.utilization, resets_at=resets_at)
            )
        signal_: QuotaSignal | None = None
        if outcome is Outcome.QUOTA_EXHAUSTED:
            if resets_at is None:
                resets_at = parse_reset(parsed.detail + "\n" + tail, self._clock())
            signal_ = QuotaSignal(kind=QuotaKind.RATE_LIMIT, resets_at=resets_at)
        return RunnerResult(
            outcome=outcome,
            detail=parsed.detail or f"the agent command reported {outcome.value}",
            summary_md=parsed.summary_md,
            usage=usage,
            quota=signal_,
            windows=windows,
            error_kind="result_file",
            raw={**exit_info, "result": parsed.model_dump(mode="json", by_alias=True)},
        )

    def _env(
        self, req: RunnerRequest, opts: ShellOptions, prompt_file: Path, result_file: Path
    ) -> dict[str, str]:
        runner_env: dict[str, str | SecretValue] = {
            name: self._secrets.resolve(ref) for name, ref in opts.env.items()
        }
        runner_env.update(
            {
                "TORCA_PROMPT_FILE": str(prompt_file),
                "TORCA_WORKSPACE": str(req.workspace),
                "TORCA_RESULT_FILE": str(result_file),
                "TORCA_MODEL": req.model or "",
                "TORCA_TIMEOUT_S": str(req.limits.timeout_s),
            }
        )
        return scrub_env(
            self._environ,
            runner_env=runner_env,
            pass_env=self._pass_env,
            job_dir=req.log_dir.parent,
            keep_home=opts.keep_home,
        )


# --------------------------------------------------------------------------------------- helpers


class _ProgressReader:
    """Reads the agent log as it grows and emits each ``TORCA_PROGRESS`` line."""

    def __init__(self, path: Path, emit: Callable[[str, Mapping[str, Any]], None]) -> None:
        self._path = path
        self._emit = emit
        # The log is appended to; lines of an earlier run in the same folder are not this run's.
        try:
            self._offset = path.stat().st_size
        except FileNotFoundError:
            self._offset = 0
        self._lock = threading.Lock()

    def poll(self, *, final: bool = False) -> None:
        with self._lock:
            try:
                with self._path.open("rb") as f:
                    f.seek(self._offset)
                    data = f.read()
            except FileNotFoundError:
                return
            end = len(data) if final else data.rfind(b"\n") + 1
            self._offset += end
            for raw in data[:end].splitlines():
                line = raw.decode("utf-8", errors="replace")
                if line.startswith(PROGRESS_PREFIX):
                    text = line[len(PROGRESS_PREFIX) :].strip()[:PROGRESS_MAX_CHARS]
                    with contextlib.suppress(Exception):  # a broken sink must not end the run
                        self._emit("progress", {"text": text})


def _read_result_file(path: Path) -> ShellResultFile | None:
    """The parsed result file, ``None`` when there is none; ValueError when it is malformed."""
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return None
    if size > RESULT_MAX_BYTES:
        raise ValueError(f"larger than {RESULT_MAX_BYTES} bytes")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"not JSON: {exc}") from None
    if not isinstance(data, dict):
        raise ValueError("not a JSON object")
    try:
        return ShellResultFile.model_validate(data)
    except ValidationError as exc:
        raise ValueError(_brief(exc)) from None


def _utc(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _cancel_requested(ctx: RunContext) -> bool:
    try:
        return bool(ctx.cancel_requested())
    except Exception:
        return False


def _signal_group(pgid: int, sig: signal.Signals) -> None:
    if pgid > 1 and pgid != os.getpgrp():
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, sig)


def _brief(exc: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(p) for p in e['loc']) or 'value'}: {e['msg']}" for e in exc.errors()
    )
