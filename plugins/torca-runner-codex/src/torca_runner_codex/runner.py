"""The ``codex_cli`` runner (R28): Codex CLI headless, on the service user's own ``codex login``.

``codex exec --json`` prints its events on stdout, but a
:class:`~torca.runners.stream.StreamRunner` child reports in files. So this module is also that
child: ``python -m torca_runner_codex.runner LOG_DIR -- codex exec …`` runs Codex (same process
group, prompt on its stdin), writes redacted ``events.jsonl`` and ``progress.jsonl`` while it runs
and ``result.json`` at the end. torca never copies or stores the login.

The mapping (first matching row wins):

====================================================  ====================  =====================
Evidence                                              Outcome               ``error_kind``
====================================================  ====================  =====================
time limit / cancel                                   TIMEOUT / CANCELLED
Codex could not be started                            INFRA_FAILURE         ``spawn_failed``
failure: usage limit, billing, rate limit             QUOTA_EXHAUSTED       ``usage_limit``,
                                                                            ``billing``,
                                                                            ``rate_limit``
failure: 401, 403, not logged in, refresh token       AUTH_EXPIRED          ``auth``
failure: 5xx, overloaded, stream disconnected         INFRA_FAILURE         ``overloaded``,
                                                                            ``server_error``
failure: sandbox denied                               TASK_FAILED           ``permission_denied``
``turn.failed``, anything else                        TASK_FAILED           ``turn_failed``
no ``turn.completed`` and no ``turn.failed``          INFRA_FAILURE         ``no_result``
a command with status ``declined``                    TASK_FAILED           ``permission_denied``
``turn.completed``                                    SUCCESS
====================================================  ====================  =====================

A *failure* is the message of ``turn.failed``. Without any terminal event, the last ``error`` event
(else stderr, if Codex exited with an error) is read for the quota, auth and server rows only.

The event format is from the Codex sources and documentation, not yet from a real capture; see
``docs/runner-codex.md`` of this package.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import IO, Any, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost, scrub_env
from torca.plugins import (
    CredentialPlan,
    HomeBind,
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
    auth_flag_name,
)
from torca.redact import get_redactor
from torca.runners.stream import (
    PROGRESS_INTERVAL_S,
    SetupFailed,
    Side,
    StreamEnd,
    StreamEvidence,
    StreamRunner,
    no_result,
)

__all__ = ["CodexCliRunner", "CodexEvidence", "Collector", "main"]

RepoSettings = Literal["ignore", "instructions_only", "allow"]

_KEY_VARS = ("OPENAI_API_KEY", "CODEX_API_KEY")
# The stub binary's switches (tests/fixtures/bin/codex); only tests set them.
_TEST_ENV = ("TORCA_TEST_CODEX_FIXTURE", "TORCA_TEST_CODEX_RECORD", "TORCA_TEST_CODEX_VERSION")
_SUMMARY_MAX_CHARS = 16 * 1024
_MESSAGE_MAX_CHARS = 1000
_VERSION_TIMEOUT_S = 10.0
_DRAIN_S = 5.0
_DEEP_PROBE_PROMPT = "Reply with exactly the word OK and nothing else. Do not run any commands."

_HOST_HINT = (
    "log in again as the service user on this host (run `codex login`), then run "
    "`torca worker check --probe`"
)
_KEY_HINT = (
    "replace the API key the runner's `credentials` reference points to, then run "
    "`torca worker check --probe`"
)
_REPO_SETTINGS_NOTE = (
    "repo_settings: ignore and instructions_only use a per-job CODEX_HOME, allow uses the user's "
    "Codex home; not yet verified against a real Codex"
)

# (pattern, outcome, error_kind, quota kind); the first match wins.
_FAILURES: tuple[tuple[str, Outcome, str, QuotaKind | None], ...] = (
    (r"hit your usage limit", Outcome.QUOTA_EXHAUSTED, "usage_limit", QuotaKind.USAGE_WINDOW),
    (
        r"quota exceeded|out of credits|spend limit",
        Outcome.QUOTA_EXHAUSTED,
        "billing",
        QuotaKind.BILLING,
    ),
    (
        r"status 429|rate.?limit|too many requests",
        Outcome.QUOTA_EXHAUSTED,
        "rate_limit",
        QuotaKind.RATE_LIMIT,
    ),
    (
        r"status 40[13]\b|401 unauthorized|not logged in|refresh.?token|sign(ing)? in again",
        Outcome.AUTH_EXPIRED,
        "auth",
        None,
    ),
    (r"overloaded|high demand", Outcome.INFRA_FAILURE, "overloaded", QuotaKind.OVERLOADED),
    (r"status 5\d\d|stream disconnected", Outcome.INFRA_FAILURE, "server_error", None),
    (r"sandbox denied", Outcome.TASK_FAILED, "permission_denied", None),
)


class CodexCliConfig(BaseModel):
    """``[runners.<name>]`` of type ``codex_cli`` (the keys this runner reads)."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    credentials: str = "host_login"
    """``host_login`` (the service user's ``codex login``) or a secret reference to an API key."""


class CodexCliJobOptions(BaseModel):
    """``JobSpec.runner.options`` for ``codex_cli``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    repo_settings: RepoSettings = "ignore"
    permission_mode: str = ""
    """Filled in by job resolution for every runner; Codex has no use for it."""
    codex_path: str = "codex"


class _Open(BaseModel):
    """Codex's own objects: every field is kept, so ``RunnerResult.raw`` shows what was written."""

    model_config = ConfigDict(extra="allow")


class CodexUsage(_Open):
    """``usage`` of Codex's ``turn.completed``."""

    input_tokens: Side[int] = None
    cached_input_tokens: Side[int] = None
    output_tokens: Side[int] = None
    cache_write_input_tokens: Side[int] = None


class CodexWindow(_Open):
    """One window of the rollout file's ``rate_limits``."""

    used_percent: Side[float] = None
    window_minutes: Side[int] = None
    resets_at: Side[int | float] = None


class CodexRateLimits(_Open):
    """The rollout file's last ``rate_limits``."""

    primary: Side[CodexWindow] = None
    secondary: Side[CodexWindow] = None


class CodexEvidence(StreamEvidence):
    """``result.json`` of the ``codex_cli`` child: written by :func:`main`, read by the runner."""

    thread_id: Side[str] = None
    completed: bool = False
    failed: str | None = None
    errors: list[str] = Field(default_factory=list)
    usage: Side[CodexUsage] = None
    turns: int = 0
    summary: str = ""
    declined: int = 0
    codex_version: Side[str] = None
    spawn_error: str | None = None
    rate_limits: Side[CodexRateLimits] = None

    def raw(self) -> dict[str, JsonValue]:
        """The evidence as written (only the keys the file had)."""
        return self.model_dump(mode="json", exclude_unset=True)


class CodexCliRunner(StreamRunner[CodexEvidence]):
    """Runs one ``codex exec`` session per job.

    The arguments are those of :class:`~torca.runners.claude_agent.runner.ClaudeAgentRunner`.
    """

    PLUGIN_NAME = "codex_cli"
    provider: ClassVar[str] = "openai"
    TESTED_VERSIONS: ClassVar[str] = "==0.178.0"

    ConfigModel: ClassVar[type[BaseModel]] = CodexCliConfig
    OptionsModel: ClassVar[type[BaseModel]] = CodexCliJobOptions
    evidence_model = CodexEvidence

    def __init__(
        self,
        name: str = "codex",
        config: Mapping[str, Any] | BaseModel | None = None,
        secrets: SecretResolver | None = None,
        *,
        state_dir: Path | None = None,
        environ: Mapping[str, str] | None = None,
        pass_env: Sequence[str] = (),
        python: str | None = None,
        progress_interval_s: float = PROGRESS_INTERVAL_S,
    ) -> None:
        raw = config.model_dump() if isinstance(config, BaseModel) else dict(config or {})
        self.name = name
        self.config = CodexCliConfig.model_validate(raw)
        self._environ = os.environ if environ is None else environ
        self._secrets = secrets or SecretResolver(environ=self._environ)
        self._state_dir = state_dir
        self._pass_env = tuple(pass_env)
        self._python = python or sys.executable
        self.progress_interval_s = progress_interval_s

    # ----------------------------------------------------------------------------------- basics

    @property
    def _host_login(self) -> bool:
        return self.config.credentials == "host_login"

    @property
    def _user_codex_home(self) -> Path:
        custom = self._environ.get("CODEX_HOME")
        if custom:
            return Path(custom)
        return Path(self._environ.get("HOME") or Path.home()) / ".codex"

    @property
    def auth_flag(self) -> Path:
        """The sticky auth flag file of this runner on this machine (SPEC §9.1)."""
        base = self._state_dir
        if base is None:
            # Same default as torca.paths.state_dir(); plug-ins do not import torca.paths.
            xdg = self._environ.get("XDG_STATE_HOME", "")
            root = Path(xdg) if os.path.isabs(xdg) else Path.home() / ".local" / "state"
            base = root / "torca"
        return base / "auth_failed" / auth_flag_name(self.name, self.config.credentials)

    def credentials(self) -> CredentialPlan:
        """``host_login``: the real ``HOME`` with a writable ``~/.codex`` (Codex refreshes its
        tokens in place). A secret reference: that key as ``OPENAI_API_KEY``."""
        if self._host_login:
            return CredentialPlan(keep_home=True, binds=[HomeBind(path="~/.codex", writable=True)])
        return CredentialPlan(env={"OPENAI_API_KEY": self.config.credentials})

    # ------------------------------------------------------------------------------------ probe

    def probe(self, *, deep: bool = False) -> RunnerProbe:
        """``codex --version`` and whether a credential is there. ``deep`` runs one tiny prompt
        (and ignores the sticky auth flag, so that it can be cleared)."""
        version = self._version()
        if version is None:
            return RunnerProbe(
                available=False, detail="`codex --version` failed; is the Codex CLI on PATH?"
            )
        if deep:
            probe = self._deep_probe(version)
        else:
            present, detail = self._credential_present()
            if self.auth_flag.exists():
                present, detail = False, f"login failed on this host; {self._hint}"
            probe = RunnerProbe(
                available=True, version=version, authenticated=present, detail=detail
            )
        notes = [probe.detail, _REPO_SETTINGS_NOTE, self.version_warning(version)]
        return probe.model_copy(update={"detail": "; ".join(n for n in notes if n)})

    @property
    def _hint(self) -> str:
        return _HOST_HINT if self._host_login else _KEY_HINT

    def _version(self) -> str | None:
        cli = shutil.which("codex", path=self._environ.get("PATH"))
        if cli is None:
            return None
        keep = ("PATH", "HOME", "LANG", *_TEST_ENV)
        return _cli_version(cli, {k: v for k, v in self._environ.items() if k in keep})

    def _credential_present(self) -> tuple[bool, str]:
        if not self._host_login:
            try:
                self._secrets.resolve(self.config.credentials)
            except ValueError as exc:  # SecretError; its message never holds the value
                return False, f"API key not available: {exc}"
            return True, f"API key from {self.config.credentials} (not checked with a model call)"
        auth = self._user_codex_home / "auth.json"
        if not auth.exists():
            return False, f"not logged in to Codex (no {auth}); {_HOST_HINT}"
        return True, "Codex login found (not checked with a model call)"

    def _deep_probe(self, version: str) -> RunnerProbe:
        with tempfile.TemporaryDirectory(prefix="torca-probe-") as tmp:
            work = Path(tmp) / "work"
            work.mkdir()
            req = RunnerRequest(
                job_key="probe",
                workspace=work,
                prompt=_DEEP_PROBE_PROMPT,
                limits=Limits(timeout_s=120),
                log_dir=Path(tmp) / "logs",
            )
            ctx = RunContext(
                process=ProcessHost(),
                emit=lambda _kind, _data: None,
                cancel_requested=lambda: False,
                log_dir=req.log_dir,
            )
            res = self.run(req, ctx)
        authenticated = {
            Outcome.SUCCESS: True,
            Outcome.QUOTA_EXHAUSTED: True,
            Outcome.AUTH_EXPIRED: False,
        }.get(res.outcome)
        return RunnerProbe(
            available=True, version=version, authenticated=authenticated, detail=res.detail
        )

    # -------------------------------------------------------------------------------------- run

    def codex_argv(self, req: RunnerRequest) -> list[str]:
        """The ``codex`` command line; ``-`` reads the prompt from stdin."""
        opts = self._options(req)
        argv = [opts.codex_path, "exec", "--json", "--sandbox", "workspace-write"]
        argv += ["-c", 'approval_policy="never"', "--skip-git-repo-check"]
        if opts.repo_settings != "allow":
            argv.append("--ignore-rules")
        if opts.repo_settings == "ignore":
            argv += ["-c", "project_doc_max_bytes=0"]
        if req.model:
            argv += ["--model", req.model]
        return [*argv, "-"]

    def argv(self, req: RunnerRequest) -> list[str]:
        child = [self._python, "-P", "-m", "torca_runner_codex.runner", str(req.log_dir), "--"]
        return child + self.codex_argv(req)

    def stdin(self, req: RunnerRequest) -> bytes:
        """The prompt; invalid job options end the run here."""
        self._options(req)
        return req.prompt.encode("utf-8")

    def env(self, req: RunnerRequest) -> dict[str, str]:
        opts = self._options(req)
        plan = self.credentials()
        runner_env: dict[str, str | SecretValue] = {
            k: self._environ[k] for k in _TEST_ENV if k in self._environ
        }
        for var, ref in plan.env.items():
            try:
                secret = self._secrets.resolve(ref)
            except ValueError as exc:
                raise SetupFailed(
                    RunnerResult(
                        outcome=Outcome.AUTH_EXPIRED,
                        detail=f"API key not available: {exc}; {_KEY_HINT}",
                        error_kind="no_credential",
                    )
                ) from exc
            # `codex exec` documents CODEX_API_KEY; OPENAI_API_KEY is what R28 names.
            runner_env[var] = runner_env["CODEX_API_KEY"] = secret
        env = scrub_env(
            self._environ,
            runner_env=runner_env,
            pass_env=self._pass_env,
            job_dir=req.log_dir.parent,
            keep_home=plan.keep_home,
        )
        if self._host_login:
            for name in _KEY_VARS:
                env.pop(name, None)
        if opts.repo_settings == "allow":
            env["CODEX_HOME"] = str(self._user_codex_home)
        else:
            try:
                env["CODEX_HOME"] = str(self._job_codex_home(req))
            except OSError as exc:
                raise SetupFailed(
                    RunnerResult(
                        outcome=Outcome.INFRA_FAILURE,
                        detail=f"could not prepare the job's CODEX_HOME: {exc.strerror or exc}",
                        error_kind="spawn_failed",
                    )
                ) from exc
        return env

    def _job_codex_home(self, req: RunnerRequest) -> Path:
        """A fresh ``CODEX_HOME`` in the job folder: no user config, the checkout untrusted (so
        Codex skips its ``.codex/`` layer) and, for a host login, a *link* to the user's
        ``auth.json`` so that refreshed tokens land there and nothing is copied."""
        home = req.log_dir.parent / "home" / "codex-home"
        if home.exists():
            shutil.rmtree(home)  # does not follow the auth.json link
        home.mkdir(mode=0o700, parents=True)
        project = json.dumps(str(req.workspace.resolve()))  # a valid TOML basic string
        (home / "config.toml").write_text(
            f'[projects.{project}]\ntrust_level = "untrusted"\n', encoding="utf-8"
        )
        if self._host_login:
            (home / "auth.json").symlink_to(self._user_codex_home.absolute() / "auth.json")
        return home

    def _options(self, req: RunnerRequest) -> CodexCliJobOptions:
        try:
            return CodexCliJobOptions.model_validate(req.options)
        except ValidationError as exc:
            why = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
            raise SetupFailed(
                RunnerResult(
                    outcome=Outcome.TASK_FAILED,
                    detail=f"invalid codex_cli options: {why}",
                    error_kind="invalid_options",
                )
            ) from exc

    def map_events(self, events: CodexEvidence | None, end: StreamEnd) -> RunnerResult:
        """The table in the module docstring."""
        if events is None:
            return no_result(end)
        completed = events.completed
        failed = events.failed
        rate_limits = events.rate_limits
        common: dict[str, Any] = {
            "usage": _usage(events),
            "windows": _windows(rate_limits),
            "session_ref": events.thread_id,
            "runner_version": events.codex_version,
            "summary_md": events.summary[:_SUMMARY_MAX_CHARS],
            "raw": events.raw(),
        }
        if end.timed_out or end.cancelled:
            return no_result(end, **common)
        if events.spawn_error:
            return RunnerResult(
                outcome=Outcome.INFRA_FAILURE,
                detail=f"could not start codex: {events.spawn_error}",
                error_kind="spawn_failed",
                **common,
            )

        message = failed
        if failed is None and not completed:
            errors = events.errors
            message = errors[-1] if errors else (end.stderr_tail if end.exit_code else None)
        if message is not None:
            text = str(message).strip()[-_MESSAGE_MAX_CHARS:]
            for pattern, outcome, error_kind, quota_kind in _FAILURES:
                if not re.search(pattern, str(message), re.IGNORECASE):
                    continue
                # Without a terminal event, only the provider's refusals are trusted.
                if failed is None and outcome is Outcome.TASK_FAILED:
                    continue
                quota = _quota(quota_kind, rate_limits, text) if quota_kind else None
                detail = f"Codex: {text}"
                if outcome is Outcome.AUTH_EXPIRED:
                    detail = f"Codex login failed ({text}); {self._hint}"
                return RunnerResult(
                    outcome=outcome, detail=detail, error_kind=error_kind, quota=quota, **common
                )
            if failed is not None:
                return RunnerResult(
                    outcome=Outcome.TASK_FAILED,
                    detail=f"Codex turn failed: {text}",
                    error_kind="turn_failed",
                    **common,
                )
        if not completed:
            return no_result(end, **common)
        if events.declined:
            return RunnerResult(
                outcome=Outcome.TASK_FAILED,
                detail=f"{events.declined} command(s) declined by the approval policy",
                error_kind="permission_denied",
                **common,
            )
        return RunnerResult(outcome=Outcome.SUCCESS, detail="agent finished", **common)


# ----------------------------------------------------------------------------------------- mapping


def _count(value: int | None) -> int | None:
    return value if value is not None and value >= 0 else None


def _usage(evidence: CodexEvidence) -> Usage:
    raw = evidence.usage
    if raw is None:
        return Usage()
    total, cached = _count(raw.input_tokens), _count(raw.cached_input_tokens)
    return Usage(
        # Codex counts cached tokens inside input_tokens; torca keeps them apart.
        tokens_in=None if total is None else max(total - (cached or 0), 0),
        tokens_out=_count(raw.output_tokens),
        cache_read=cached,
        cache_write=_count(raw.cache_write_input_tokens),
        turns=_count(evidence.turns),
    )


def _windows(rate_limits: CodexRateLimits | None) -> list[QuotaWindow]:
    if rate_limits is None:
        return []
    found = []
    for key, window in (("primary", rate_limits.primary), ("secondary", rate_limits.secondary)):
        if window is None:
            continue
        used, resets = window.used_percent, window.resets_at
        if used is None or used < 0:
            continue
        minutes = window.window_minutes
        name = {300: "five_hour", 10080: "seven_day"}.get(minutes, key) if minutes else key
        when = datetime.fromtimestamp(resets, tz=UTC) if resets is not None else None
        found.append(QuotaWindow(window=name, utilization=used / 100, resets_at=when))
    return found


def _quota(kind: QuotaKind, rate_limits: CodexRateLimits | None, message: str) -> QuotaSignal:
    if kind is not QuotaKind.USAGE_WINDOW:
        return QuotaSignal(kind=kind, scope="api" if kind is QuotaKind.OVERLOADED else "")
    full = [w for w in _windows(rate_limits) if w.utilization >= 1]
    if full:
        last = max(full, key=lambda w: w.resets_at or datetime.min.replace(tzinfo=UTC))
        if last.resets_at:
            return QuotaSignal(kind=kind, scope=last.window, resets_at=last.resets_at)
    scope = full[0].window if full else "usage_limit"
    return QuotaSignal(kind=kind, scope=scope, resets_at=_reset_from_text(message))


def _reset_from_text(message: str, now: datetime | None = None) -> datetime | None:
    """The host's local time in "try again at 3:45 PM" or "… at Dec 18th, 2026 9:00 AM"."""
    found = re.search(
        r"try again at (?:([A-Z][a-z]{2}) (\d{1,2})[a-z]{2}, (\d{4}) )?(\d{1,2}:\d{2} [AP]M)",
        message,
        re.IGNORECASE,
    )
    if not found:
        return None
    month, day, year, clock = found.groups()
    now = now or datetime.now()  # Codex prints local time
    try:
        time_of_day = datetime.strptime(clock.upper(), "%I:%M %p").time()
        if month:
            date = datetime.strptime(f"{month} {day} {year}", "%b %d %Y").date()
        else:
            date = now.date()
    except ValueError:
        return None
    when = datetime.combine(date, time_of_day)
    if not month and when < now - timedelta(minutes=1):
        when += timedelta(days=1)
    return when.astimezone(UTC)


# ------------------------------------------------------------------------------------------- child


class Collector:
    """Turns Codex's JSONL events into the evidence of ``result.json``."""

    def __init__(self) -> None:
        # Every field below is set, so the file names them all; the rest only once they are known.
        self.evidence = CodexEvidence(
            thread_id=None,
            completed=False,
            failed=None,
            errors=[],
            usage=None,
            turns=0,
            summary="",
            declined=0,
        )

    def add(self, event: Mapping[str, Any]) -> dict[str, Any] | None:
        """Take one event; returns the progress line it is worth, if any."""
        ev = self.evidence
        kind = event.get("type")
        item = event.get("item")
        item = item if isinstance(item, Mapping) else {}
        error = event.get("error")
        if kind == "thread.started":
            thread_id = event.get("thread_id")
            ev.thread_id = thread_id if isinstance(thread_id, str) else None
        elif kind == "turn.started":
            ev.completed, ev.failed = False, None
            return {"kind": "progress", "turns": ev.turns + 1}
        elif kind == "turn.completed":
            ev.completed = True
            ev.usage = _parse(CodexUsage, event.get("usage"))
            ev.turns += 1
        elif kind == "turn.failed":
            message = error.get("message") if isinstance(error, Mapping) else None
            ev.failed = str(message or "turn failed")
        elif kind == "error":
            ev.errors = [*ev.errors, str(event.get("message", ""))][-5:]
        elif kind == "item.completed":
            if item.get("type") == "agent_message":
                ev.summary = str(item.get("text", ""))[:_SUMMARY_MAX_CHARS]
            if item.get("status") == "declined":
                ev.declined += 1
            # Only the item's type: commands and messages may hold anything.
            return {"kind": "progress", "turns": ev.turns + 1, "item": item.get("type")}
        return None


def _parse[M: BaseModel](model: type[M], value: object) -> M | None:
    """``value`` as ``model``, or ``None`` when it does not fit (Codex's data enters here)."""
    try:
        return model.model_validate(value)
    except ValidationError:
        return None


def _rate_limits(codex_home: Path, thread_id: str | None) -> CodexRateLimits | None:
    """The last ``rate_limits`` of the session's rollout file; ``exec --json`` does not print
    them."""
    if thread_id is None or not re.fullmatch(r"[A-Za-z0-9-]+", thread_id):
        return None
    last = None
    for path in (codex_home / "sessions").rglob(f"rollout-*{thread_id}.jsonl"):
        with contextlib.suppress(OSError), path.open(encoding="utf-8", errors="replace") as f:
            for line in f:
                with contextlib.suppress(ValueError, AttributeError):
                    found = json.loads(line).get("payload", {}).get("rate_limits")
                    if isinstance(found, dict):
                        last = found
    return _parse(CodexRateLimits, last) if last is not None else None


def _cli_version(cli: str, env: Mapping[str, str]) -> str | None:
    try:
        done = subprocess.run(  # noqa: S603 - the configured or found binary, no shell
            [cli, "--version"],
            capture_output=True,
            text=True,
            timeout=_VERSION_TIMEOUT_S,
            check=False,
            env=dict(env),
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    out = done.stdout.split()
    return out[-1] if done.returncode == 0 and out else None


def _create(path: Path) -> IO[str]:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o600)
    return os.fdopen(fd, "w", encoding="utf-8")


def main(args: Sequence[str]) -> int:
    """The child: ``LOG_DIR -- CODEX_ARGV…``. The prompt on stdin goes straight to Codex."""
    log_dir, command = Path(args[0]), list(args[2:])
    redactor = get_redactor()
    for name in _KEY_VARS:
        if os.environ.get(name):
            redactor.register(os.environ[name])
    collector = Collector()
    evidence = collector.evidence
    evidence.codex_version = _cli_version(command[0], os.environ)
    code = 1
    with (
        _create(log_dir / CodexCliRunner.EVENTS_FILE) as events,
        _create(log_dir / CodexCliRunner.PROGRESS_FILE) as progress,
    ):

        def read(stream: IO[str]) -> None:
            for raw in stream:
                line = redactor.redact(raw.rstrip("\n"))
                events.write(line + "\n")
                events.flush()
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if isinstance(event, dict) and (step := collector.add(event)):
                    progress.write(json.dumps(step) + "\n")
                    progress.flush()

        try:
            proc = subprocess.Popen(  # noqa: S603 - the runner's own argv, no shell
                command, stdout=subprocess.PIPE, text=True, encoding="utf-8", errors="replace"
            )
        except OSError as exc:
            evidence.spawn_error = exc.strerror or str(exc)
        else:
            assert proc.stdout is not None  # noqa: S101 - stdout=PIPE
            reader = threading.Thread(target=read, args=(proc.stdout,), daemon=True)
            reader.start()
            code = proc.wait()
            reader.join(timeout=_DRAIN_S)  # a leftover grandchild may keep the pipe open
    home = os.environ.get("CODEX_HOME")
    if home:
        evidence.rate_limits = _rate_limits(Path(home), evidence.thread_id)
    with _create(log_dir / CodexCliRunner.RESULT_FILE) as result:
        result.write(redactor.redact(json.dumps(evidence.raw(), ensure_ascii=False)))
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
