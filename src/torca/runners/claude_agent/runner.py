"""The ``claude_agent`` runner (SPEC §5.2): Claude through the Agent SDK, on the host's own login.

:class:`ClaudeAgentRunner` never imports the SDK. ``run()`` starts
``python -m torca.runners.claude_agent.child`` through ``ctx.process`` (own process group, scrubbed
environment, timeout, redacted log), forwards the child's progress lines through ``ctx.emit`` at
most every :data:`PROGRESS_INTERVAL_S` seconds, then reads the child's ``result.json`` and maps it
with :func:`~torca.runners.claude_agent.mapping.map_evidence`.

Credentials (SPEC §10.2, R3): ``credentials = "host_login"`` (default) runs the agent with the
service user's real ``HOME`` and no API key, so it uses the Claude login that user already has;
torca copies and stores nothing. A secret reference (``env:NAME`` or ``file:PATH``) instead puts
that key, and only it, into the agent's environment as ``ANTHROPIC_API_KEY``.
"""

from __future__ import annotations

import contextlib
import importlib
import importlib.metadata
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Any, ClassVar

from pydantic import BaseModel, ValidationError

from torca.contracts.parts import Limits
from torca.host.process import ProcessHost, ProcessResult, scrub_env
from torca.plugins import (
    CredentialPlan,
    Outcome,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    SecretResolver,
    SecretValue,
)
from torca.runners.claude_agent.child import (
    EVENTS_FILE,
    FAKE_TRANSPORT_ENV,
    PROGRESS_FILE,
    RESULT_FILE,
    SESSION_ENV,
)
from torca.runners.claude_agent.mapping import LOGIN_HINT_API_KEY, LOGIN_HINT_HOST, map_evidence
from torca.runners.claude_agent.options import (
    ChildOptions,
    ClaudeAgentConfig,
    ClaudeAgentJobOptions,
    CredentialMode,
    budget_to_pass,
)

__all__ = [
    "AGENT_LOG",
    "AUTH_FLAG_DIR",
    "PROGRESS_INTERVAL_S",
    "ClaudeAgentRunner",
    "ProgressForwarder",
]

PROGRESS_INTERVAL_S = 5.0
"""At most one progress line per this many seconds reaches ``ctx.emit``."""
AGENT_LOG = "agent.log"
AUTH_FLAG_DIR = "auth_failed"
"""``<state_dir>/auth_failed/<runner name>``: the sticky per-machine auth flag (SPEC §9.1)."""

_API_KEY_VARS = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")
# The fake SDK transport's switches; only tests set them (torca.testing.fake_sdk_transport).
_TEST_ENV = (FAKE_TRANSPORT_ENV, "TORCA_TEST_FAKE_SDK_OPTIONS")
_POLL_S = 0.25
_CANCEL_GRACE_S = 10.0
_VERSION_TIMEOUT_S = 10.0
_INSTALL_HINT = "install torca[claude]"

_DEEP_PROBE_PROMPT = "Reply with exactly the word OK and nothing else. Do not use any tools."
_DEEP_PROBE_MODEL = "haiku"


class ProgressForwarder:
    """Reads the child's ``progress.jsonl`` as it grows and forwards it through ``emit``.

    Progress lines are throttled: at most one per ``interval_s`` (the newest one waiting); the first
    is sent at once. ``quota.warning`` lines are sent at once and are not throttled.
    """

    def __init__(
        self,
        path: Path,
        emit: Callable[[str, Mapping[str, Any]], None],
        *,
        interval_s: float = PROGRESS_INTERVAL_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._path = path
        self._emit = emit
        self._interval_s = interval_s
        self._clock = clock
        self._offset = 0
        self._last: float | None = None
        self._pending: dict[str, Any] | None = None

    def poll(self) -> None:
        """Read new complete lines and emit what is due."""
        for line in self._read_new():
            if line.get("kind") == "quota.warning":
                self._safe_emit("quota.warning", {k: v for k, v in line.items() if k != "kind"})
            elif line.get("kind") == "progress":
                self._pending = {k: v for k, v in line.items() if k != "kind"}
        now = self._clock()
        if self._pending is not None and (
            self._last is None or now - self._last >= self._interval_s
        ):
            self._safe_emit("progress", self._pending)
            self._pending = None
            self._last = now

    def _read_new(self) -> list[dict[str, Any]]:
        try:
            with self._path.open("rb") as f:
                f.seek(self._offset)
                data = f.read()
        except FileNotFoundError:
            return []
        end = data.rfind(b"\n") + 1
        self._offset += end
        lines: list[dict[str, Any]] = []
        for raw in data[:end].splitlines():
            with contextlib.suppress(ValueError):
                value = json.loads(raw)
                if isinstance(value, dict):
                    lines.append(value)
        return lines

    def _safe_emit(self, kind: str, data: Mapping[str, Any]) -> None:
        # A broken event sink must not end the agent's session.
        with contextlib.suppress(Exception):
            self._emit(kind, data)


class ClaudeAgentRunner:
    """Runs one Claude Agent SDK session per job (SPEC §5.2, R31).

    ``name`` is the runner's config name (the sticky auth flag is kept per name); ``config`` is its
    ``[runners.<name>]`` table (a mapping or a model). ``state_dir`` holds the sticky auth flag
    (default: ``$XDG_STATE_HOME/torca``). ``environ`` is the environment the agent's is scrubbed
    from (default ``os.environ``), and ``pass_env`` names variables of it to keep (``host.toml``
    ``pass_env``).
    """

    PLUGIN_NAME = "claude_agent"

    ConfigModel: ClassVar[type[BaseModel]] = ClaudeAgentConfig
    OptionsModel: ClassVar[type[BaseModel]] = ClaudeAgentJobOptions

    def __init__(
        self,
        name: str = "claude",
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
        self.config = ClaudeAgentConfig.model_validate(raw)
        self._environ = os.environ if environ is None else environ
        self._secrets = secrets or SecretResolver(environ=self._environ)
        self._state_dir = state_dir
        self._pass_env = tuple(pass_env)
        self._python = python or sys.executable
        self._progress_interval_s = progress_interval_s
        self.last_pgid: int | None = None
        """Process group of the latest child, for callers that record it (``meta.json``)."""

    # ----------------------------------------------------------------------------------- basics

    @property
    def credential_mode(self) -> CredentialMode:
        return "host_login" if self.config.credentials == "host_login" else "api_key"

    @property
    def auth_flag(self) -> Path:
        """The sticky auth flag file of this runner on this machine."""
        if self._state_dir is not None:
            base = self._state_dir
        else:
            # Same default as torca.paths.state_dir(); plug-ins do not import torca.paths.
            xdg = self._environ.get("XDG_STATE_HOME", "")
            root = Path(xdg) if os.path.isabs(xdg) else Path.home() / ".local" / "state"
            base = root / "torca"
        return base / AUTH_FLAG_DIR / self.name

    def credentials(self) -> CredentialPlan:
        """``host_login``: the real ``HOME``, no key (an inherited ``ANTHROPIC_API_KEY`` is removed
        by :meth:`run`). A secret reference: only ``ANTHROPIC_API_KEY`` from that reference."""
        if self.credential_mode == "host_login":
            return CredentialPlan(keep_home=True)
        return CredentialPlan(keep_home=False, env={"ANTHROPIC_API_KEY": self.config.credentials})

    # ------------------------------------------------------------------------------------ probe

    def probe(self, *, deep: bool = False) -> RunnerProbe:
        """Is the SDK importable, the binary there (and which version), a credential present?

        Never calls the model, unless ``deep``: then one minimal session runs (``haiku``, one turn)
        and its outcome decides ``authenticated``; that is what ``torca worker check --probe`` uses
        to decide whether the sticky auth flag may be cleared, so ``deep`` ignores the flag.
        Without ``deep``, ``authenticated`` is False while the flag is set.
        """
        flag = self._flag_detail()
        try:
            sdk = importlib.import_module("claude_agent_sdk")
        except Exception as exc:
            return RunnerProbe(
                available=False,
                authenticated=False if flag else None,
                detail="; ".join(
                    d
                    for d in (
                        f"claude-agent-sdk is not importable ({type(exc).__name__}); "
                        f"{_INSTALL_HINT}",
                        flag,
                    )
                    if d
                ),
            )
        cli, cli_version, cli_problem = self._find_cli(sdk)
        version = _sdk_version(sdk)
        if cli_version:
            version = f"{version}, Claude Code {cli_version}"
        if cli is None:
            return RunnerProbe(
                available=False,
                version=version,
                authenticated=False if flag else None,
                detail="; ".join(d for d in (cli_problem, flag) if d),
            )
        if deep:
            return self._deep_probe(version)
        present, cred_detail = self._credential_present()
        if flag:
            return RunnerProbe(available=True, version=version, authenticated=False, detail=flag)
        return RunnerProbe(
            available=True, version=version, authenticated=present, detail=cred_detail
        )

    def _flag_detail(self) -> str:
        flag = self.auth_flag
        if not flag.exists():
            return ""
        when = ""
        with contextlib.suppress(OSError):
            when = datetime.fromtimestamp(flag.stat().st_mtime, tz=UTC).isoformat(
                timespec="seconds"
            )
        hint = LOGIN_HINT_API_KEY if self.credential_mode == "api_key" else LOGIN_HINT_HOST
        return f"login failed on this host{f' at {when}' if when else ''}; {hint}"

    def _find_cli(self, sdk: ModuleType) -> tuple[str | None, str | None, str]:
        """(path, version, problem) of the Claude Code binary the SDK would run."""
        custom = self.config.options.get("cli_path")
        if isinstance(custom, str) and custom:
            path = Path(custom).expanduser()
            if not (path.is_file() and os.access(path, os.X_OK)):
                return None, None, f"cli_path {path} is not an executable file"
            return str(path), self._run_version(str(path)), ""
        bundled = (
            Path(sdk.__file__ or ".").parent
            / "_bundled"
            / ("claude.exe" if os.name == "nt" else "claude")
        )
        if bundled.is_file():
            return str(bundled), _bundled_cli_version(), ""
        found = shutil.which("claude", path=self._environ.get("PATH"))
        if found:
            return found, self._run_version(found), ""
        return None, None, "Claude Code binary not found (not bundled with the SDK, not on PATH)"

    def _run_version(self, cli: str) -> str | None:
        try:
            done = subprocess.run(  # noqa: S603 - the configured or found binary, no shell
                [cli, "--version"],
                capture_output=True,
                text=True,
                timeout=_VERSION_TIMEOUT_S,
                check=False,
                env={k: v for k, v in self._environ.items() if k in ("PATH", "HOME", "LANG")},
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        out = done.stdout.strip().split()
        return out[0] if done.returncode == 0 and out else None

    def _credential_present(self) -> tuple[bool | None, str]:
        if self.credential_mode == "api_key":
            try:
                self._secrets.resolve(self.config.credentials)
            except ValueError as exc:  # SecretError; its message never holds the value
                return False, f"API key not available: {exc}"
            return True, f"API key from {self.config.credentials} (not checked with a model call)"
        home = Path(self._environ.get("HOME") or Path.home())
        cred = home / ".claude" / ".credentials.json"
        if not cred.exists():
            if sys.platform == "darwin":
                return None, "no credential file; on macOS the login is in the Keychain"
            return False, f"not logged in to Claude (no {cred}); {LOGIN_HINT_HOST}"
        # Only two fields are looked at; the file is never copied or printed.
        try:
            data = json.loads(cred.read_text(encoding="utf-8"))
            oauth = data.get("claudeAiOauth") or {}
            token_set = bool(oauth.get("accessToken"))
            expires = oauth.get("expiresAt")
        except (OSError, ValueError, AttributeError):
            return None, "credential file present but unreadable"
        if not token_set or expires == 0:
            return False, f"logged out (the login's tokens are blank); {LOGIN_HINT_HOST}"
        return True, "Claude login found (not checked with a model call)"

    def _deep_probe(self, version: str | None) -> RunnerProbe:
        with tempfile.TemporaryDirectory(prefix="torca-probe-") as tmp:
            work = Path(tmp) / "work"
            work.mkdir()
            req = RunnerRequest(
                job_key="probe",
                workspace=work,
                prompt=_DEEP_PROBE_PROMPT,
                model=_DEEP_PROBE_MODEL,
                limits=Limits(timeout_s=120, max_turns=1),
                options={},
                log_dir=Path(tmp) / "logs",
            )
            ctx = RunContext(
                process=ProcessHost(),
                emit=lambda _kind, _data: None,
                cancel_requested=lambda: False,
                log_dir=req.log_dir,
            )
            res = self.run(req, ctx)
        version = res.runner_version or version
        if res.outcome is Outcome.SUCCESS:
            return RunnerProbe(available=True, version=version, authenticated=True, detail="ok")
        if res.outcome is Outcome.AUTH_EXPIRED:
            return RunnerProbe(
                available=True, version=version, authenticated=False, detail=res.detail
            )
        if res.outcome is Outcome.QUOTA_EXHAUSTED:
            return RunnerProbe(
                available=True, version=version, authenticated=True, detail=res.detail
            )
        return RunnerProbe(
            available=True,
            version=version,
            authenticated=None,
            detail=f"probe session ended {res.outcome.value}: {res.detail}",
        )

    # -------------------------------------------------------------------------------------- run

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        """Run one session in a child process and map its evidence (SPEC §5.2 table)."""
        try:
            job_opts = ClaudeAgentJobOptions.model_validate(req.options)
        except ValidationError as exc:
            return RunnerResult(
                outcome=Outcome.TASK_FAILED,
                detail=f"invalid claude_agent options: {_brief(exc)}",
                error_kind="invalid_options",
            )
        mode = self.credential_mode
        try:
            env = self._child_env(req)
        except ValueError as exc:  # an unresolvable API key reference (SecretError)
            return RunnerResult(
                outcome=Outcome.AUTH_EXPIRED,
                detail=f"API key not available: {exc}; {LOGIN_HINT_API_KEY}",
                error_kind="no_credential",
            )
        child_req = self.child_request(req, job_opts)

        log_dir = req.log_dir
        log_dir.mkdir(parents=True, exist_ok=True)
        for name in (RESULT_FILE, EVENTS_FILE, PROGRESS_FILE):
            (log_dir / name).unlink(missing_ok=True)

        forwarder = ProgressForwarder(
            log_dir / PROGRESS_FILE, ctx.emit, interval_s=self._progress_interval_s
        )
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
                forwarder.poll()
                if not pgid_box:
                    continue
                if cancel_sent is None and _cancel_requested(ctx):
                    cancelled.set()
                    cancel_sent = time.monotonic()
                    _signal_group(pgid_box[0], signal.SIGTERM)
                elif cancel_sent is not None and time.monotonic() - cancel_sent > _CANCEL_GRACE_S:
                    _signal_group(pgid_box[0], signal.SIGKILL)
                    cancel_sent = float("inf")

        watcher = threading.Thread(target=watch, name=f"torca-claude-{req.job_key}", daemon=True)
        watcher.start()
        proc: ProcessResult | None = None
        try:
            proc = ctx.process.run(
                [self._python, "-P", "-m", "torca.runners.claude_agent.child"],
                timeout_s=req.limits.timeout_s,
                log_path=log_dir / AGENT_LOG,
                env=env,
                cwd=req.workspace,
                on_start=on_start,
                stdin=child_req.model_dump_json().encode("utf-8"),
            )
        except OSError as exc:
            return RunnerResult(
                outcome=Outcome.INFRA_FAILURE,
                detail=f"could not start the agent child: {exc.strerror or exc}",
                error_kind="spawn_failed",
            )
        finally:
            stop.set()
            watcher.join(timeout=5)
            forwarder.poll()

        return map_evidence(
            _read_evidence(log_dir / RESULT_FILE),
            timed_out=proc.timed_out,
            timeout_s=req.limits.timeout_s,
            cancelled=cancelled.is_set(),
            exit_code=proc.exit_code,
            signal=proc.signal,
            stderr_tail=proc.stderr_tail,
            credentials=mode,
        )

    def child_request(
        self, req: RunnerRequest, job_opts: ClaudeAgentJobOptions | None = None
    ) -> RunnerRequest:
        """The request the child reads: ``req`` with :class:`ChildOptions` as its options.

        Adds the credential mode and the budget to pass (F18, :func:`budget_to_pass`).
        """
        opts = job_opts or ClaudeAgentJobOptions.model_validate(req.options)
        mode = self.credential_mode
        child_opts = ChildOptions(
            **opts.model_dump(),
            credentials=mode,
            max_budget_usd=budget_to_pass(
                req.limits.budget_usd, credentials=mode, enforce_budget=self.config.enforce_budget
            ),
        )
        return req.model_copy(update={"options": child_opts.model_dump(mode="json")})

    def _child_env(self, req: RunnerRequest) -> dict[str, str]:
        plan = self.credentials()
        runner_env: dict[str, str | SecretValue] = dict(SESSION_ENV)
        for var, ref in plan.env.items():
            runner_env[var] = self._secrets.resolve(ref)
        for name in _TEST_ENV:
            if self._environ.get(name):
                runner_env[name] = self._environ[name]
        env = scrub_env(
            self._environ,
            runner_env=runner_env,
            pass_env=self._pass_env,
            job_dir=req.log_dir.parent,
            keep_home=plan.keep_home,
        )
        if self.credential_mode == "host_login":
            for name in _API_KEY_VARS:
                env.pop(name, None)
        return env


# ----------------------------------------------------------------------------------------- helpers


def _sdk_version(sdk: ModuleType) -> str:
    version = getattr(sdk, "__version__", None)
    if not isinstance(version, str):
        try:
            version = importlib.metadata.version("claude-agent-sdk")
        except importlib.metadata.PackageNotFoundError:
            version = "unknown"
    return f"claude-agent-sdk {version}"


def _bundled_cli_version() -> str | None:
    try:
        mod = importlib.import_module("claude_agent_sdk._cli_version")
    except ImportError:
        return None
    value = getattr(mod, "__cli_version__", None)
    return value if isinstance(value, str) else None


def _cancel_requested(ctx: RunContext) -> bool:
    try:
        return bool(ctx.cancel_requested())
    except Exception:
        return False


def _signal_group(pgid: int, sig: signal.Signals) -> None:
    if pgid > 1 and pgid != os.getpgrp():
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, sig)


def _read_evidence(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _brief(exc: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(p) for p in e['loc']) or 'options'}: {e['msg']}" for e in exc.errors()
    )
