"""The ``gemini_cli`` runner: Gemini CLI headless on ``StreamRunner``, with the user's own login.

``gemini`` writes its ``stream-json`` events to stdout, so the child of :class:`GeminiCliRunner` is
a small wrapper, this module run as ``python -m torca_runner_gemini.runner LOG_DIR -- gemini ...``.
It hands its standard input (the prompt) to ``gemini``, copies the events to ``events.jsonl``,
appends progress lines and writes the evidence to ``result.json``. See ``docs/runner-gemini.md``
of this package.

What a repository may configure is controlled by Gemini CLI's folder trust and by a per-job system
settings file (``GEMINI_CLI_SYSTEM_SETTINGS_PATH``), which outranks user and workspace settings.

The mapping table, first match wins (status = HTTP status, from the exit code of a fatal API error,
which is the status modulo 256):

=====================================================  ================  ======================
Evidence                                               Outcome           ``error_kind``
=====================================================  ================  ======================
time limit                                             TIMEOUT
cancel                                                 CANCELLED
the wrapper could not start ``gemini``                 INFRA_FAILURE     ``spawn_failed``
``result`` with ``status = "success"``                 SUCCESS
exit 53, ``FatalTurnLimitedError``, turn-limit error   TASK_FAILED       ``error_max_turns``
429, a quota error class or message                    QUOTA_EXHAUSTED   ``rate_limit``
exit 41, 401, 403, an auth error class or message      AUTH_EXPIRED      ``auth_expired``
5xx, overloaded, network error                         INFRA_FAILURE     ``server_error``
exit 42, 44, 52, 55                                    INFRA_FAILURE     ``cli_config``
no ``result`` event                                    INFRA_FAILURE     ``no_result``
``result`` with ``status = "error"``                   TASK_FAILED       ``agent_error``
=====================================================  ================  ======================
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import IO, Any, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError, field_validator

from torca.contracts.parts import QuotaKind
from torca.host.process import scrub_env
from torca.plugins import (
    CredentialPlan,
    HomeBind,
    Outcome,
    QuotaSignal,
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

__all__ = [
    "GeminiCliConfig",
    "GeminiCliJobOptions",
    "GeminiCliRunner",
    "GeminiEvidence",
    "main",
]

EVIDENCE_SCHEMA = "torca.gemini_cli.evidence/1"
SUMMARY_MAX_CHARS = 16 * 1024
MAX_INSTRUCTIONS_BYTES = 256 * 1024
"""A longer ``GEMINI.md`` is cut at this size."""

DEFAULT_ALLOWED_TOOLS = (
    "read_file",
    "list_directory",
    "glob",
    "grep_search",
    "write_file",
    "replace",
)
"""Read and edit files; no shell and no network fetch."""

LOGIN_HINT_HOST = (
    "log in to Gemini CLI again as the service user on this host (run `gemini` and use `/auth`), "
    "then run `torca worker check --probe`"
)
LOGIN_HINT_API_KEY = (
    "replace the API key the runner's `credentials` reference points to, then run "
    "`torca worker check --probe`"
)
_NO_SANDBOX = 'no sandbox: torca adds none, so approval = "all" needs bwrap'
_INSTALL_HINT = "install it with `npm install -g @google/gemini-cli`"
_VERSION_TIMEOUT_S = 20.0

_SYSTEM_SETTINGS_VAR = "GEMINI_CLI_SYSTEM_SETTINGS_PATH"
_TRUST_VAR = "GEMINI_CLI_TRUST_WORKSPACE"
# Credentials and switches that would override the host's own login.
_AUTH_VARS = (
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GEMINI_BASE_URL",
    "GOOGLE_GENAI_USE_GCA",
    "GOOGLE_GENAI_USE_VERTEXAI",
)

_TOOL_ENTRY = re.compile(r"(?P<tool>[A-Za-z0-9_*-]+)(?:\((?P<prefix>[^()]+)\))?")


class GeminiCliConfig(BaseModel):
    """``[runners.<name>]`` of type ``gemini_cli`` (the keys this runner reads)."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    credentials: str = "host_login"
    """``host_login`` (the service user's own login) or a secret reference to an API key."""
    options: dict[str, object] = Field(default_factory=dict)


class GeminiCliJobOptions(BaseModel):
    """``JobSpec.runner.options`` for ``gemini_cli``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    repo_settings: Literal["ignore", "instructions_only", "allow"] = "ignore"
    approval: Literal["allowlist", "all"] = "allowlist"
    allowed_tools: list[str] = Field(default_factory=lambda: list(DEFAULT_ALLOWED_TOOLS))
    """Tool names; ``run_shell_command(<prefix>)`` allows only commands with that prefix."""
    cli_path: str | None = None
    """The ``gemini`` binary (default: the one on ``PATH``)."""
    permission_mode: str | None = None
    """Set by job resolution for every runner; Claude's setting, not used here."""

    @field_validator("allowed_tools")
    @classmethod
    def _tool_entries(cls, value: list[str]) -> list[str]:
        for entry in value:
            match = _TOOL_ENTRY.fullmatch(entry)
            if entry == "*" or match is None:
                raise ValueError(f'not a tool name: {entry!r} (for all tools use approval = "all")')
            if match["prefix"] and match["tool"] != "run_shell_command":
                raise ValueError(f"only run_shell_command takes a command prefix: {entry!r}")
        return value


class _Event(BaseModel):
    """A ``stream-json`` event of gemini, kept with every field it had."""

    model_config = ConfigDict(extra="allow")

    def raw(self) -> dict[str, JsonValue]:
        """The event as written (only the keys it had)."""
        return self.model_dump(mode="json", exclude_unset=True)


class GeminiInit(_Event):
    """The ``init`` event."""

    session_id: Side[str] = None


class GeminiError(_Event):
    """The ``error`` of a ``result`` event, or an ``error`` event."""

    type: str | None = None
    message: str | None = None


class GeminiStats(_Event):
    """``stats`` of the ``result`` event."""

    input: Side[int] = None
    input_tokens: Side[int] = None
    output_tokens: Side[int] = None
    cached: Side[int] = None


class GeminiResult(_Event):
    """The ``result`` event."""

    status: str | None = None
    error: GeminiError | None = None
    stats: Side[GeminiStats] = None


class GeminiEvidence(StreamEvidence):
    """``result.json`` of the wrapper (schema :data:`EVIDENCE_SCHEMA`): written by :func:`main`,
    read by the runner."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    schema_: str = Field(EVIDENCE_SCHEMA, alias="schema")
    version: Side[str] = None
    init: Side[GeminiInit] = None
    result: GeminiResult | None = None
    errors: list[GeminiError] = Field(default_factory=list)
    summary: str = ""
    denied: int = 0
    exit_code: int | None = None
    spawn_error: str | None = None
    ended_at: float | None = None


class GeminiCliRunner(StreamRunner[GeminiEvidence]):
    """Runs one headless Gemini CLI session per job.

    The constructor matches ``claude_agent``: ``name`` is the runner's config name, ``config`` its
    ``[runners.<name>]`` table, ``environ`` what the agent's environment is scrubbed from and
    ``pass_env`` the names of it to keep.
    """

    PLUGIN_NAME = "gemini_cli"
    provider: ClassVar[str] = "google"
    TESTED_VERSIONS: ClassVar[str] = "==0.74.0"
    capabilities: ClassVar[frozenset[str]] = frozenset({"repo_settings", "progress", "usage"})
    """No ``sandbox``."""

    ConfigModel: ClassVar[type[BaseModel]] = GeminiCliConfig
    OptionsModel: ClassVar[type[BaseModel]] = GeminiCliJobOptions
    evidence_model = GeminiEvidence

    def __init__(
        self,
        name: str = "gemini",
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
        self.config = GeminiCliConfig.model_validate(raw)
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
    def auth_flag(self) -> Path:
        """The sticky auth flag file of this runner on this machine."""
        base = self._state_dir
        if base is None:
            xdg = self._environ.get("XDG_STATE_HOME", "")
            root = Path(xdg) if os.path.isabs(xdg) else Path.home() / ".local" / "state"
            base = root / "torca"
        return base / "auth_failed" / auth_flag_name(self.name, self.config.credentials)

    def credentials(self) -> CredentialPlan:
        """``host_login``: the real ``HOME`` with a writable ``~/.gemini`` (tokens are refreshed
        in place). A secret reference: only ``GEMINI_API_KEY`` from that reference."""
        if self._host_login:
            return CredentialPlan(keep_home=True, binds=[HomeBind(path="~/.gemini", writable=True)])
        return CredentialPlan(env={"GEMINI_API_KEY": self.config.credentials})

    # ------------------------------------------------------------------------------------ probe

    def probe(self) -> RunnerProbe:
        """Is ``gemini`` there (which version), is a credential present? Never calls the model."""
        cli = self.config.options.get("cli_path")
        name = cli if isinstance(cli, str) and cli else "gemini"
        found = shutil.which(os.path.expanduser(name), path=self._environ.get("PATH"))
        if found is None:
            return RunnerProbe(
                available=False, detail=f"{name} not found; {_INSTALL_HINT}; {_NO_SANDBOX}"
            )
        keep = {k: v for k, v in self._environ.items() if k in ("PATH", "HOME", "LANG")}
        version = _version(found, keep)
        authenticated, detail = self._credential_present()
        if self.auth_flag.exists():
            hint = LOGIN_HINT_HOST if self._host_login else LOGIN_HINT_API_KEY
            authenticated, detail = False, f"login failed on this host; {hint}"
        parts = [detail, _NO_SANDBOX, self.version_warning(version)]
        return RunnerProbe(
            available=True,
            version=f"Gemini CLI {version}" if version else None,
            authenticated=authenticated,
            detail="; ".join(p for p in parts if p),
        )

    def _credential_present(self) -> tuple[bool | None, str]:
        if not self._host_login:
            try:
                self._secrets.resolve(self.config.credentials)
            except ValueError as exc:  # SecretError; its message never holds the value
                return False, f"API key not available: {exc}"
            return True, f"API key from {self.config.credentials} (not checked with a model call)"
        folder = Path(self._environ.get("HOME") or Path.home()) / ".gemini"
        # Only the presence of the files is looked at.
        if any((folder / f).is_file() for f in ("oauth_creds.json", "gemini-credentials.json")):
            return True, "Gemini CLI login found (not checked with a model call)"
        try:
            settings = json.loads((folder / "settings.json").read_text(encoding="utf-8"))
            selected = settings["security"]["auth"]["selectedType"]
        except (OSError, ValueError, KeyError, TypeError):
            return False, f"not logged in to Gemini CLI; {LOGIN_HINT_HOST}"
        return None, f"login type {selected}; the credential may be in the OS keychain"

    # -------------------------------------------------------------------------------------- run

    def _options(self, req: RunnerRequest) -> GeminiCliJobOptions:
        try:
            return GeminiCliJobOptions.model_validate(req.options)
        except ValidationError as exc:
            errors = "; ".join(
                f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()
            )
            raise SetupFailed(
                RunnerResult(
                    outcome=Outcome.TASK_FAILED,
                    detail=f"invalid gemini_cli options: {errors}",
                    error_kind="invalid_options",
                )
            ) from exc

    def argv(self, req: RunnerRequest) -> list[str]:
        opts = self._options(req)
        # The empty `-p` asks for headless mode; gemini appends it to what it reads on stdin.
        gemini = [opts.cli_path or "gemini", "-p", "", "--output-format", "stream-json"]
        if req.model:
            gemini += ["--model", req.model]
        if opts.repo_settings != "allow":
            gemini += ["--extensions", "none"]
        if opts.approval == "all":
            gemini.append("--yolo")
        # `--yolo` is dropped in an untrusted folder, so "all" needs the policy too.
        gemini += ["--policy", str(_job_config(req) / "policy.toml")]
        wrapper = [self._python, "-P", "-m", "torca_runner_gemini.runner", str(req.log_dir), "--"]
        return wrapper + gemini

    def stdin(self, req: RunnerRequest) -> bytes:
        """The prompt; with ``instructions_only``, after the repository's ``GEMINI.md`` files."""
        prompt = req.prompt
        if self._options(req).repo_settings == "instructions_only":
            prompt = _instructions(req.workspace) + prompt
        return prompt.encode("utf-8")

    def env(self, req: RunnerRequest) -> dict[str, str]:
        opts = self._options(req)
        plan = self.credentials()
        runner_env: dict[str, str | SecretValue] = {"GEMINI_CLI_NO_RELAUNCH": "true"}
        try:
            for var, ref in plan.env.items():
                runner_env[var] = self._secrets.resolve(ref)
        except ValueError as exc:  # an unresolvable API key reference (SecretError)
            raise SetupFailed(
                RunnerResult(
                    outcome=Outcome.AUTH_EXPIRED,
                    detail=f"API key not available: {exc}; {LOGIN_HINT_API_KEY}",
                    error_kind="no_credential",
                )
            ) from exc
        env = scrub_env(
            self._environ,
            runner_env=runner_env,
            pass_env=self._pass_env,
            job_dir=req.log_dir.parent,
            keep_home=plan.keep_home,
        )
        if self._host_login:
            for var in _AUTH_VARS:
                env.pop(var, None)
        env[_TRUST_VAR] = "true" if opts.repo_settings == "allow" else "false"
        env[_SYSTEM_SETTINGS_VAR] = str(self._write_job_config(req, opts))
        return env

    def _write_job_config(self, req: RunnerRequest, opts: GeminiCliJobOptions) -> Path:
        """Write the job's system settings and tool policy; returns the settings file."""
        folder = _job_config(req)
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)

        # Our file takes the place of the host's system settings, so keep what the host set.
        host = Path(self._environ.get(_SYSTEM_SETTINGS_VAR) or "/etc/gemini-cli/settings.json")
        try:
            settings = json.loads(host.read_text(encoding="utf-8")) if host.is_file() else {}
            if not isinstance(settings, dict):
                raise ValueError("not a JSON object")
        except (OSError, ValueError) as exc:
            raise SetupFailed(
                RunnerResult(
                    outcome=Outcome.INFRA_FAILURE,
                    detail=f"cannot read the Gemini CLI system settings {host}: {exc}",
                    error_kind="cli_config",
                )
            ) from exc

        ours: dict[str, dict[str, Any]] = {
            "general": {"enableAutoUpdate": False, "enableAutoUpdateNotification": False}
        }
        if req.limits.max_turns:
            ours["model"] = {"maxSessionTurns": req.limits.max_turns}
        if not self._host_login:
            ours["security"] = {"auth": {"selectedType": "gemini-api-key"}}
        if opts.repo_settings != "allow":
            # Folder trust stays off so that the untrusted folder does not stop a headless run;
            # GEMINI_CLI_TRUST_WORKSPACE=false still makes the workspace untrusted.
            ours.setdefault("security", {})["folderTrust"] = {"enabled": False}
            ours["advanced"] = {"ignoreLocalEnv": True}
            ours["hooksConfig"] = {"enabled": False}
            ours["skills"] = {"enabled": False}
        for key, value in ours.items():
            old = settings.get(key)
            settings[key] = {**old, **value} if isinstance(old, dict) else value

        path = folder / "settings.json"
        path.write_text(json.dumps(settings, indent=2), encoding="utf-8")
        (folder / "policy.toml").write_text(_policy(opts), encoding="utf-8")
        return path

    def map_events(self, events: GeminiEvidence | None, end: StreamEnd) -> RunnerResult:
        """The table of the module docstring."""
        return _map(events, end, LOGIN_HINT_HOST if self._host_login else LOGIN_HINT_API_KEY)


def _job_config(req: RunnerRequest) -> Path:
    """The per-job settings folder: in the job folder, outside the workspace."""
    return req.log_dir.parent / "gemini"


def _policy(opts: GeminiCliJobOptions) -> str:
    """The Policy Engine file of the job. A JSON string is also a TOML basic string."""
    if opts.approval == "all":
        return '[[rule]]\ntoolName = "*"\ndecision = "allow"\npriority = 900\n'
    rules = []
    for entry in opts.allowed_tools:
        match = _TOOL_ENTRY.fullmatch(entry)
        assert match is not None  # noqa: S101 - checked by GeminiCliJobOptions
        rule = f"[[rule]]\ntoolName = {json.dumps(match['tool'])}\n"
        if match["prefix"]:
            rule += f"commandPrefix = {json.dumps(match['prefix'])}\n"
        rules.append(rule + 'decision = "allow"\npriority = 900\n')
    return "\n".join(rules)


def _instructions(repo: Path) -> str:
    """All ``GEMINI.md`` files of the checkout, root first; ``""`` when there is none."""
    root = repo.resolve()
    files: list[Path] = []
    for folder, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if d not in (".git", "node_modules"))
        path = Path(folder) / "GEMINI.md"
        if "GEMINI.md" in names and path.is_file() and path.resolve().is_relative_to(root):
            files.append(path)
    if not files:
        return ""
    parts = ["# Repository instructions (from GEMINI.md files)\n"]
    for path in sorted(files, key=lambda p: (len(p.relative_to(root).parts), p.as_posix())):
        rel = path.parent.relative_to(root)
        where = "the whole repository" if rel == Path() else f"files under `{rel.as_posix()}/`"
        with path.open("rb") as f:
            text = f.read(MAX_INSTRUCTIONS_BYTES).decode("utf-8", errors="replace")
        parts.append(f"## Applies to {where}\n\n{text.strip()}\n")
    return "\n".join(parts) + "\n# Task\n\n"


def _version(cli: str, env: Mapping[str, str]) -> str | None:
    try:
        done = subprocess.run(  # noqa: S603 - the configured or found binary, no shell
            [cli, "--version"],
            stdin=subprocess.DEVNULL,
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


# ----------------------------------------------------------------------------------------- mapping

_QUOTA_TYPES = frozenset({"TerminalQuotaError", "RetryableQuotaError"})
_AUTH_TYPES = frozenset({"UnauthorizedError", "ForbiddenError", "FatalAuthenticationError"})
_QUOTA_TEXT = re.compile(
    r"resource[ _](has been )?exhausted|exhausted your|quota (exceeded|will reset)|"
    r"exceeded your (current )?quota|rate.?limit|spending cap|too many requests",
    re.IGNORECASE,
)
_AUTH_TEXT = re.compile(
    r"api key not valid|api_key_invalid|unauthenticated|401 unauthorized|invalid_grant|"
    r"permission_denied|please set an auth method|re-authenticate|authentication failed",
    re.IGNORECASE,
)
_INFRA_TEXT = re.compile(
    r"overloaded|unavailable|internal error|fetch failed|ECONNRESET|ECONNREFUSED|ETIMEDOUT|"
    r"ENOTFOUND|EAI_AGAIN",
    re.IGNORECASE,
)
_RESET = re.compile(
    r"(?:reset(?:s)? (?:after|in)|retry (?:in|after))\s+((?:\d+(?:\.\d+)?(?:ms|h|m|s))+)",
    re.IGNORECASE,
)
_DURATION = re.compile(r"(\d+(?:\.\d+)?)(ms|h|m|s)", re.IGNORECASE)
_UNIT_S = {"h": 3600.0, "m": 60.0, "s": 1.0, "ms": 0.001}
# A fatal API error exits with the HTTP status, of which the shell keeps the lowest byte.
_EXIT_STATUS = {status % 256: status for status in (401, 403, 429, 500, 502, 503, 504)}


def _map(events: GeminiEvidence | None, end: StreamEnd, login_hint: str) -> RunnerResult:
    ev = events or GeminiEvidence()
    result = ev.result
    common: dict[str, Any] = {
        "usage": _usage(result),
        "session_ref": ev.init.session_id if ev.init else None,
        "runner_version": f"Gemini CLI {ev.version}" if ev.version else None,
        "raw": result.raw() if result else None,
    }
    if end.timed_out or end.cancelled or events is None:
        return no_result(end, **common)
    if ev.spawn_error:
        return RunnerResult(
            outcome=Outcome.INFRA_FAILURE,
            detail=f"could not start gemini: {ev.spawn_error}",
            error_kind="spawn_failed",
            **common,
        )
    # At the turn limit gemini may still report a successful result after its error event.
    turn_limit = any("session turns" in str(e.message) for e in ev.errors)
    if result and result.status == "success" and not turn_limit:
        denied = ev.denied
        return RunnerResult(
            outcome=Outcome.SUCCESS,
            detail="agent finished"
            + (f"; {denied} tool call(s) refused by the policy" if denied else ""),
            summary_md=ev.summary[:SUMMARY_MAX_CHARS],
            **common,
        )

    error = (result.error if result else None) or GeminiError()
    kind = error.type or ""
    messages = [error.message or ""]
    messages += [e.message or "" for e in ev.errors]
    # stderr may hold retry warnings, so it only counts when gemini gave no result.
    if result is None:
        messages.append(end.stderr_tail[-4000:])
    text = "\n".join(m for m in messages if m)
    code = ev.exit_code
    status = _EXIT_STATUS.get(code) if code is not None else None
    said = next((m.strip().splitlines()[-1][:500] for m in messages if m.strip()), "")

    def done(outcome: Outcome, detail: str, error_kind: str, **extra: Any) -> RunnerResult:  # noqa: ANN401
        return RunnerResult(
            outcome=outcome,
            detail=detail + (f": {said}" if said else ""),
            error_kind=error_kind,
            **extra,
            **common,
        )

    if code == 53 or kind == "FatalTurnLimitedError" or turn_limit:
        return done(Outcome.TASK_FAILED, "turn limit reached", "error_max_turns")
    if status == 429 or kind in _QUOTA_TYPES or (status is None and _QUOTA_TEXT.search(text)):
        quota = _quota(text, ev.ended_at)
        when = f", resets at {quota.resets_at.isoformat()}" if quota.resets_at else ""
        return done(
            Outcome.QUOTA_EXHAUSTED,
            f"Gemini usage limit reached{when}",
            "rate_limit",
            quota=quota,
        )
    if code == 41 or status in (401, 403) or kind in _AUTH_TYPES or _AUTH_TEXT.search(text):
        return done(Outcome.AUTH_EXPIRED, f"Gemini login failed; {login_hint}", "auth_expired")
    if (status or 0) >= 500 or _INFRA_TEXT.search(text):
        return done(Outcome.INFRA_FAILURE, "Gemini API or network error", "server_error")
    if code in (42, 44, 52, 55):
        return done(Outcome.INFRA_FAILURE, f"gemini refused to run (exit {code})", "cli_config")
    if result is None:
        base = no_result(end, **common)
        return base.model_copy(update={"detail": f"{base.detail}: {said}"}) if said else base
    return done(Outcome.TASK_FAILED, "agent ended with an error", "agent_error")


def _quota(text: str, ended_at: float | None) -> QuotaSignal:
    daily = "daily quota" in text.lower()
    resets_at = None
    match = _RESET.search(text)
    if match and ended_at is not None:
        seconds = sum(
            float(n) * _UNIT_S[unit.lower()] for n, unit in _DURATION.findall(match.group(1))
        )
        resets_at = datetime.fromtimestamp(ended_at, tz=UTC) + timedelta(seconds=seconds)
    return QuotaSignal(
        kind=QuotaKind.USAGE_WINDOW if daily else QuotaKind.RATE_LIMIT,
        scope="daily" if daily else "",
        resets_at=resets_at,
    )


def _usage(result: GeminiResult | None) -> Usage:
    stats = (result.stats if result else None) or GeminiStats()

    def count(value: int | None) -> int | None:
        return value if value is not None and value >= 0 else None

    # `input_tokens` includes the cached ones; `input` does not.
    tokens_in = count(stats.input)
    return Usage(
        tokens_in=count(stats.input_tokens) if tokens_in is None else tokens_in,
        tokens_out=count(stats.output_tokens),
        cache_read=count(stats.cached),
    )


def _parse[M: BaseModel](model: type[M], value: object) -> M | None:
    """``value`` as ``model``, or ``None`` when it does not fit (gemini's data enters here)."""
    try:
        return model.model_validate(value)
    except ValidationError:
        return None


# ----------------------------------------------------------------------------------------- wrapper


def _open(path: Path) -> IO[str]:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC, 0o600)
    return os.fdopen(fd, "w", encoding="utf-8")


def main(args: Sequence[str]) -> int:
    """The child: ``LOG_DIR -- gemini ARGS...``. Standard input goes to ``gemini`` unread."""
    out, command = Path(args[0]), list(args[2:])
    out.mkdir(parents=True, exist_ok=True)
    redactor = get_redactor()
    if os.environ.get("GEMINI_API_KEY"):
        redactor.register(os.environ["GEMINI_API_KEY"])

    def line(f: IO[str], record: Mapping[str, Any]) -> None:
        f.write(redactor.redact(json.dumps(record, ensure_ascii=False)) + "\n")
        f.flush()

    # Every field but ``ended_at`` is set here, so the file names them all.
    evidence = GeminiEvidence(
        schema_=EVIDENCE_SCHEMA,
        version=_version(command[0], os.environ),
        init=None,
        result=None,
        errors=[],
        summary="",
        denied=0,
        exit_code=None,
        spawn_error=None,
    )
    summary: list[str] = []
    turn = 0
    code = 1
    with (
        _open(out / GeminiCliRunner.EVENTS_FILE) as events,
        _open(out / GeminiCliRunner.PROGRESS_FILE) as progress,
    ):
        try:
            proc = subprocess.Popen(  # noqa: S603 - the runner's own command line, no shell
                command,
                stdout=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as exc:
            evidence.spawn_error = exc.strerror or str(exc)
        else:
            assert proc.stdout is not None  # noqa: S101 - PIPE above
            for raw in proc.stdout:
                try:
                    event = json.loads(raw)
                    kind = event["type"]
                except (ValueError, KeyError, TypeError):
                    print(redactor.redact(raw.rstrip("\n")), flush=True)
                    continue
                line(events, event)
                if kind == "init":
                    evidence.init = _parse(GeminiInit, event)
                elif kind == "message" and event.get("role") == "assistant":
                    summary.append(str(event.get("content") or ""))
                elif kind == "tool_use":
                    turn += 1
                    text = " ".join("".join(summary).split())[:200]
                    line(
                        progress,
                        {
                            "kind": "progress",
                            "turn": turn,
                            "tool": event.get("tool_name"),
                            "text": text,
                        },
                    )
                    # The summary is the text after the last tool call.
                    summary = []
                elif kind == "tool_result":
                    error = event.get("error") or {}
                    evidence.denied += error.get("type") == "policy_violation"
                elif kind == "error":
                    if (found := _parse(GeminiError, event)) is not None:
                        evidence.errors.append(found)
                elif kind == "result":
                    evidence.result = _parse(GeminiResult, event)
            code = proc.wait()
            code = 128 - code if code < 0 else code
            evidence.exit_code = code

    evidence.summary = "".join(summary)[:SUMMARY_MAX_CHARS]
    evidence.ended_at = datetime.now(tz=UTC).timestamp()
    path = out / GeminiCliRunner.RESULT_FILE
    tmp = path.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    with _open(tmp) as f:
        line(f, evidence.model_dump(mode="json", by_alias=True, exclude_unset=True))
    os.replace(tmp, path)
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
