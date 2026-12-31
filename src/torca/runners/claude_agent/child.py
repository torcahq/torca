"""The ``claude_agent`` child process: one Agent SDK session (``python -m …claude_agent.child``).

Started by :class:`~torca.runners.claude_agent.runner.ClaudeAgentRunner` through ``ProcessHost``
(own process group, scrubbed environment, timeout). It reads a ``RunnerRequest`` as JSON on stdin,
whose ``options`` are :class:`~torca.runners.claude_agent.options.ChildOptions`, runs the SDK's
``query()`` and writes four files into ``RunnerRequest.log_dir``:

* ``events.jsonl``: one redacted summary line per SDK message;
* ``progress.jsonl``: one short redacted line per agent turn (and one per rate-limit warning), read
  by the runner while the session runs;
* ``console.log``: what the agent said and did, capped and redacted
  (:mod:`~torca.runners.claude_agent.console`);
* ``result.json``: the evidence :func:`~torca.runners.claude_agent.mapping.map_evidence` maps
  (the last ``ResultMessage``, the last assistant error, the last rate-limit event, any exception).

After a successful result the session waits for more messages only :data:`RESULT_QUIET_S` seconds
(any new message starts the wait again, and an agent that goes on working has no limit until its
next successful result): a background command the agent left running keeps the
Claude process, and with it the stream, open. When the wait is over, every process below this one
is stopped and the run ends with the result it had (a success; ``evidence.stopped_after_result``
says what was stopped, and ``console.log`` gets one ``[stopped]`` line).

The SDK raises ``ResultError`` after every error result, which it yields first: the result is kept
and the exception recorded but not treated as a crash. The SDK is imported here only, inside the
functions that need it (it is the optional ``claude`` extra), so the job flow never imports it.
Messages are told apart with ``isinstance`` and the SDK's own classes.

The evidence is a :class:`~torca.runners.claude_agent.mapping.ClaudeEvidence`, the model the runner
reads ``result.json`` back into.

Tests replace the SDK's subprocess transport with
:class:`torca_testing.fake_sdk_transport.FakeSDKTransport` by setting
:data:`~torca_testing.fake_sdk_transport.FIXTURE_ENV` (no binary is run).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import sys
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any

from pydantic import ValidationError

from torca.host.process import command_line, descendants, kill_descendants
from torca.plugins import RunnerRequest
from torca.redact import get_redactor
from torca.runners.claude_agent.console import ConsoleLog
from torca.runners.claude_agent.instructions import build_instructions
from torca.runners.claude_agent.mapping import (
    EVIDENCE_SCHEMA,
    ClaudeEvidence,
    ClaudeRateLimit,
    ClaudeResult,
    ErrorInfo,
    StoppedAfterResult,
    UsageWindow,
)
from torca.runners.claude_agent.options import ChildOptions

if TYPE_CHECKING:
    from claude_agent_sdk import AssistantMessage, RateLimitEvent

__all__ = [
    "EVENTS_FILE",
    "PROGRESS_FILE",
    "RESULT_FILE",
    "RESULT_QUIET_S",
    "SESSION_ENV",
    "build_options",
    "main",
]

EVENTS_FILE = "events.jsonl"
PROGRESS_FILE = "progress.jsonl"
RESULT_FILE = "result.json"

SESSION_ENV = {"ENABLE_CLAUDEAI_MCP_SERVERS": "false"}
"""Always set for the agent: otherwise every session gets the account's claude.ai connectors (mail,
drive, …) as tools, even with ``setting_sources=[]`` (M0 spike, check 1)."""

_API_KEY_VARS = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")
_DROP_PREFIXES = ("PREFECT_", "CLAUDECODE", "CLAUDE_CODE_")
_TEXT_MAX = 2000
_PROGRESS_TEXT_MAX = 120
EXIT_NO_SDK = 3

RESULT_QUIET_S = 180.0
"""Seconds of silence after a successful result before leftover background commands are stopped
(ticket 3230). Long enough for a background command the agent waits on to finish and wake it."""

_STOP_GRACE_S = 5.0


# ----------------------------------------------------------------------------------------- options


def build_options(req: RunnerRequest, opts: ChildOptions) -> dict[str, Any]:
    """Keyword arguments for ``ClaudeAgentOptions`` (pure; the SDK is not needed to call it).

    ``repo_settings``: ``ignore`` → ``setting_sources=[]``; ``instructions_only`` →
    ``setting_sources=[]``, ``strict_mcp_config=True`` and every ``CLAUDE.md`` of the checkout
    appended to the system prompt (M0 spike, check 8, option E); ``allow`` → user, project and
    local settings. The ``project`` source is never used for ``instructions_only``: it runs the
    repository's ``apiKeyHelper`` even with hooks off. An explicit ``setting_sources`` wins.
    """
    system_prompt: dict[str, Any] = {"type": "preset", "preset": "claude_code"}
    kw: dict[str, Any] = {
        "cwd": str(req.workspace),
        "permission_mode": opts.permission_mode,
        "env": dict(SESSION_ENV),
        "system_prompt": system_prompt,
    }
    if req.model:
        kw["model"] = req.model
    if req.limits.max_turns is not None:
        kw["max_turns"] = req.limits.max_turns
    if opts.max_budget_usd is not None:
        kw["max_budget_usd"] = opts.max_budget_usd
    if opts.tools is not None:
        kw["tools"] = list(opts.tools)
    if opts.allowed_tools:
        kw["allowed_tools"] = list(opts.allowed_tools)
    if opts.disallowed_tools:
        kw["disallowed_tools"] = list(opts.disallowed_tools)
    if opts.cli_path:
        kw["cli_path"] = opts.cli_path

    if opts.repo_settings == "allow":
        kw["setting_sources"] = ["user", "project", "local"]
    else:
        kw["setting_sources"] = []
    if opts.repo_settings == "instructions_only":
        kw["strict_mcp_config"] = True
        text = build_instructions(req.workspace)
        if text:
            system_prompt["append"] = text
    if opts.setting_sources is not None:
        kw["setting_sources"] = list(opts.setting_sources)
    return kw


def _prepare_environ(opts: ChildOptions) -> None:
    """Last line of defence for the agent's environment (the runner already scrubbed it)."""
    # Every value the job's redactor knows, so that the console log is redacted with them before
    # it is cut or split (the job process redacts the finished file again).
    for value in opts.redact_values:
        get_redactor().register(value)
    for name in list(os.environ):
        if name.startswith(_DROP_PREFIXES):
            del os.environ[name]
    if opts.credentials == "host_login":
        # The login of the service user's real HOME must be what the agent uses.
        for name in _API_KEY_VARS:
            os.environ.pop(name, None)
    else:
        # The parent's redactor knows the key; this process has its own.
        for name in _API_KEY_VARS:
            if os.environ.get(name):
                get_redactor().register(os.environ[name])
    os.environ.update(SESSION_ENV)


# ---------------------------------------------------------------------------------------- recorder


def _jsonable(value: object) -> Any:  # noqa: ANN401 - a JSON value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(v) for v in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return repr(value)


def _cut(text: str, limit: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


class _Recorder:
    """Turns SDK messages into ``events.jsonl``, ``progress.jsonl`` and the evidence."""

    def __init__(self, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        self._out = out
        self._redactor = get_redactor()
        self._events: IO[str] = self._open(EVENTS_FILE)
        self._progress: IO[str] = self._open(PROGRESS_FILE)
        self._console = ConsoleLog(out, self._redactor)
        self.turn = 0
        self.background: list[str] = []
        """Commands of Bash calls the agent started with ``run_in_background``, oldest first."""
        # Every field but ``windows`` is set, so the file names them all (``windows`` only once a
        # rate-limit event named one, as before).
        self.evidence = ClaudeEvidence(
            schema_=EVIDENCE_SCHEMA,
            sdk_version=None,
            cli_version=None,
            init=None,
            result=None,
            assistant_error=None,
            assistant_error_text=None,
            rate_limit=None,
            rate_limit_warning=False,
            exception=None,
            result_error=None,
            turns=0,
            console_bytes_seen=0,
            console_bytes_kept=0,
            console_error=None,
            stopped_after_result=None,
        )

    def _open(self, name: str) -> IO[str]:
        fd = os.open(self._out / name, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC, 0o600)
        return os.fdopen(fd, "w", encoding="utf-8")

    def _line(self, f: IO[str], record: Mapping[str, Any]) -> None:
        f.write(self._redactor.redact(json.dumps(record, default=repr, ensure_ascii=False)) + "\n")
        f.flush()

    def on_message(self, msg: object) -> None:
        """Record one SDK message (anything else is written to ``events.jsonl`` by class only)."""
        from claude_agent_sdk import (
            AssistantMessage,
            RateLimitEvent,
            ResultMessage,
            SystemMessage,
            ToolResultBlock,
            UserMessage,
        )

        record: dict[str, Any] = {"class": type(msg).__name__}
        if isinstance(msg, SystemMessage):
            record["subtype"] = msg.subtype
            if msg.subtype == "init":
                data = msg.data or {}
                init = {
                    k: data.get(k)
                    for k in ("model", "apiKeySource", "permissionMode", "claude_code_version")
                }
                init["tools"] = len(data.get("tools") or [])
                init["mcp_servers"] = [s.get("name") for s in data.get("mcp_servers") or []]
                self.evidence.init = _jsonable(init)
                version = data.get("claude_code_version")
                self.evidence.cli_version = version if isinstance(version, str) else None
                record.update(init)
        elif isinstance(msg, AssistantMessage):
            self._on_assistant(msg, record)
        elif isinstance(msg, UserMessage):
            blocks = msg.content if isinstance(msg.content, list) else []
            results = [b for b in blocks if isinstance(b, ToolResultBlock)]
            for b in results:
                self._console.tool_result(b.tool_use_id, b.content, is_error=bool(b.is_error))
            record["tool_results"] = len(results)
            record["tool_errors"] = sum(1 for b in results if b.is_error)
        elif isinstance(msg, RateLimitEvent):
            self._on_rate_limit(msg, record)
        elif isinstance(msg, ResultMessage):
            result = _jsonable(msg)
            if isinstance(result.get("result"), str):
                result["result"] = result["result"][: 64 * 1024]
            try:
                self.evidence.result = ClaudeResult.model_validate(result)
            except ValidationError as exc:
                self.on_exception(_misfit("ResultMessage", exc), expected=False)
            record.update(
                {
                    k: result.get(k)
                    for k in (
                        "subtype",
                        "is_error",
                        "num_turns",
                        "stop_reason",
                        "terminal_reason",
                        "total_cost_usd",
                        "api_error_status",
                        "errors",
                    )
                }
            )
            record["permission_denials"] = len(result.get("permission_denials") or [])
        self._line(self._events, record)

    def _on_assistant(self, msg: AssistantMessage, record: dict[str, Any]) -> None:
        from claude_agent_sdk import TextBlock, ToolUseBlock

        texts = [b.text for b in msg.content if isinstance(b, TextBlock)]
        for b in msg.content:  # in order; thinking blocks and anything else are not written
            if isinstance(b, TextBlock):
                self._console.agent_text(b.text)
            elif isinstance(b, ToolUseBlock):
                self._console.tool_use(b.id, b.name, b.input)
                tool_input = b.input if isinstance(b.input, Mapping) else {}
                if tool_input.get("run_in_background") and isinstance(
                    tool_input.get("command"), str
                ):
                    self.background.append(tool_input["command"])
        tools = [b.name for b in msg.content if isinstance(b, ToolUseBlock)]
        record.update(
            {
                "error": msg.error,
                "stop_reason": msg.stop_reason,
                "tools": tools,
                "text": _cut(" ".join(texts), _TEXT_MAX),
                "subagent": msg.parent_tool_use_id is not None,
            }
        )
        if msg.error:
            self.evidence.assistant_error = msg.error
            self.evidence.assistant_error_text = self._redactor.redact(_cut(" ".join(texts), 500))
        if msg.parent_tool_use_id is None:
            self.turn += 1
            self.evidence.turns = self.turn
            line = {
                "kind": "progress",
                "turn": self.turn,
                "tool": tools[0] if tools else None,
                "text": _cut(" ".join(texts), _PROGRESS_TEXT_MAX),
            }
            self._line(self._progress, line)

    def _on_rate_limit(self, msg: RateLimitEvent, record: dict[str, Any]) -> None:
        info = msg.rate_limit_info
        rl = {
            "status": info.status,
            "rate_limit_type": info.rate_limit_type,
            "resets_at": info.resets_at,
            "utilization": info.utilization,
            "raw": _jsonable(info.raw or {}),
        }
        try:
            self.evidence.rate_limit = ClaudeRateLimit.model_validate(rl)
        except ValidationError as exc:
            self.on_exception(_misfit("RateLimitEvent", exc), expected=False)
        record.update({k: rl[k] for k in ("status", "rate_limit_type", "resets_at")})
        windows = rl["raw"].get("unifiedWindows") if isinstance(rl["raw"], dict) else None
        if isinstance(windows, dict):
            # Each event may name only some windows: keep the latest numbers of every window seen.
            seen = dict(self.evidence.windows or {})
            for k, w in windows.items():
                if isinstance(w, dict):
                    with contextlib.suppress(ValidationError):  # a window that does not fit
                        seen[k] = UsageWindow.model_validate(w)
            self.evidence.windows = seen
            record["windows"] = {
                k: {"utilization": w.get("utilization"), "status": w.get("status")}
                for k, w in windows.items()
                if isinstance(w, dict)
            }
        if info.status == "allowed_warning":
            self.evidence.rate_limit_warning = True
            self._line(
                self._progress,
                {
                    "kind": "quota.warning",
                    "scope": info.rate_limit_type,
                    "resets_at": info.resets_at,
                    "windows": record.get("windows"),
                },
            )

    def on_stopped(self, quiet_s: float, commands: list[str], processes: int) -> None:
        """Background commands still ran ``quiet_s`` after the final result and were stopped."""
        named = commands[0] if commands else "(unknown command)"
        more = f" (+{len(commands) - 1} more)" if len(commands) > 1 else ""
        self._console.stopped(
            f"background command still running {quiet_s:g} s after the final result: "
            f"{_cut(named, 200)}{more}"
        )
        info = StoppedAfterResult(
            quiet_s=quiet_s,
            processes=processes,
            commands=[self._redactor.redact(_cut(c, 200)) for c in commands[:5]],
        )
        self.evidence.stopped_after_result = info
        self._line(self._events, {"class": "stopped_after_result", **info.model_dump()})

    def on_exception(self, exc: BaseException, *, expected: bool) -> None:
        info = ErrorInfo(type=type(exc).__name__, text=self._redactor.redact(_cut(str(exc), 2000)))
        if expected:
            self.evidence.result_error = info
        else:
            self.evidence.exception = info
        self._line(self._events, {"class": "exception", "expected": expected, **info.model_dump()})

    def finish(self) -> None:
        self._events.close()
        self._progress.close()
        self._console.close()
        self.evidence.console_bytes_seen = self._console.seen
        self.evidence.console_bytes_kept = self._console.kept
        self.evidence.console_error = self._console.error
        path = self._out / RESULT_FILE
        tmp = path.with_suffix(".tmp")
        # The names as written (``schema``, the CLI's camelCase); the SDK's result as it came.
        data = self.evidence.model_dump(mode="json", by_alias=True, exclude_unset=True)
        text = self._redactor.redact(json.dumps(data, ensure_ascii=False))
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, path)


# ----------------------------------------------------------------------------------------- session


async def _session(req: RunnerRequest, opts: ChildOptions, rec: _Recorder) -> None:
    import claude_agent_sdk as sdk

    version = getattr(sdk, "__version__", None)
    rec.evidence.sdk_version = version if isinstance(version, str) else None
    options = sdk.ClaudeAgentOptions(**build_options(req, opts))
    transport = _test_transport()
    quiet_s = float(getattr(transport, "result_quiet_s", None) or RESULT_QUIET_S)
    try:
        await _consume(
            sdk.query(prompt=req.prompt, options=options, transport=transport), rec, quiet_s
        )
    except sdk.ResultError as exc:
        # Raised after every error result, which was already yielded and recorded.
        rec.on_exception(exc, expected=rec.evidence.result is not None)


_DONE = object()


async def _consume(messages: AsyncIterator[Any], rec: _Recorder, quiet_s: float) -> None:
    """Record ``messages`` until they end; after a successful result, until ``quiet_s`` of silence.

    The SDK's generator runs in a task of its own that feeds a queue, so that waiting can time out
    without cancelling the generator half-way: the processes are found and stopped first, while the
    Claude process still holds them as children, and only then is the generator closed.
    """
    queue: asyncio.Queue[object] = asyncio.Queue()

    async def pump() -> None:
        try:
            async for msg in messages:
                await queue.put(msg)
        except Exception as exc:  # handed to the reader, which raises it as before
            await queue.put(exc)
        else:
            await queue.put(_DONE)

    task = asyncio.create_task(pump())
    wait: float | None = None  # no limit until the first successful result
    try:
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), wait)
            except TimeoutError:
                await asyncio.to_thread(_stop_leftovers, rec, quiet_s)
                return
            if item is _DONE:
                return
            if isinstance(item, Exception):
                raise item
            rec.on_message(item)
            if _is_success(item):
                wait = quiet_s
            elif _is_assistant(item):
                # A background command woke the agent: it works again, and a long command of this
                # turn is silent too. No limit until its next successful result.
                wait = None
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


def _is_success(msg: object) -> bool:
    from claude_agent_sdk import ResultMessage

    return isinstance(msg, ResultMessage) and msg.subtype == "success" and not msg.is_error


def _is_assistant(msg: object) -> bool:
    from claude_agent_sdk import AssistantMessage

    return isinstance(msg, AssistantMessage)


def _misfit(what: str, exc: ValidationError) -> ValueError:
    """The error recorded when an SDK object does not fit the evidence model: the fields, never
    their values (they may hold a secret)."""
    fields = sorted({".".join(map(str, e["loc"])) or "(root)" for e in exc.errors()})
    return ValueError(f"{what} does not fit the evidence model: {', '.join(fields)}")


def _stop_leftovers(rec: _Recorder, quiet_s: float) -> None:
    """Stop the Claude process and everything below it; name what was still running."""
    tree = descendants(os.getpid())
    lines = {pid: command_line(pid) or "" for pid in tree}
    # The leaves are the commands; the Claude process and the shells around them have children.
    parents = {_ppid(pid) for pid in tree}
    leaves = [lines[pid] for pid in sorted(tree) if pid not in parents and lines[pid]]
    named = [c for c in reversed(rec.background) if any(c in line for line in lines.values())]
    # A Bash call the agent ran in the background, if one is still running; else what is running
    # (a command put in the background by the shell, ``cmd &``, is not a background Bash call).
    rec.on_stopped(quiet_s, named or leaves or list(reversed(rec.background)), len(tree))
    kill_descendants(os.getpid(), grace_s=_STOP_GRACE_S)


def _ppid(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            raw = f.read().decode("ascii", "replace")
        return int(raw[raw.rfind(")") + 2 :].split()[1])
    except (OSError, IndexError, ValueError):
        return None


FAKE_TRANSPORT_ENV = "TORCA_TEST_FAKE_SDK_FIXTURE"
"""Set by tests only (``torca_testing.fake_sdk_transport.FIXTURE_ENV``)."""


def _test_transport() -> Any:  # noqa: ANN401 - an SDK Transport or None
    if not os.environ.get(FAKE_TRANSPORT_ENV):
        return None
    from torca_testing.fake_sdk_transport import FakeSDKTransport

    return FakeSDKTransport.from_environ()


def run_child(raw: str) -> int:
    """Run one session for the JSON ``RunnerRequest`` ``raw``; returns the exit code."""
    req = RunnerRequest.model_validate_json(raw)
    opts = ChildOptions.model_validate(req.options)
    _prepare_environ(opts)
    rec = _Recorder(req.log_dir)
    code = 0
    try:
        try:
            import claude_agent_sdk  # noqa: F401
        except ImportError:
            rec.on_exception(
                ImportError("claude-agent-sdk is not installed; install torca-cli[claude]"),
                expected=False,
            )
            return EXIT_NO_SDK
        try:
            asyncio.run(_session(req, opts, rec))
        except Exception as exc:  # every SDK failure is evidence for the mapping, never a crash
            rec.on_exception(exc, expected=False)
            code = 1
    finally:
        rec.finish()
    return code


def main() -> int:
    return run_child(sys.stdin.read())


if __name__ == "__main__":
    sys.exit(main())
