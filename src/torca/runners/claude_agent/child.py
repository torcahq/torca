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

The SDK raises ``ResultError`` after every error result, which it yields first: the result is kept
and the exception recorded but not treated as a crash. The SDK is imported here only, so the job
flow never imports it.

Tests replace the SDK's subprocess transport with
:class:`torca.testing.fake_sdk_transport.FakeSDKTransport` by setting
:data:`~torca.testing.fake_sdk_transport.FIXTURE_ENV` (no binary is run).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import IO, Any

from torca.plugins import RunnerRequest
from torca.redact import get_redactor
from torca.runners.claude_agent.console import ConsoleLog, result_blocks
from torca.runners.claude_agent.instructions import build_instructions
from torca.runners.claude_agent.mapping import EVIDENCE_SCHEMA
from torca.runners.claude_agent.options import ChildOptions

__all__ = [
    "EVENTS_FILE",
    "PROGRESS_FILE",
    "RESULT_FILE",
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
        self.evidence: dict[str, Any] = {
            "schema": EVIDENCE_SCHEMA,
            "sdk_version": None,
            "cli_version": None,
            "init": None,
            "result": None,
            "assistant_error": None,
            "assistant_error_text": None,
            "rate_limit": None,
            "rate_limit_warning": False,
            "exception": None,
            "result_error": None,
            "turns": 0,
            "console_bytes_seen": 0,
            "console_bytes_kept": 0,
            "console_error": None,
        }

    def _open(self, name: str) -> IO[str]:
        fd = os.open(self._out / name, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC, 0o600)
        return os.fdopen(fd, "w", encoding="utf-8")

    def _line(self, f: IO[str], record: Mapping[str, Any]) -> None:
        f.write(self._redactor.redact(json.dumps(record, default=repr, ensure_ascii=False)) + "\n")
        f.flush()

    def on_message(self, msg: Any) -> None:  # noqa: ANN401 - an SDK message
        name = type(msg).__name__
        record: dict[str, Any] = {"class": name}
        if name == "SystemMessage":
            record["subtype"] = msg.subtype
            if msg.subtype == "init":
                data = msg.data or {}
                init = {
                    k: data.get(k)
                    for k in ("model", "apiKeySource", "permissionMode", "claude_code_version")
                }
                init["tools"] = len(data.get("tools") or [])
                init["mcp_servers"] = [s.get("name") for s in data.get("mcp_servers") or []]
                self.evidence["init"] = init
                self.evidence["cli_version"] = data.get("claude_code_version")
                record.update(init)
        elif name == "AssistantMessage":
            self._on_assistant(msg, record)
        elif name == "UserMessage":
            results = result_blocks(msg)
            for b in results:
                self._console.tool_result(
                    b.tool_use_id, b.content, is_error=bool(getattr(b, "is_error", False))
                )
            record["tool_results"] = len(results)
            record["tool_errors"] = sum(1 for b in results if getattr(b, "is_error", False))
        elif name == "RateLimitEvent":
            self._on_rate_limit(msg, record)
        elif name == "ResultMessage":
            result = _jsonable(msg)
            if isinstance(result.get("result"), str):
                result["result"] = result["result"][: 64 * 1024]
            self.evidence["result"] = result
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

    def _on_assistant(self, msg: Any, record: dict[str, Any]) -> None:  # noqa: ANN401
        texts = [b.text for b in msg.content if type(b).__name__ == "TextBlock"]
        for b in msg.content:  # in order; thinking blocks and anything else are not written
            kind = type(b).__name__
            if kind == "TextBlock":
                self._console.agent_text(b.text)
            elif kind == "ToolUseBlock":
                self._console.tool_use(b.id, b.name, b.input)
        tools = [b.name for b in msg.content if type(b).__name__ == "ToolUseBlock"]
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
            self.evidence["assistant_error"] = msg.error
            self.evidence["assistant_error_text"] = self._redactor.redact(
                _cut(" ".join(texts), 500)
            )
        if msg.parent_tool_use_id is None:
            self.turn += 1
            self.evidence["turns"] = self.turn
            line = {
                "kind": "progress",
                "turn": self.turn,
                "tool": tools[0] if tools else None,
                "text": _cut(" ".join(texts), _PROGRESS_TEXT_MAX),
            }
            self._line(self._progress, line)

    def _on_rate_limit(self, msg: Any, record: dict[str, Any]) -> None:  # noqa: ANN401
        info = msg.rate_limit_info
        rl = {
            "status": info.status,
            "rate_limit_type": info.rate_limit_type,
            "resets_at": info.resets_at,
            "utilization": info.utilization,
            "raw": _jsonable(info.raw or {}),
        }
        self.evidence["rate_limit"] = rl
        record.update({k: rl[k] for k in ("status", "rate_limit_type", "resets_at")})
        windows = rl["raw"].get("unifiedWindows") if isinstance(rl["raw"], dict) else None
        if isinstance(windows, dict):
            # Each event may name only some windows: keep the latest numbers of every window seen.
            seen = self.evidence.setdefault("windows", {})
            seen.update({k: w for k, w in windows.items() if isinstance(w, dict)})
            record["windows"] = {
                k: {"utilization": w.get("utilization"), "status": w.get("status")}
                for k, w in windows.items()
                if isinstance(w, dict)
            }
        if info.status == "allowed_warning":
            self.evidence["rate_limit_warning"] = True
            self._line(
                self._progress,
                {
                    "kind": "quota.warning",
                    "scope": info.rate_limit_type,
                    "resets_at": info.resets_at,
                    "windows": record.get("windows"),
                },
            )

    def on_exception(self, exc: BaseException, *, expected: bool) -> None:
        info = {"type": type(exc).__name__, "text": self._redactor.redact(_cut(str(exc), 2000))}
        self.evidence["result_error" if expected else "exception"] = info
        self._line(self._events, {"class": "exception", "expected": expected, **info})

    def finish(self) -> None:
        self._events.close()
        self._progress.close()
        self._console.close()
        self.evidence["console_bytes_seen"] = self._console.seen
        self.evidence["console_bytes_kept"] = self._console.kept
        self.evidence["console_error"] = self._console.error
        path = self._out / RESULT_FILE
        tmp = path.with_suffix(".tmp")
        text = self._redactor.redact(json.dumps(self.evidence, default=repr, ensure_ascii=False))
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, path)


# ----------------------------------------------------------------------------------------- session


async def _session(req: RunnerRequest, opts: ChildOptions, rec: _Recorder) -> None:
    import claude_agent_sdk as sdk

    rec.evidence["sdk_version"] = getattr(sdk, "__version__", None)
    options = sdk.ClaudeAgentOptions(**build_options(req, opts))
    transport = _test_transport()
    try:
        async for msg in sdk.query(prompt=req.prompt, options=options, transport=transport):
            rec.on_message(msg)
    except sdk.ResultError as exc:
        # Raised after every error result, which was already yielded and recorded.
        rec.on_exception(exc, expected=rec.evidence["result"] is not None)


FAKE_TRANSPORT_ENV = "TORCA_TEST_FAKE_SDK_FIXTURE"
"""Set by tests only (``torca.testing.fake_sdk_transport.FIXTURE_ENV``)."""


def _test_transport() -> Any:  # noqa: ANN401 - an SDK Transport or None
    if not os.environ.get(FAKE_TRANSPORT_ENV):
        return None
    from torca.testing.fake_sdk_transport import FakeSDKTransport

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
                ImportError("claude-agent-sdk is not installed; install torca[claude]"),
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
