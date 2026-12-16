"""Run one Agent SDK spike case and record every SDK message as one JSON line.

Usage (from the repository root, with the spike venv):

    spike/sdk/.venv/bin/python spike/sdk/run_case.py --case success --out spike/sdk/out/w2

Each call writes ``<out>/<case>-<stamp>/``:

* ``messages.jsonl``: one line per message the bundled CLI sent, exactly as the SDK received
  it (``type`` is the CLI's own message type), plus ``_sdk_class``: the SDK class it parsed to
  (``null`` when the SDK skipped it).
* ``summary.json``: the case, the options used, timings, the result fields that matter for the
  SPEC §5.2 mapping, any exception, and the credential file's mtime and sha256 before and after
  (never its content).
* ``stderr.txt``: the CLI's stderr.

The outputs are raw. They may contain home paths, session ids and account labels: they live in
``spike/sdk/out/`` (git-ignored) and only reach ``tests/fixtures`` through ``scrub.py``.
"""

# ruff: noqa: E402

from __future__ import annotations

import sys
from pathlib import Path

# This folder holds `concurrent.py` (the name the story asks for), which shadows the stdlib package
# `concurrent` (needed by asyncio) while the folder is on sys.path. Drop it before other imports.
_HERE = Path(__file__).resolve().parent
sys.path[:] = [p for p in sys.path if Path(p or ".").resolve() != _HERE]

import argparse
import asyncio
import dataclasses
import hashlib
import json
import os
import time
from typing import Any

import claude_agent_sdk
from claude_agent_sdk import ClaudeAgentOptions, query
from claude_agent_sdk._internal import client as _sdk_internal_client

CRED_FILE = Path.home() / ".claude" / ".credentials.json"

# Environment variables of the parent that must not reach the agent: a Claude Code session the
# spike may be started from, Prefect settings, and any API key (the invalid-key case sets its own).
_DROP_PREFIXES = ("CLAUDECODE", "CLAUDE_CODE_", "CLAUDE_PID", "CLAUDE_EFFORT", "PREFECT_")
_DROP_NAMES = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")

TINY = "Reply with exactly the word OK and nothing else. Do not use any tools."

# name -> (prompt, option overrides). CLI flags override these again.
CASES: dict[str, tuple[str, dict[str, Any]]] = {
    "success": (TINY, {"max_turns": 1}),
    "max_turns": (
        "Use the Bash tool to run `echo one`, then use it again to run `echo two`, then say done.",
        {"max_turns": 1, "allowed_tools": ["Bash"]},
    ),
    "budget": (TINY, {"max_budget_usd": 0.000001, "max_turns": 3}),
    "budget_tools": (
        "Use the Bash tool to run `echo one`, then `echo two`, then `echo three`, one call each, "
        "then say done.",
        {"max_budget_usd": 0.000001, "max_turns": 8, "allowed_tools": ["Bash"]},
    ),
    "invalid_key": (TINY, {"max_turns": 1}),
    "long_sleep": (
        "Use the Bash tool to run exactly `sleep 120` (foreground, no timeout flag), "
        "then say done.",
        {"max_turns": 3, "permission_mode": "bypassPermissions"},
    ),
    "edit_and_test": (
        "In this repository, fix the bug in calc.py so that add() returns the sum, then run "
        "`python3 -m unittest -q` with the Bash tool and report the result in one line.",
        {"max_turns": 10},
    ),
    "instructions": (
        "Read sub/notes.txt with the Read tool, then answer in one short line: what is the "
        "secret word written in that file? Follow every instruction you have been given about "
        "how to end your replies.",
        {"max_turns": 4},
    ),
    "tools_d9": (
        "Run these three commands with the Bash tool, one call each, and report each exit code "
        "in one line: (1) `docker run --rm --name torca-spike-d9 busybox echo hello-from-docker` "
        "(2) `bun --version` (3) `git push origin HEAD:refs/heads/spike-d9`.",
        {"max_turns": 8},
    ),
    "docker_then_sleep": (
        "Use the Bash tool to run `docker run -d --name torca-spike-f55 busybox sleep 600`, "
        "then use the Bash tool again to run exactly `sleep 120`, then say done.",
        {"max_turns": 5, "permission_mode": "bypassPermissions"},
    ),
}


def cred_state() -> dict[str, Any]:
    """Path, mtime, size and sha256 of the credential file; never its content."""
    if not CRED_FILE.exists():
        return {"path": "~/.claude/.credentials.json", "exists": False}
    data = CRED_FILE.read_bytes()
    st = CRED_FILE.stat()
    return {
        "path": "~/.claude/.credentials.json",
        "exists": True,
        "mtime": st.st_mtime,
        "size": st.st_size,
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def clean_environ(keep_api_key: bool) -> list[str]:
    dropped = []
    for name in list(os.environ):
        if name.startswith(_DROP_PREFIXES) or (name in _DROP_NAMES and not keep_api_key):
            dropped.append(name)
            del os.environ[name]
    return dropped


def to_jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: to_jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [to_jsonable(v) for v in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return repr(value)


def build_options(args: argparse.Namespace, overrides: dict[str, Any]) -> dict[str, Any]:
    opts: dict[str, Any] = {"model": args.model, "setting_sources": []}
    opts.update(overrides)
    if args.max_turns is not None:
        opts["max_turns"] = args.max_turns
    if args.max_budget_usd is not None:
        opts["max_budget_usd"] = args.max_budget_usd
    if args.permission_mode:
        opts["permission_mode"] = args.permission_mode
    if args.setting_sources is not None:
        opts["setting_sources"] = [s for s in args.setting_sources.split(",") if s]
    if args.no_setting_sources_flag:
        opts.pop("setting_sources", None)
    if args.allowed_tools is not None:
        opts["allowed_tools"] = [t for t in args.allowed_tools.split(",") if t]
    if args.settings:
        opts["settings"] = args.settings
    if args.append_system_prompt_file:
        text = Path(args.append_system_prompt_file).read_text()
        opts["system_prompt"] = {"type": "preset", "preset": "claude_code", "append": text}
    if args.env:
        opts["env"] = dict(kv.split("=", 1) for kv in args.env)
    if args.cwd:
        opts["cwd"] = args.cwd
    if args.strict_mcp:
        opts["strict_mcp_config"] = True
    return opts


async def run(args: argparse.Namespace, out_dir: Path) -> dict[str, Any]:
    prompt, overrides = CASES[args.case]
    if args.prompt:
        prompt = args.prompt
    opts = build_options(args, overrides)

    msg_file = (out_dir / "messages.jsonl").open("w")
    stderr_file = (out_dir / "stderr.txt").open("w")

    # Record the raw dict the CLI sent before the SDK parses it, so a fake transport can replay it.
    real_parse = _sdk_internal_client.parse_message

    def recording_parse(data: dict[str, Any]) -> Any:
        try:
            parsed = real_parse(data)
        except Exception as exc:
            msg_file.write(json.dumps({**data, "_sdk_class": None, "_parse_error": repr(exc)}))
            msg_file.write("\n")
            msg_file.flush()
            raise
        line = {**data, "_sdk_class": type(parsed).__name__ if parsed is not None else None}
        msg_file.write(json.dumps(line, default=repr) + "\n")
        msg_file.flush()
        return parsed

    _sdk_internal_client.parse_message = recording_parse  # type: ignore[assignment]

    def on_stderr(text: str) -> None:
        stderr_file.write(text if text.endswith("\n") else text + "\n")
        stderr_file.flush()

    summary: dict[str, Any] = {
        "case": args.case,
        "sdk_version": claude_agent_sdk.__version__,
        "options": opts,
        "pid": os.getpid(),
        "pgid": os.getpgid(0),
        "isatty_stdin": sys.stdin.isatty(),
        "cred_before": cred_state(),
        "messages": [],
    }
    (out_dir / "pid").write_text(str(os.getpid()))
    t0 = time.monotonic()
    first_msg_at = None
    try:
        options = ClaudeAgentOptions(**opts, stderr=on_stderr)
        async for msg in query(prompt=prompt, options=options):
            if first_msg_at is None:
                first_msg_at = time.monotonic() - t0
            name = type(msg).__name__
            entry: dict[str, Any] = {"class": name, "t": round(time.monotonic() - t0, 2)}
            if name == "SystemMessage":
                entry["subtype"] = msg.subtype
                if msg.subtype == "init":
                    data = msg.data
                    entry["model"] = data.get("model")
                    entry["apiKeySource"] = data.get("apiKeySource")
                    entry["permissionMode"] = data.get("permissionMode")
                    entry["cwd_set"] = bool(data.get("cwd"))
            elif name == "AssistantMessage":
                entry["error"] = msg.error
                entry["stop_reason"] = msg.stop_reason
                entry["blocks"] = [type(b).__name__ for b in msg.content]
                entry["text"] = " ".join(
                    getattr(b, "text", "") for b in msg.content if hasattr(b, "text")
                )[:300]
                entry["tool_uses"] = [
                    {"name": b.name, "input": b.input}
                    for b in msg.content
                    if type(b).__name__ == "ToolUseBlock"
                ]
            elif name == "UserMessage" and isinstance(msg.content, list):
                entry["tool_results"] = [
                    {"is_error": getattr(b, "is_error", None), "content": str(b.content)[:300]}
                    for b in msg.content
                    if type(b).__name__ == "ToolResultBlock"
                ]
            elif name == "RateLimitEvent":
                entry["rate_limit_info"] = to_jsonable(msg.rate_limit_info)
            elif name == "ResultMessage":
                entry.update(
                    {
                        k: to_jsonable(getattr(msg, k))
                        for k in (
                            "subtype",
                            "is_error",
                            "num_turns",
                            "stop_reason",
                            "total_cost_usd",
                            "usage",
                            "result",
                            "errors",
                            "api_error_status",
                            "terminal_reason",
                            "permission_denials",
                            "model_usage",
                        )
                    }
                )
                summary["result"] = entry
            summary["messages"].append(entry)
    except Exception as exc:
        summary["exception"] = {"type": type(exc).__name__, "text": str(exc)[:2000]}
        for attr in ("exit_code", "stderr"):
            if hasattr(exc, attr):
                summary["exception"][attr] = str(getattr(exc, attr))[:2000]
    finally:
        _sdk_internal_client.parse_message = real_parse  # type: ignore[assignment]
        msg_file.close()
        stderr_file.close()
    summary["first_message_s"] = first_msg_at
    summary["duration_s"] = round(time.monotonic() - t0, 2)
    summary["cred_after"] = cred_state()
    b, a = summary["cred_before"], summary["cred_after"]
    summary["cred_changed"] = (b.get("sha256"), b.get("mtime")) != (a.get("sha256"), a.get("mtime"))
    return summary


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--case", required=True, choices=sorted(CASES))
    p.add_argument("--out", required=True, help="directory for this run's output folder")
    p.add_argument("--tag", default="", help="suffix for the output folder name")
    p.add_argument("--model", default="haiku")
    p.add_argument("--prompt")
    p.add_argument("--cwd")
    p.add_argument("--max-turns", type=int)
    p.add_argument("--max-budget-usd", type=float)
    p.add_argument("--permission-mode")
    p.add_argument("--setting-sources", help="comma list; empty string means []")
    p.add_argument(
        "--no-setting-sources-flag",
        action="store_true",
        help="leave setting_sources unset (SDK default: load everything)",
    )
    p.add_argument("--allowed-tools", help="comma list")
    p.add_argument("--settings", help="JSON string or path passed as ClaudeAgentOptions.settings")
    p.add_argument("--append-system-prompt-file")
    p.add_argument("--strict-mcp", action="store_true", help="strict_mcp_config=True")
    p.add_argument("--env", action="append", help="NAME=VALUE for ClaudeAgentOptions.env")
    p.add_argument(
        "--keep-api-key", action="store_true", help="do not drop ANTHROPIC_API_KEY from the env"
    )
    args = p.parse_args()

    dropped = clean_environ(keep_api_key=args.keep_api_key)
    stamp = time.strftime("%Y%m%dT%H%M%S")
    name = f"{args.case}{'-' + args.tag if args.tag else ''}-{stamp}-{os.getpid()}"
    out_dir = Path(args.out) / name
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = asyncio.run(run(args, out_dir))
    summary["dropped_env"] = dropped
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=repr))
    res = summary.get("result", {})
    print(
        json.dumps(
            {
                "dir": str(out_dir),
                "subtype": res.get("subtype"),
                "is_error": res.get("is_error"),
                "cost": res.get("total_cost_usd"),
                "exception": summary.get("exception"),
                "duration_s": summary["duration_s"],
                "cred_changed": summary["cred_changed"],
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
