"""A fake Agent SDK transport that replays recorded message streams (no binary, no network).

The ``claude_agent`` child passes :class:`FakeSDKTransport` to ``claude_agent_sdk.query()`` when
the environment variable :data:`FIXTURE_ENV` names a recorded stream (one CLI message per line, as
in ``tests/fixtures/runner_output/claude_agent/*.jsonl``; keys starting with ``_`` are dropped,
and a line ``{"_sleep_s": <seconds>}`` is a pause in the replay, not a message).
Only tests set it. The SDK then runs its real control protocol and message parser over the
replayed lines, so the child sees the same typed messages as with the real binary.

:data:`OPTIONS_ENV` may hold a JSON object with:

* ``truncate`` (bool): stop before the first ``result`` message, as if the stream broke off;
* ``exit_code`` (int or null): after the last line, fail like a CLI that exited with this code.
  Default: ``1`` when the last result has ``is_error`` (what the real CLI does; the SDK then
  raises ``ResultError``), else none;
* ``delay_s`` (float): wait this long before each replayed message;
* ``hang`` (bool): after the last line keep the stream open, like a Claude process that still
  waits for a background command;
* ``spawn`` (list of str): start this command (in a new session, as the Claude binary starts Bash
  commands) when the replay starts, and leave it running;
* ``result_quiet_s`` (float): read by the child in place of its ``RESULT_QUIET_S``;
* ``env_dump`` (path): write the names of the child's environment variables there as JSON (values
  only for :data:`DUMP_VALUES`), so a test can check what reached the agent.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from claude_agent_sdk import ProcessError, Transport

__all__ = ["DUMP_VALUES", "FIXTURE_ENV", "OPTIONS_ENV", "FakeSDKTransport", "load_fixture"]

FIXTURE_ENV = "TORCA_TEST_FAKE_SDK_FIXTURE"
OPTIONS_ENV = "TORCA_TEST_FAKE_SDK_OPTIONS"
DUMP_VALUES = ("ENABLE_CLAUDEAI_MCP_SERVERS",)

_END = object()


def load_fixture(path: Path, *, truncate: bool = False) -> list[dict[str, Any]]:
    """The messages of a recorded stream, without the recorder's own ``_…`` keys."""
    messages: list[dict[str, Any]] = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        raw = json.loads(line)
        if set(raw) == {"_sleep_s"}:
            messages.append(raw)
            continue
        msg = {k: v for k, v in raw.items() if not k.startswith("_")}
        if truncate and msg.get("type") == "result":
            break
        messages.append(msg)
    return messages


class FakeSDKTransport(Transport):
    """Answers the SDK's control requests and replays ``messages`` after the prompt arrives."""

    def __init__(
        self,
        messages: list[dict[str, Any]],
        *,
        exit_code: int | None = None,
        delay_s: float = 0.0,
        env_dump: Path | None = None,
        hang: bool = False,
        spawn: list[str] | None = None,
        result_quiet_s: float | None = None,
    ) -> None:
        self.messages = messages
        self.exit_code = exit_code
        self.delay_s = delay_s
        self.env_dump = env_dump
        self.hang = hang
        self.spawn = spawn
        self.result_quiet_s = result_quiet_s
        self.spawned: subprocess.Popen[bytes] | None = None
        self.control_requests: list[dict[str, Any]] = []
        self.prompts: list[dict[str, Any]] = []
        self._queue: asyncio.Queue[object] = asyncio.Queue()
        self._ready = False
        self._replay: asyncio.Task[None] | None = None

    @classmethod
    def from_environ(cls) -> FakeSDKTransport:
        """Build from :data:`FIXTURE_ENV` and :data:`OPTIONS_ENV`."""
        opts: dict[str, Any] = json.loads(os.environ.get(OPTIONS_ENV) or "{}")
        messages = load_fixture(Path(os.environ[FIXTURE_ENV]), truncate=bool(opts.get("truncate")))
        if "exit_code" in opts:
            exit_code = opts["exit_code"]
        else:
            last = messages[-1] if messages else {}
            exit_code = 1 if last.get("type") == "result" and last.get("is_error") else None
        dump = opts.get("env_dump")
        return cls(
            messages,
            exit_code=exit_code,
            delay_s=float(opts.get("delay_s", 0.0)),
            env_dump=Path(dump) if dump else None,
            hang=bool(opts.get("hang")),
            spawn=opts.get("spawn"),
            result_quiet_s=opts.get("result_quiet_s"),
        )

    async def connect(self) -> None:
        self._ready = True
        if self.env_dump is not None:
            dump = {
                "names": sorted(os.environ),
                "values": {k: os.environ[k] for k in DUMP_VALUES if k in os.environ},
            }
            self.env_dump.write_text(json.dumps(dump), encoding="utf-8")

    async def write(self, data: str) -> None:
        for line in data.splitlines():
            if not line.strip():
                continue
            msg = json.loads(line)
            if msg.get("type") == "control_request":
                self.control_requests.append(msg)
                await self._queue.put(
                    {
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": msg["request_id"],
                            "response": {},
                        },
                    }
                )
            elif msg.get("type") == "user" and self._replay is None:
                self.prompts.append(msg)
                self._replay = asyncio.create_task(self._play())

    async def _play(self) -> None:
        if self.spawn:
            self.spawned = subprocess.Popen(  # noqa: S603 - a test's own command
                self.spawn,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        for msg in self.messages:
            if set(msg) == {"_sleep_s"}:
                await asyncio.sleep(float(msg["_sleep_s"]))
                continue
            if self.delay_s:
                await asyncio.sleep(self.delay_s)
            await self._queue.put(msg)
        if not self.hang:
            await self._queue.put(_END)

    async def _read(self) -> AsyncIterator[dict[str, Any]]:
        while True:
            item = await self._queue.get()
            if item is _END:
                break
            assert isinstance(item, dict)  # noqa: S101 - only dicts and _END are queued
            yield item
        if self.exit_code:
            raise ProcessError("Command failed", exit_code=self.exit_code, stderr="(fake)")

    def read_messages(self) -> AsyncIterator[dict[str, Any]]:
        return self._read()

    async def close(self) -> None:
        self._ready = False
        if self._replay is not None and not self._replay.done():
            self._replay.cancel()

    def is_ready(self) -> bool:
        return self._ready

    async def end_input(self) -> None:
        return None
