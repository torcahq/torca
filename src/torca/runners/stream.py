"""The base of runners whose agent is a torca-owned child that writes JSON event files (R28 (1)).

A stream runner starts one child process per job, in its own process group, through
``ctx.process`` (scrubbed environment, time limit, redacted log). While the child runs,
:class:`StreamRunner` forwards its progress lines (``PROGRESS_FILE``) through ``ctx.emit``, and on
``ctx.cancel_requested()`` it signals the child's group (``SIGTERM``, then ``SIGKILL`` after a grace
period). When the child has ended it reads the final evidence (``RESULT_FILE``) and hands it to
:meth:`StreamRunner.map_events`, the runner's mapping table.

A subclass sets :attr:`~StreamRunner.provider`, :attr:`~StreamRunner.TESTED_VERSIONS` and the file
names, and implements :meth:`~StreamRunner.argv`, :meth:`~StreamRunner.env` and
:meth:`~StreamRunner.map_events`. ``docs/runners-stream.md`` explains how to write one.

Import boundary: like every plug-in module, this one imports only ``torca.contracts``,
``torca.plugins`` and the standard library (plus ``packaging``).
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version

from torca.plugins import Outcome, RunContext, RunnerRequest, RunnerResult

__all__ = [
    "AGENT_LOG",
    "CANCEL_GRACE_S",
    "POLL_S",
    "PROGRESS_INTERVAL_S",
    "ProgressForwarder",
    "SetupFailed",
    "StreamEnd",
    "StreamRunner",
    "no_result",
    "read_evidence",
    "signal_group",
]

PROGRESS_INTERVAL_S = 5.0
"""At most one progress line per this many seconds reaches ``ctx.emit``."""
AGENT_LOG = "agent.log"
"""The child's redacted stdout and stderr, in the job's log folder."""
POLL_S = 0.25
"""How often the watcher reads progress and checks for a cancel."""
CANCEL_GRACE_S = 10.0
"""Seconds between ``SIGTERM`` and ``SIGKILL`` to the child's group after a cancel."""


class ProgressForwarder:
    """Reads the child's progress file as it grows and forwards it through ``emit``.

    Each line is a JSON object with a ``kind``. ``progress`` lines are throttled: at most one per
    ``interval_s`` (the newest one waiting); the first is sent at once. ``quota.warning`` lines are
    sent at once and are not throttled. Other kinds and broken lines are ignored.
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


@dataclass(frozen=True)
class StreamEnd:
    """How the child process ended; given to :meth:`StreamRunner.map_events` with the evidence."""

    timed_out: bool
    timeout_s: float | None
    cancelled: bool
    exit_code: int | None
    signal: int | None
    stderr_tail: str


class SetupFailed(Exception):
    """Raised by a hook (:meth:`~StreamRunner.stdin`, ``env``, ``argv``) to end the run before the
    child starts; ``run`` returns ``result``."""

    def __init__(self, result: RunnerResult) -> None:
        super().__init__(result.detail)
        self.result = result


class StreamRunner(ABC):
    """Generic part of a runner whose agent is a child process writing JSON files (R28 (1)).

    Subclasses must set :attr:`provider` and implement :meth:`argv`, :meth:`env` and
    :meth:`map_events`. They implement ``probe`` and ``credentials`` of
    :class:`~torca.plugins.Runner` themselves.
    """

    provider: ClassVar[str]
    """The quota account family of this runner (``anthropic``, ``openai``, ``google``; R28 (4))."""
    TESTED_VERSIONS: ClassVar[str] = ""
    """A ``packaging`` specifier of the agent versions this runner was tested with; empty: any."""

    RESULT_FILE: ClassVar[str] = "result.json"
    """The child's final evidence (a JSON object), in ``req.log_dir``."""
    PROGRESS_FILE: ClassVar[str] = "progress.jsonl"
    """Progress lines the child appends while it runs, in ``req.log_dir``."""
    EVENTS_FILE: ClassVar[str] = "events.jsonl"
    """The child's raw event stream, kept for debugging; deleted before each run."""

    progress_interval_s: float = PROGRESS_INTERVAL_S
    last_pgid: int | None = None
    """Process group of the latest child, for callers that record it (``meta.json``)."""

    # ------------------------------------------------------------------------------------ hooks

    @abstractmethod
    def argv(self, req: RunnerRequest) -> Sequence[str]:
        """The child's command line."""

    @abstractmethod
    def env(self, req: RunnerRequest) -> dict[str, str]:
        """The child's whole environment (build it with ``scrub_env``)."""

    def stdin(self, req: RunnerRequest) -> bytes | None:
        """What the child reads on standard input (default: nothing). Called before :meth:`env`."""
        return None

    @abstractmethod
    def map_events(self, events: Mapping[str, Any] | None, end: StreamEnd) -> RunnerResult:
        """Map the child's evidence and how it ended to a :class:`RunnerResult`.

        ``events`` is ``None`` when the child wrote no evidence; :func:`no_result` is the default
        rule for that case (timeout, cancel, otherwise ``INFRA_FAILURE`` with ``no_result``).
        """

    def version_warning(self, version: str | None) -> str | None:
        """A soft warning when ``version`` lies outside :attr:`TESTED_VERSIONS`, else ``None``.

        ``probe`` shows it; it never makes the runner unavailable.
        """
        if not self.TESTED_VERSIONS or not version:
            return None
        try:
            spec = SpecifierSet(self.TESTED_VERSIONS)
            parsed = Version(version)
        except (InvalidSpecifier, InvalidVersion):
            return f"version {version} not checked against the tested range {self.TESTED_VERSIONS}"
        if parsed in spec:
            return None
        return (
            f"version {version} is outside the tested range {self.TESTED_VERSIONS}; "
            "it may work, but torca was not tested with it"
        )

    # -------------------------------------------------------------------------------------- run

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        """Run the child to its end, forward progress, honour a cancel, map the evidence."""
        try:
            stdin = self.stdin(req)
            env = self.env(req)
            argv = list(self.argv(req))
        except SetupFailed as exc:
            return exc.result

        log_dir = req.log_dir
        log_dir.mkdir(parents=True, exist_ok=True)
        for name in (self.RESULT_FILE, self.EVENTS_FILE, self.PROGRESS_FILE):
            (log_dir / name).unlink(missing_ok=True)

        forwarder = ProgressForwarder(
            log_dir / self.PROGRESS_FILE, ctx.emit, interval_s=self.progress_interval_s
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
            while not stop.wait(POLL_S):
                forwarder.poll()
                if not pgid_box:
                    continue
                if cancel_sent is None and _cancel_requested(ctx):
                    cancelled.set()
                    cancel_sent = time.monotonic()
                    signal_group(pgid_box[0], signal.SIGTERM)
                elif cancel_sent is not None and time.monotonic() - cancel_sent > CANCEL_GRACE_S:
                    signal_group(pgid_box[0], signal.SIGKILL)
                    cancel_sent = float("inf")

        watcher = threading.Thread(
            target=watch, name=f"torca-{self.provider}-{req.job_key}", daemon=True
        )
        watcher.start()
        try:
            proc = ctx.process.run(
                argv,
                timeout_s=req.limits.timeout_s,
                log_path=log_dir / AGENT_LOG,
                env=env,
                cwd=req.workspace,
                on_start=on_start,
                stdin=stdin,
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

        end = StreamEnd(
            timed_out=proc.timed_out,
            timeout_s=req.limits.timeout_s,
            cancelled=cancelled.is_set(),
            exit_code=proc.exit_code,
            signal=proc.signal,
            stderr_tail=proc.stderr_tail,
        )
        return self.map_events(read_evidence(log_dir / self.RESULT_FILE), end)


# ----------------------------------------------------------------------------------------- helpers


def no_result(end: StreamEnd, **common: Any) -> RunnerResult:  # noqa: ANN401
    """The rule for a child that wrote no evidence: timeout, cancel, else ``INFRA_FAILURE``.

    ``common`` is passed on to :class:`RunnerResult` (for example ``runner_version``).
    """
    if end.timed_out:
        limit = f" after {end.timeout_s:g} s" if end.timeout_s else ""
        return RunnerResult(outcome=Outcome.TIMEOUT, detail=f"agent timed out{limit}", **common)
    if end.cancelled:
        return RunnerResult(outcome=Outcome.CANCELLED, detail="job cancelled", **common)
    if end.signal is not None:
        how = f"killed by signal {end.signal}"
    elif end.exit_code:
        how = f"exited with code {end.exit_code}"
    else:
        how = "exited"
    tail = end.stderr_tail.strip().splitlines()[-1:] if end.stderr_tail else []
    return RunnerResult(
        outcome=Outcome.INFRA_FAILURE,
        detail=f"agent {how} without a result" + (f": {tail[0]}" if tail else ""),
        error_kind="no_result",
        **common,
    )


def read_evidence(path: Path) -> dict[str, Any] | None:
    """The JSON object in ``path``, or ``None`` if it is missing, broken or not an object."""
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def signal_group(pgid: int, sig: signal.Signals) -> None:
    """Send ``sig`` to process group ``pgid``; never to group 1 or to torca's own group."""
    if pgid > 1 and pgid != os.getpgrp():
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, sig)


def _cancel_requested(ctx: RunContext) -> bool:
    try:
        return bool(ctx.cancel_requested())
    except Exception:
        return False
