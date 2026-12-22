"""The base of runners whose agent is a torca-owned child that writes JSON event files (R28 (1)).

A stream runner starts one child process per job, in its own process group, through
``ctx.process`` (scrubbed environment, time limit, redacted log). While the child runs,
:class:`StreamRunner` forwards its progress lines (``PROGRESS_FILE``) through ``ctx.emit``, and on
``ctx.cancel_requested()`` it signals the child's group (``SIGTERM``, then ``SIGKILL`` after a grace
period). When the child has ended it reads the final evidence (``RESULT_FILE``) into the runner's
evidence model (:attr:`StreamRunner.evidence_model`, a :class:`StreamEvidence`) and hands it to
:meth:`StreamRunner.map_events`, the runner's mapping table. The child writes the same model, so
writer and reader share one type.

A subclass sets :attr:`~StreamRunner.provider`, :attr:`~StreamRunner.TESTED_VERSIONS`,
:attr:`~StreamRunner.evidence_model` and the file names, and implements
:meth:`~StreamRunner.argv`, :meth:`~StreamRunner.env` and :meth:`~StreamRunner.map_events`.
``docs/runners-stream.md`` explains how to write one.

Import boundary: like every plug-in module, this one imports only ``torca.contracts``,
``torca.plugins`` and the standard library (plus ``packaging`` and ``pydantic``).
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import stat
import tempfile
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, ClassVar

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version
from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    ValidatorFunctionWrapHandler,
    WrapValidator,
)

from torca.plugins import Outcome, RunContext, RunnerRequest, RunnerResult
from torca.redact import Redactor, get_redactor

__all__ = [
    "AGENT_LOG",
    "CANCEL_GRACE_S",
    "CONSOLE_FILE",
    "POLL_S",
    "PROGRESS_INTERVAL_S",
    "ConsoleForwarder",
    "ProgressForwarder",
    "SetupFailed",
    "Side",
    "StreamEnd",
    "StreamEvidence",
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


def _none_if_misfit(value: object, handler: ValidatorFunctionWrapHandler) -> object:
    try:
        return handler(value)
    except ValidationError:
        return None


type Side[T] = Annotated[T | None, WrapValidator(_none_if_misfit)]
"""An evidence field that does not decide the outcome (tokens, cost, usage windows, texts).

A value that does not fit is dropped alone, as ``None``: an agent CLI that changes one number must
not turn finished work into a run without a result. Fields that decide the outcome are strict.
"""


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


CONSOLE_FILE = "console.log"
"""The agent's console file in the job's log folder (``docs/security.md``)."""
CONSOLE_HOLD = 512
"""Characters at the end of the console text that are held back, so a secret that was written in
two pieces is still caught by the second redaction pass."""
CONSOLE_IDLE_S = 1.0
"""A held tail is released after this long without new text, so that a quiet agent is seen."""
CONSOLE_INTERVAL_S = 1.0
"""At most one run-log record per this many seconds (while the record budget lasts)."""
CONSOLE_RECORD_BUDGET = 1000
"""Run-log records sent at the interval above; after that a record is sent only once
:data:`CONSOLE_BATCH_BYTES` are ready. This bounds the rows one run adds to Prefect's database."""
CONSOLE_BATCH_BYTES = 16 * 1024
CONSOLE_RECORD_MAX = 64 * 1024
"""Bytes of one run-log record (a record holds many lines)."""
CONSOLE_SEND_MAX = 3 * 1024 * 1024
"""Bytes sent per run, at most; the console file itself is capped at 2.5 MiB."""
_CONSOLE_READ_MAX = 256 * 1024
_CONSOLE_PENDING_MAX = 1024 * 1024
_CONSOLE_CONTEXT = 64
_CONSOLE_LINE_MAX = 8 * 1024


class ConsoleForwarder:
    """Tails the agent's console file and sends its new complete lines to the run log.

    The child already redacted the file with what it knew. This is a second pass with the job's
    redactor, which knows every resolved secret: the newest :data:`CONSOLE_HOLD` characters stay
    unsent (and are redacted with the text that follows them) so that a secret written in two
    pieces is replaced; the tail is released after :data:`CONSOLE_IDLE_S` without new text and at
    the end. The file is read without following a symlink and only if it is a regular file of this
    user. Every failure is swallowed: the run log is a convenience, never a reason to end a job.
    """

    def __init__(
        self,
        path: Path,
        send: Callable[[str], None],
        *,
        redactor: Redactor | None = None,
        interval_s: float = CONSOLE_INTERVAL_S,
        idle_s: float = CONSOLE_IDLE_S,
        hold: int = CONSOLE_HOLD,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._path = path
        self._send = send
        self._redactor = redactor or get_redactor()
        self._interval_s = interval_s
        self._idle_s = idle_s
        self._hold = hold
        self._clock = clock
        self._offset = self._size()  # what an earlier attempt of this job left is not ours
        self._raw = b""
        self._pending = ""  # complete lines read, not yet redacted for good
        self._context = ""  # the raw text just before ``_pending``, for look-behinds
        self._ready: list[str] = []  # redacted lines, not yet sent
        self._ready_bytes = 0
        self._grown = clock()
        self._last_send: float | None = None
        self._records = 0
        self._sent_bytes = 0
        self._stopped = False
        self.error: str | None = None
        """Why forwarding stopped early (``console_forward_error`` in ``result.json``), else
        ``None``. A full run log is not an error: it says so in the log itself."""

    def _size(self) -> int:
        try:
            return self._path.lstat().st_size if self._path.is_file() else 0
        except OSError:
            return 0

    def poll(self, *, final: bool = False) -> None:
        """Read what is new and send what is due; ``final`` releases everything."""
        if self._stopped:
            return
        try:
            reason = self._read()
            if reason is not None:
                # The text read before the file went wrong is still this job's: it goes out
                # first, so the reason is the last line of the run log, whatever the timing.
                with contextlib.suppress(Exception):
                    self._release(True)
                    self._flush(True)
                self._stop(reason)
                return
            self._release(final)
            self._flush(final)
        except Exception as exc:
            self._stop(f"{type(exc).__name__}: {exc}")

    def _stop(self, reason: str) -> None:
        """Stop for good; say so in the run log while it still takes lines."""
        self._stopped = True
        self.error = reason[:200]
        if self._sent_bytes < CONSOLE_SEND_MAX:
            with contextlib.suppress(Exception):
                self._send(f"[console forwarding stopped] {self.error}")

    def _read(self) -> str | None:
        """Read what is new; return why forwarding must stop, else ``None``."""
        flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            fd = os.open(self._path, flags)
        except OSError:
            return None  # not there yet (or a symlink: never followed)
        with os.fdopen(fd, "rb") as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
                return "console file is not a regular file of this user"
            if st.st_size < self._offset:  # replaced under us: the old text is not this file's
                return "console file shrank"
            f.seek(self._offset)
            data = f.read(_CONSOLE_READ_MAX)
        self._offset += len(data)
        if data:
            self._grown = self._clock()
        data = self._raw + data
        cut = data.rfind(b"\n") + 1
        self._raw = data[cut:][:_CONSOLE_PENDING_MAX]
        self._pending += data[:cut].decode("utf-8", "replace")
        return None

    def _release(self, final: bool) -> None:
        """Redact the part of ``_pending`` that later text can no longer change."""
        text = self._pending
        if final:
            text += self._raw.decode("utf-8", "replace")
            self._raw = b""
        if not text:
            return
        idle = self._clock() - self._grown >= self._idle_s
        if final or idle or len(text) > _CONSOLE_PENDING_MAX:
            end = len(text)
        else:
            end = text.rfind("\n", 0, max(0, len(text) - self._hold)) + 1
        buf = self._context + text
        base = len(self._context)
        end += base
        out: str | None = None
        while end > base:
            piece, used = self._redactor.redact_prefix(buf, end, base)
            if used >= end:
                out = piece
                break
            end = buf.rfind("\n", base, used) + 1  # a match crosses the end: stop before it
        if not out:
            return
        self._context = (self._context + buf[base:end])[-_CONSOLE_CONTEXT:]
        self._pending = buf[end:]
        lines = out.removesuffix("\n").split("\n")
        self._ready += (line[:_CONSOLE_LINE_MAX] for line in lines)
        self._ready_bytes += len(out.encode("utf-8", "replace"))

    def _flush(self, final: bool) -> None:
        if not self._ready:
            return
        now = self._clock()
        if self._records < CONSOLE_RECORD_BUDGET:
            due = self._last_send is None or now - self._last_send >= self._interval_s
        else:
            due = self._ready_bytes >= CONSOLE_BATCH_BYTES
        if not (due or final):
            return
        lines, self._ready, self._ready_bytes = self._ready, [], 0
        record: list[str] = []
        size = 0
        for line in [*lines, None]:
            width = 0 if line is None else len(line.encode("utf-8", "replace")) + 1
            if record and (line is None or size + width > CONSOLE_RECORD_MAX):
                self._emit("\n".join(record))
                record, size = [], 0
            if line is not None:
                record.append(line)
                size += width
        self._last_send = now

    def _emit(self, text: str) -> None:
        if self._sent_bytes >= CONSOLE_SEND_MAX:
            return
        self._sent_bytes += len(text.encode("utf-8", "replace")) + 1
        self._records += 1
        if self._sent_bytes >= CONSOLE_SEND_MAX:
            text += "\n[console not sent any further: the run log is full]"
        self._send(text)


@dataclass(frozen=True)
class StreamEnd:
    """How the child process ended; given to :meth:`StreamRunner.map_events` with the evidence."""

    timed_out: bool
    timeout_s: float | None
    cancelled: bool
    exit_code: int | None
    signal: int | None
    stderr_tail: str


class StreamEvidence(BaseModel):
    """The base of a runner's evidence model: what its child writes to ``RESULT_FILE``.

    The child builds the model and writes it; :func:`read_evidence` parses the file into it once,
    and the mapping reads attributes. Fields a newer child adds are ignored by an older reader;
    fields an older child did not write get their defaults.
    """

    model_config = ConfigDict(extra="ignore")

    console_forward_error: str | None = None
    """Why the run log stopped taking the console early (:attr:`ConsoleForwarder.error`); added by
    :meth:`StreamRunner.run`, not by the child."""


class SetupFailed(Exception):
    """Raised by a hook (:meth:`~StreamRunner.stdin`, ``env``, ``argv``) to end the run before the
    child starts; ``run`` returns ``result``."""

    def __init__(self, result: RunnerResult) -> None:
        super().__init__(result.detail)
        self.result = result


class StreamRunner[E: StreamEvidence](ABC):
    """Generic part of a runner whose agent is a child process writing JSON files (R28 (1)).

    Subclasses must set :attr:`provider` and :attr:`evidence_model` and implement :meth:`argv`,
    :meth:`env` and :meth:`map_events`. They implement ``probe`` and ``credentials`` of
    :class:`~torca.plugins.Runner` themselves.
    """

    evidence_model: type[E]
    """The model of ``RESULT_FILE``, written by the child and read by :meth:`run`."""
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
    CONSOLE_FILE: ClassVar[str | None] = None
    """The agent's console file in ``req.log_dir`` (:class:`ConsoleForwarder`); ``None``: none."""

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
    def map_events(self, events: E | None, end: StreamEnd) -> RunnerResult:
        """Map the child's evidence and how it ended to a :class:`RunnerResult`.

        ``events`` is ``None`` when the child wrote no evidence, or none that fits
        :attr:`evidence_model`; :func:`no_result` is the default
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
        console = (
            ConsoleForwarder(log_dir / self.CONSOLE_FILE, ctx.log_lines)
            if self.CONSOLE_FILE and ctx.log_sink is not None
            else None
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
                if console is not None:
                    console.poll()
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
            if console is not None:
                console.poll(final=True)

        end = StreamEnd(
            timed_out=proc.timed_out,
            timeout_s=req.limits.timeout_s,
            cancelled=cancelled.is_set(),
            exit_code=proc.exit_code,
            signal=proc.signal,
            stderr_tail=proc.stderr_tail,
        )
        evidence = read_evidence(log_dir / self.RESULT_FILE, self.evidence_model)
        if evidence is not None and console is not None and console.error is not None:
            evidence = evidence.model_copy(update={"console_forward_error": console.error})
            _write_evidence(log_dir / self.RESULT_FILE, evidence)
        return self.map_events(evidence, end)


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


def read_evidence[E: StreamEvidence](path: Path, model: type[E]) -> E | None:
    """The evidence in ``path`` as ``model``, or ``None`` if it is missing, broken or does not fit.

    Evidence that does not fit ``model`` (``result`` a list where an object belongs, say) is
    treated like missing evidence: the mapping's no-result row, never an exception.

    The agent writes in the same folder, so the file may be a symlink, a FIFO, a hard link to some
    other file or a huge file. Only a regular file with one link and at most 4 MiB is read, and
    the open never blocks on a FIFO.
    """
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        with os.fdopen(fd, "rb") as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > _EVIDENCE_MAX:
                return None
            data = f.read(_EVIDENCE_MAX + 1)
    except OSError:
        return None
    try:
        return model.model_validate_json(data)
    except ValidationError:  # also broken JSON and a JSON value that is not an object
        return None


_EVIDENCE_MAX = 4 * 1024 * 1024


def _write_evidence(path: Path, evidence: StreamEvidence) -> None:
    """Write ``evidence`` back to ``path`` (atomically); a failure leaves the file as it was.

    The temporary file gets a random name and is created exclusively, so a symlink the agent may
    have planted under a fixed name is never followed. ``os.replace`` then replaces ``path`` itself.
    """
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
    tmp = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(evidence.model_dump_json(by_alias=True, exclude_unset=True))
        os.replace(tmp, path)
    except OSError:
        tmp.unlink(missing_ok=True)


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
