"""The topic ``log:<run key>``: a run's Prefect log while someone looks at it (R3-LOGS).

``<run key>`` is the key of the ``run`` record this Bridge sends, the job key
(``torca:<installation>:<tracker>:<id>:r<n>``); the ``logs`` messages carry it as ``run_id``. It
is mapped to the Prefect flow run that carries the tag ``torca-key:<job key>``.

Rules (SPEC-R3-UI §3.4, §4.3):

- Only with ``logs`` in ``[cloud] share`` (:attr:`LogSource.SHARE`); the connector checks it.
- A run of another installation is refused before anything is read: the job key must be this
  installation's and so must the key tag of the flow run (the ``_is_own_job`` rule of
  :mod:`torca.control.jobs`).
- Lines go out from the offset the service wants (``logs_answer.next_offset``), in chunks of at
  most ``max_log_chunk_bytes``, at most :data:`CHUNKS_PER_PASS` per topic and sync, so a long log
  never holds up the sync loop. The last chunk of a finished run says ``end``.
- Every line passes the stream redactor, which keeps the last :data:`REDACT_HOLD` characters of a
  running run back until more text arrives, so a secret split across lines or chunks is still
  replaced. The rest is sent when the run ends.
- Where each run stands is kept in memory between syncs (for :data:`MAX_FOLLOWED` runs), so a
  watched run goes on where it was. After a restart the connector first asks the service which
  offset it wants (an empty ``logs`` call).

The last :data:`TAIL_LINES` lines of a run that ended badly are sent once with ``tail``
(:meth:`LogSource.tail`, :func:`bad_ends`); the connector keeps which runs were sent in its state.
"""

from __future__ import annotations

import collections
from dataclasses import dataclass, field
from datetime import datetime
from types import ModuleType
from typing import ClassVar

from torca import prefect_io
from torca.cloud.collect._common import config_of, prefect_for
from torca.cloud.registry import Context, TopicRefused, TopicSource, TopicStream
from torca.contracts.cloud.base import Topic
from torca.contracts.cloud.messages import Logs, LogsAnswer
from torca.control.jobs import _is_own_job
from torca.core.report import FINISHED_EVENT
from torca.model import Outcome
from torca.prefect_io import LogLine, RunInfo
from torca.redact import StreamRedactor, get_redactor
from torca.store import Store

__all__ = [
    "BAD_OUTCOMES",
    "CHUNKS_PER_PASS",
    "MAX_FOLLOWED",
    "READ_LINES",
    "REDACT_HOLD",
    "TAIL_LINES",
    "LogSource",
    "bad_ends",
    "last_event_id",
    "own_prefix",
]

CHUNKS_PER_PASS = 4
"""Most ``logs`` calls for one topic in one sync pass."""

READ_LINES = 500
"""Most new Prefect lines read for one chunk."""

REDACT_HOLD = 256
"""Characters held back by the stream redactor while a run is still running."""

MAX_FOLLOWED = 64
"""Runs whose position is kept in memory; the oldest is forgotten first."""

TAIL_LINES = 200
"""Lines sent of a run that ended badly."""

BAD_OUTCOMES = frozenset(
    {
        Outcome.TASK_FAILED,
        Outcome.TIMEOUT,
        Outcome.INFRA_FAILURE,
        Outcome.QUOTA_EXHAUSTED,
        Outcome.AUTH_EXPIRED,
    }
)
"""Outcomes after which the tail of the run's log is sent."""

_LineKey = tuple[datetime, int, str]


def own_prefix(installation: str) -> str:
    """What the job keys of ``installation`` start with."""
    return f"torca:{installation}:"


def _key(line: LogLine) -> _LineKey:
    return line.timestamp, line.level, line.message


def _split(line: str, limit: int) -> list[str]:
    """``line`` in pieces of at most ``limit`` UTF-8 bytes, never cutting a character."""
    if len(line.encode("utf-8")) <= limit:
        return [line]
    pieces: list[str] = []
    current: list[str] = []
    size = 0
    for char in line:
        width = len(char.encode("utf-8"))
        if size + width > limit and current:
            pieces.append("".join(current))
            current, size = [], 0
        current.append(char)
        size += width
    pieces.append("".join(current))
    return pieces


@dataclass
class _Follow:
    """Where one run's log stands: what was read from Prefect and what the service has."""

    job_key: str
    run_id: str
    stream: StreamRedactor = field(
        default_factory=lambda: StreamRedactor(get_redactor(), hold=REDACT_HOLD)
    )
    read: int = 0
    """Prefect lines read so far (their index in Prefect's order)."""
    recent: collections.deque[_LineKey] = field(
        default_factory=lambda: collections.deque(maxlen=prefect_io.LOG_OVERLAP)
    )
    """The last lines read, to find late lines in the overlap."""
    partial: str = ""
    """Redacted text after the last line break."""
    ready: list[str] = field(default_factory=list)
    """Redacted lines not yet acknowledged, the first one at :attr:`base`."""
    base: int = 0
    want: int = 0
    """The offset the service wants next."""
    probed: bool = False
    """The service told its offset since this run was (re)started here."""
    exhausted: bool = False
    """The run is final, every Prefect line was read and the redactor flushed."""
    ended: bool = False
    """``end`` was sent and acknowledged."""

    @property
    def produced(self) -> int:
        return self.base + len(self.ready)

    def emit(self, text: str, limit: int) -> None:
        lines = (self.partial + text).split("\n")
        self.partial = lines.pop()
        for line in lines:
            for piece in _split(line, limit):
                if self.produced < self.want:  # the service has it already
                    self.base += 1
                else:
                    self.ready.append(piece)

    def drop_before(self, offset: int) -> None:
        cut = max(0, min(offset - self.base, len(self.ready)))
        del self.ready[:cut]
        self.base += cut


class LogSource(TopicSource):
    """Answers ``log:<run key>`` topics; one instance lives as long as the connector."""

    SOURCE: ClassVar[str] = "log"
    SHARE: ClassVar[str] = "logs"

    def __init__(self) -> None:
        self.chunk_bytes = 64 * 1024
        """``max_log_chunk_bytes`` from ``hello``; the connector sets it."""
        self._followed: collections.OrderedDict[tuple[str, str], _Follow] = (
            collections.OrderedDict()
        )

    # The topic --------------------------------------------------------------------------------

    def answer(self, ctx: Context, topic: Topic) -> TopicStream:
        """Send the lines the service wants, at most :data:`CHUNKS_PER_PASS` chunks."""
        port = self._port(ctx)
        follow = self._follow(ctx, port, topic.argument)
        if follow.ended:
            return
        calls = 0
        if not follow.probed:
            reply = yield self._message(ctx, follow, follow.want, [])
            calls += 1
            if not self._take(follow, reply, sent=0):
                return
        while calls < CHUNKS_PER_PASS:
            self._fill(port, follow)
            follow.drop_before(follow.want)
            lines = self._chunk(follow)
            end = follow.exhausted and len(lines) == len(follow.ready)
            if not lines and not end:
                return  # nothing new
            reply = yield self._message(ctx, follow, follow.want, lines, end=end)
            calls += 1
            if not self._take(follow, reply, sent=len(lines), end=end):
                return

    def _take(self, follow: _Follow, reply: object, *, sent: int, end: bool = False) -> bool:
        """Use the service's answer; False when this pass must stop sending."""
        if not isinstance(reply, LogsAnswer) or reply.stop:
            # Nobody watches any more (or the run is complete). Ask for the offset next time.
            follow.want += sent
            follow.probed = False
            follow.ended = end
            return False
        follow.probed = True
        follow.want = follow.want + sent if reply.next_offset is None else reply.next_offset
        if follow.want < follow.base:
            # The service lost lines this connector no longer holds: read the run again.
            self._restart(follow)
        if end and follow.want >= follow.produced:
            follow.ended = True
            return False
        return True

    def _restart(self, follow: _Follow) -> None:
        fresh = _Follow(follow.job_key, follow.run_id, want=follow.want, probed=True)
        for name in ("stream", "read", "recent", "partial", "ready", "base", "exhausted"):
            setattr(follow, name, getattr(fresh, name))

    def _chunk(self, follow: _Follow) -> list[str]:
        lines: list[str] = []
        size = 0
        for line in follow.ready:
            width = len(line.encode("utf-8"))
            if lines and size + width > self.chunk_bytes:
                break
            lines.append(line)
            size += width
        return lines

    def _fill(self, port: ModuleType, follow: _Follow) -> None:
        """Read new Prefect lines until a chunk is full, the log is read or the budget is spent."""
        if follow.exhausted:
            return
        state = port.get_run(follow.run_id).state
        final = state is not None and state.type.is_final  # read before the lines
        for _ in range(CHUNKS_PER_PASS):
            if sum(len(x.encode("utf-8")) for x in follow.ready) >= self.chunk_bytes:
                return
            start = max(0, follow.read - prefect_io.LOG_OVERLAP)
            asked = (follow.read - start) + READ_LINES
            page: list[LogLine] = port.read_run_logs(follow.run_id, start, asked)
            new = self._new_lines(follow, page)
            follow.read = start + len(page)
            follow.recent.extend(_key(line) for line in page)
            text = "".join(f"{line.message}\n" for line in new)
            follow.emit(follow.stream.feed(text), self.chunk_bytes)
            if len(page) < asked:  # the end of the log as it is now
                if final:
                    follow.emit(follow.stream.flush(), self.chunk_bytes)
                    if follow.partial:
                        follow.emit("\n", self.chunk_bytes)
                    follow.exhausted = True
                return

    @staticmethod
    def _new_lines(follow: _Follow, page: list[LogLine]) -> list[LogLine]:
        """The lines of ``page`` not read before: past the offset, or late lines in the overlap.

        A late line older than the whole overlap cannot be placed and is skipped.
        """
        known = collections.Counter(follow.recent)
        oldest = follow.recent[0][0] if follow.recent else None
        new: list[LogLine] = []
        for line in page:
            key = _key(line)
            if known[key] > 0:
                known[key] -= 1
            elif oldest is None or line.timestamp >= oldest:
                new.append(line)
        return new

    # The tail ---------------------------------------------------------------------------------

    def tail(self, ctx: Context, job_key: str) -> Logs:
        """The last :data:`TAIL_LINES` lines of ``job_key``, redacted, as one ``tail`` message."""
        port = self._port(ctx)
        run = self._own_run(ctx, port, job_key)
        lines: list[LogLine] = port.read_run_log_tail(run.id, TAIL_LINES)
        text = get_redactor().redact("".join(f"{x.message}\n" for x in lines))
        out = [piece for line in text.split("\n")[:-1] for piece in _split(line, self.chunk_bytes)]
        while out and sum(len(x.encode("utf-8")) for x in out) > self.chunk_bytes:
            out.pop(0)  # keep the newest lines
        return Logs(
            epoch=ctx.epoch, run_id=job_key, offset=0, lines=out, tail=True, clock=ctx.now()
        )

    # Helpers ----------------------------------------------------------------------------------

    @staticmethod
    def _port(ctx: Context) -> ModuleType:
        return prefect_for(config_of(ctx))

    def _follow(self, ctx: Context, port: ModuleType, job_key: str) -> _Follow:
        key = (ctx.epoch, job_key)
        follow = self._followed.get(key)
        if follow is None:
            run = self._own_run(ctx, port, job_key)
            follow = _Follow(job_key, run.id)
            self._followed[key] = follow
            while len(self._followed) > MAX_FOLLOWED:
                self._followed.popitem(last=False)
        self._followed.move_to_end(key)
        return follow

    @staticmethod
    def _own_run(ctx: Context, port: ModuleType, job_key: str) -> RunInfo:
        prefix = own_prefix(ctx.installation)
        if not job_key.startswith(prefix):
            raise TopicRefused("foreign", f"run {job_key} is not one of this Bridge's runs")
        runs: list[RunInfo] = port.find_runs([prefect_io.key_tag(job_key)])
        own = [run for run in runs if _is_own_job(run, prefix)]
        if not own:
            raise TopicRefused("foreign", f"no run {job_key} on this Bridge")
        return own[-1]

    @staticmethod
    def _message(
        ctx: Context, follow: _Follow, offset: int, lines: list[str], *, end: bool = False
    ) -> Logs:
        return Logs(
            epoch=ctx.epoch,
            run_id=follow.job_key,
            offset=offset,
            lines=lines,
            end=end,
            clock=ctx.now(),
        )


def bad_ends(
    store: Store, after: int, installation: str, limit: int = 500
) -> tuple[list[tuple[int, str]], int]:
    """Runs of ``installation`` that ended badly, in the events after id ``after``.

    Returns ``(event id, job key)`` pairs, oldest first, and the id of the last event read.
    """
    prefix = own_prefix(installation)
    found: list[tuple[int, str]] = []
    last = after
    for event in store.events_after(after, limit):
        last = event.id
        if event.type != FINISHED_EVENT or not (event.job_key or "").startswith(prefix):
            continue
        outcome = event.data.get("decided") or event.data.get("outcome")
        if outcome in BAD_OUTCOMES:
            found.append((event.id, str(event.job_key)))
    return found, last


def last_event_id(store: Store, after: int = 0) -> int:
    """The id of the newest event of ``events`` (paged, so a large store is read in steps)."""
    while True:
        page = store.events_after(after, 1000)
        if not page:
            return after
        after = page[-1].id
