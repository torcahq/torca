"""``torca cloud run``: the push loop (R3-ONE-RUN; SPEC-R3-UI §3.4 to 3.6, DESIGN-one-path §4).

One connector per Bridge (an ``flock`` in the state folder). It says ``hello``, then ``sync`` at
the interval the service gives, and ``bye`` when stopped. Each ``sync`` carries:

- the records of the discovered collectors (:func:`torca.cloud.registry.collectors`) whose ``rev``
  differs from the one the service has, and the keys that are gone;
- the events of ``torca.db`` after the last position the service stored, read in pages, oldest
  first, with no wait between pages while catching up.

What was sent is kept in :mod:`torca.cloud.state` only once the service has answered, so a call
whose answer is lost is sent again as it was; the service ignores what it already has.

It runs nothing the service sends back: requests and ``rotate`` in an answer are logged once and
dropped. Topics are answered after each sync pass by the discovered topic sources
(:func:`torca.cloud.registry.topic_sources`): today ``log:<run key>``
(:mod:`torca.cloud.topics.log`), only with ``logs`` shared and only for this installation's runs,
with a bounded number of ``logs`` calls per topic and pass. With ``logs`` shared the connector also
sends, once, the last lines of each run that ends badly; the runs sent are kept in the state file.

Failures (SPEC-R3-UI §3.6): network errors, ``5xx`` and redirects are retried after 2, 4, 8 … up
to 300 s with random spread; ``429`` waits ``retry_after_s``; ``401`` stops, and a restart stays
stopped until ``torca cloud connect`` stores a token again; ``409`` and ``426`` stop with a message.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import logging
import os
import random
import secrets
import threading
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from torca import __version__, paths
from torca.cloud import registry
from torca.cloud.client import (
    CallError,
    CloudClient,
    Fatal,
    OtherConnector,
    RateLimited,
    TooLarge,
    Transient,
    Unauthorized,
    UpgradeRequired,
)
from torca.cloud.state import (
    MAX_TAILED,
    STATE_FILE,
    ConnectorState,
    Mark,
    Stop,
    load_state,
    new_epoch,
    save_state,
    token_mark,
)
from torca.cloud.topics.log import LogSource, bad_ends, last_event_id
from torca.config.load import load_config
from torca.config.secrets import SecretResolver
from torca.contracts.cloud.base import EVENT_TABLES, EventRow, Record, RemovedRecord, Topic
from torca.contracts.cloud.messages import (
    Bye,
    EventPosition,
    Hello,
    HelloAnswer,
    Limits,
    Logs,
    LogsAnswer,
    Message,
    Policy,
    Sync,
    SyncAnswer,
)
from torca.control import ControlError, NotFound, PrefectUnavailable
from torca.control.cloud import KEYS_FILE
from torca.redact import get_redactor, redact
from torca.store import Event, Store, TicketEvent

__all__ = [
    "LOCK_FILE",
    "AlreadyRunning",
    "Connector",
    "EventFilter",
    "Outcome",
    "Settings",
    "backoff_delay",
    "connector_lock",
    "prepare",
    "reduce_event",
]

log = logging.getLogger(__name__)

LOCK_FILE = "cloud-run.lock"
"""The file in the state folder that the running connector holds an ``flock`` on."""

BACKOFF_FIRST_S = 2.0
BACKOFF_MAX_S = 300.0
MAX_INTERVAL_S = 3600
TAILS_PER_PASS = 2
"""Most tails of failed runs sent in one sync pass."""
_SEEN_MAX = 1000


class AlreadyRunning(RuntimeError):
    """Another ``torca cloud run`` holds the lock."""


@contextlib.contextmanager
def connector_lock(state_dir: Path) -> Iterator[None]:
    """Hold ``<state_dir>/cloud-run.lock``; raise :class:`AlreadyRunning` if it is taken."""
    state_dir.mkdir(parents=True, exist_ok=True)
    handle = os.open(state_dir / LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise AlreadyRunning(
                f"another 'torca cloud run' is running (it holds {state_dir / LOCK_FILE})"
            ) from None
        yield
    finally:
        os.close(handle)


def backoff_delay(failures: int, rng: random.Random) -> float:
    """Seconds to wait after ``failures`` failed calls in a row: 2, 4, 8 … 300, spread ±25 %."""
    base = min(BACKOFF_MAX_S, BACKOFF_FIRST_S * 2 ** max(failures - 1, 0))
    return float(min(BACKOFF_MAX_S, base * rng.uniform(0.75, 1.25)))


EventFilter = Callable[[EventRow], EventRow]
"""Decides what of an event leaves the Bridge. ``torca cloud run`` passes the allow-list of
fields per event type (:func:`torca.cloud.allowlist.reduce_event_row`). It reduces an event but
never drops it: the service's position moves only with the events it receives."""


def reduce_event(row: EventRow) -> EventRow:
    """The default :data:`EventFilter`: type, time and ids only, no ``data`` (SPEC-R3-UI §4.3)."""
    return row.model_copy(update={"data": {}})


@dataclass(frozen=True)
class Settings:
    """What the connector needs from ``torca.toml`` (built by :func:`prepare`)."""

    url: str
    installation: str
    token_mark: str
    accept: frozenset[str] = frozenset()
    share: frozenset[str] = frozenset()
    """Shared sections besides ``state``."""
    config_path: str | None = None


@dataclass(frozen=True)
class Outcome:
    """How the loop ended. ``code`` 0 is a requested stop; anything else needs a person."""

    code: int
    reason: str
    message: str


@dataclass(frozen=True)
class _Context:
    """:class:`torca.cloud.registry.Context` for the collectors."""

    config_path: str | None
    installation: str
    epoch: str
    shared: frozenset[str]
    accepted: frozenset[str]
    clock: Callable[[], datetime]

    def now(self) -> datetime:
        return self.clock()


@dataclass
class _Batch:
    message: Sync
    records: list[Record]
    removed: list[RemovedRecord]
    events: dict[str, list[EventRow]]
    more_events: bool


@dataclass
class _Changes:
    records: list[Record] = field(default_factory=list)
    removed: list[RemovedRecord] = field(default_factory=list)
    prefect: str = "ok"


def _utc_now() -> datetime:
    return datetime.now(UTC)


class Connector:
    """The push loop for one Bridge. Build it, call :meth:`run`; :meth:`stop` ends it.

    ``collectors`` defaults to every discovered collector; ``wait(seconds)`` sleeps and returns
    True when the loop must stop (default: waits on :meth:`stop`). Tests pass both, and ``client``
    on :meth:`FakeCloud.transport <torca.testing.fake_cloud.FakeCloud.transport>`.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        client: CloudClient,
        store: Store,
        state_path: Path,
        collectors: Mapping[str, registry.Collector] | None = None,
        topic_sources: Mapping[str, registry.TopicSource] | None = None,
        event_filter: EventFilter = reduce_event,
        clock: Callable[[], datetime] = _utc_now,
        wait: Callable[[float], bool] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.settings = settings
        self.client = client
        self.store = store
        self.state_path = state_path
        self.collectors = (
            dict(collectors)
            if collectors is not None
            else {kind: cls() for kind, cls in registry.collectors().items()}
        )
        self._sources = dict(topic_sources) if topic_sources is not None else None
        self.event_filter = event_filter
        self.clock = clock
        self._stop = threading.Event()
        self._wait = wait or self._stop.wait
        self.rng = rng or random.Random()  # noqa: S311 - spread of retry times, not a secret
        self.instance_id = secrets.token_hex(8)
        self.state = ConnectorState.fresh(settings.url)
        self.limits = Limits()
        self.interval_s = 30
        self.bridge_id: str | None = None
        self._full = False
        self._said_hello = False
        self._max_records: int | None = None
        self._max_events: int | None = None
        self._seen: dict[str, None] = {}
        self._topics: list[Topic] = []

    # Public ------------------------------------------------------------------------------------

    def stop(self) -> None:
        """Ask the loop to end after the current call; it then says ``bye``."""
        self._stop.set()

    def run(self) -> Outcome:
        """Run until :meth:`stop` (or ``wait`` says stop) or a refusal that needs a person."""
        refused = self._load()
        if refused is not None:
            return refused
        failures = 0
        need_hello = True
        try:
            while not self._stop.is_set():
                try:
                    if need_hello:
                        self._hello()
                        need_hello = False
                    need_hello = self._sync_round()
                    if not need_hello:
                        self._after_sync()
                    failures = 0
                    delay = 0.0 if need_hello else float(self.interval_s)
                except Fatal as error:
                    return self._fatal(error)
                except RateLimited as error:
                    log.warning("%s", error)
                    delay = error.retry_after_s + self.rng.uniform(0, 1)
                except Transient as error:
                    if isinstance(error, TooLarge):
                        self._shrink()
                    failures += 1
                    delay = backoff_delay(failures, self.rng)
                    log.warning("%s; next try in %.0f s", error, delay)
                if delay and self._wait(delay):
                    break
        finally:
            self._bye()
        return Outcome(0, "stopped", "stopped")

    # State ---------------------------------------------------------------------------------------

    def _load(self) -> Outcome | None:
        saved = load_state(self.state_path)
        if saved is None:
            log.info("no connector state; starting a new epoch")
            self._new_epoch()
            return None
        stopped = saved.stopped
        if stopped is not None and stopped.token == self.settings.token_mark:
            return Outcome(
                1,
                stopped.code,
                "stopped: the service refused this token at "
                f"{stopped.at}; run 'torca cloud connect' with a new token, then start again",
            )
        saved.stopped = None
        self.state = saved
        if saved.url != self.settings.url:
            log.info("the service URL changed; starting a new epoch")
            self._new_epoch()
        elif not self._store_has_marks():
            log.warning("torca.db no longer holds the last event sent (restored?); new epoch")
            self._new_epoch()
        elif saved.token != self.settings.token_mark:
            log.info("connected with another token; sending every record again")
            self._send_everything()
        return None

    def _new_epoch(self) -> None:
        self.state = ConnectorState(epoch=new_epoch(self.clock()), url=self.settings.url)
        self._full = True
        self._save()

    def _send_everything(self) -> None:
        self.state.revs = {}
        self._full = True

    def _save(self) -> None:
        self.state.token = self.settings.token_mark
        save_state(self.state_path, self.state)

    def _read(self, table: str, after: int, limit: int) -> list[Event] | list[TicketEvent]:
        if table == "events":
            return self.store.events_after(after, limit)
        return self.store.ticket_events_after(after, limit)

    def _mark_at(self, table: str, event_id: int) -> Mark | None:
        """The mark of event ``event_id`` of ``table``, or ``None`` if the store lacks it."""
        if event_id == 0:
            return Mark()
        rows = self._read(table, event_id - 1, 1)
        if not rows or rows[0].id != event_id:
            return None
        return Mark(id=event_id, ts=rows[0].ts.isoformat())

    def _store_has_marks(self) -> bool:
        for table in EVENT_TABLES:
            mark = self.state.mark(table)
            found = self._mark_at(table, mark.id)
            if found is None or (mark.id and found.ts != mark.ts):
                return False
        return True

    # Calls ---------------------------------------------------------------------------------------

    def _context(self) -> _Context:
        return _Context(
            config_path=self.settings.config_path,
            installation=self.settings.installation,
            epoch=self.state.epoch,
            shared=frozenset({"state", *self.settings.share}),
            accepted=self.settings.accept,
            clock=self.clock,
        )

    def _hello(self) -> None:
        for _ in range(2):
            answer = self.client.hello(
                Hello(
                    torca_version=__version__,
                    installation=self.settings.installation,
                    epoch=self.state.epoch,
                    instance_id=self.instance_id,
                    policy=Policy(
                        accept=sorted(self.settings.accept), share=sorted(self.settings.share)
                    ),
                    clock=self.clock(),
                )
            )
            self._said_hello = True
            if self._take_hello(answer):
                return
        raise Transient("hello: the service's event position does not match torca.db")

    def _take_hello(self, answer: HelloAnswer) -> bool:
        """Use ``answer``; False when a new epoch was started and ``hello`` must be said again."""
        self.limits = answer.limits
        self.interval_s = _clamp(answer.intervals.idle_s)
        self.bridge_id = answer.bridge_id
        if self.state.bridge_id not in (None, answer.bridge_id):
            log.info("the token belongs to another Bridge now; sending every record again")
            self._send_everything()
        self.state.bridge_id = answer.bridge_id
        for table in EVENT_TABLES:
            local = self.state.mark(table).id
            remote = getattr(answer.position, table)
            if remote == local:
                continue
            mark = self._mark_at(table, remote)
            if mark is None:
                log.warning("the service holds events this torca.db does not have; new epoch")
                self._new_epoch()
                return False
            if remote < local:
                log.info("the service holds fewer %s than were sent; sending again", table)
                self._send_everything()
            setattr(self.state, table, mark)
        log.info("connected as %s (%s)", answer.bridge_name or answer.bridge_id, answer.bridge_id)
        self._save()
        return True

    def _sync_round(self) -> bool:
        """Send what changed, in as many calls as needed. True when ``hello`` must come next."""
        changes = self._collect()
        self._topics = []
        first = True
        while first or not self._stop.is_set():
            batch = self._batch(changes)
            if not first and not (batch.records or batch.removed or any(batch.events.values())):
                return False
            first = False
            answer = self.client.sync(batch.message)
            progressed = self._take_sync(batch, answer)
            self._note_unrun(answer)
            if answer.resync:
                log.info("the service asked for a full copy")
                self._send_everything()
                return True
            sent = {id(r) for r in batch.records}
            changes.records = [r for r in changes.records if id(r) not in sent]
            changes.removed = changes.removed[len(batch.removed) :]
            if not (changes.records or changes.removed or (batch.more_events and progressed)):
                return False
        return False

    def _collect(self) -> _Changes:
        """Current records of every shared kind, diffed against the revs the service has."""
        ctx = self._context()
        kinds = registry.kinds()
        changes = _Changes()
        now = self.clock()
        if self._full:
            self.state.revs = {}
        current: dict[str, dict[str, Record]] = {}
        failed: set[str] = set()
        for kind, collector in sorted(self.collectors.items()):
            known = kinds.get(kind)
            if known is None or known.SHARE not in ctx.shared:
                continue
            try:
                items = list(collector.collect(ctx))
            except PrefectUnavailable as error:
                log.warning("collector %s: Prefect unreachable: %s", kind, redact(str(error)))
                changes.prefect = "unreachable"
                failed.add(kind)
                continue
            except Exception as error:
                log.warning("collector %s failed: %s", kind, redact(repr(error)))
                failed.add(kind)
                continue
            records: dict[str, Record] = {}
            for item in items:
                if kind != item.KIND or item.SHARE not in ctx.shared:
                    continue
                record = item.to_record(now)
                records[record.key] = record
            current[kind] = records
        for kind, records in current.items():
            sent = self.state.revs.get(kind, {})
            changes.records += [r for key, r in records.items() if sent.get(key) != r.rev]
        for kind, sent in sorted(self.state.revs.items()):
            if kind in failed:
                continue
            still = current.get(kind, {})
            changes.removed += [RemovedRecord(kind=kind, key=k) for k in sent if k not in still]
        return changes

    def _batch(self, changes: _Changes) -> _Batch:
        max_records = min(self.limits.max_records, self._max_records or self.limits.max_records)
        max_events = min(self.limits.max_events, self._max_events or self.limits.max_events)
        while True:
            records = changes.records[:max_records]
            removed = changes.removed[: max(max_records - len(records), 0)]
            events, more = self._events(max_events)
            rows = sorted((row for t in EVENT_TABLES for row in events[t]), key=_event_order)
            message = Sync(
                epoch=self.state.epoch,
                instance_id=self.instance_id,
                clock=self.clock(),
                full=self._full,
                prefect=changes.prefect,
                records=records,
                removed=removed,
                events=[self.event_filter(row) for row in rows],
                events_left=1 if more else 0,
            )
            size = len(message.to_json().encode())
            if size <= self.limits.max_body_bytes or (max_records <= 1 and max_events <= 1):
                return _Batch(message, records, removed, events, more)
            max_records = max(1, max_records // 2)
            max_events = max(1, max_events // 2)

    def _events(self, limit: int) -> tuple[dict[str, list[EventRow]], bool]:
        """Up to ``limit`` events after the stored position, oldest first, and whether more wait.

        Each table is read in id order and the two are merged by time, so what is sent of each
        table is a prefix of what waits there and the position stays a single id per table.
        """
        read: list[EventRow] = []
        for table in EVENT_TABLES:
            for event in self._read(table, self.state.mark(table).id, limit + 1):
                read.append(_event_row(table, event))
        taken = sorted(read, key=_event_order)[:limit]
        chosen: dict[str, list[EventRow]] = {table: [] for table in EVENT_TABLES}
        # Keep each table's part a prefix of its id order.
        for table in EVENT_TABLES:
            count = sum(1 for row in taken if row.table == table)
            chosen[table] = [row for row in read if row.table == table][:count]
        return chosen, len(read) > limit

    def _take_sync(self, batch: _Batch, answer: SyncAnswer) -> bool:
        """Keep what the service now has. True when its event position moved."""
        for record in batch.records:
            self.state.revs.setdefault(record.kind, {})[record.key] = record.rev
        for gone in batch.removed:
            kind = self.state.revs.get(gone.kind, {})
            kind.pop(gone.key, None)
            if not kind:
                self.state.revs.pop(gone.kind, None)
        self._full = False
        self._max_records = None if self._max_records is None else self._max_records * 2
        self._max_events = None if self._max_events is None else self._max_events * 2
        progressed = self._take_position(batch, answer.position)
        self.interval_s = _clamp(answer.next_interval_s)
        self._save()
        return progressed

    def _take_position(self, batch: _Batch, position: EventPosition) -> bool:
        progressed = False
        for table in EVENT_TABLES:
            remote = getattr(position, table)
            mark = self.state.mark(table)
            if remote == mark.id:
                continue
            sent = {row.id: row for row in batch.events[table]}
            row = sent.get(remote)
            new = Mark(id=remote, ts=row.time.isoformat()) if row else self._mark_at(table, remote)
            if new is None:
                log.warning("the service's %s position %d is not in torca.db", table, remote)
                continue
            progressed = progressed or remote > mark.id
            setattr(self.state, table, new)
        return progressed

    def _note_unrun(self, answer: SyncAnswer) -> None:
        """Log, once each, the requests of the service (none is run); keep the topics."""
        for request in answer.requests:
            if self._first_time(f"request:{request.id}"):
                log.warning(
                    "dropped request %s (%s) from the service: this torca runs no requests",
                    request.id,
                    request.name,
                )
        self._topics = list(answer.topics)
        if answer.rotate and self._first_time("rotate"):
            log.info("the service asks for a new token; rotate it in the UI, then connect again")

    # Topics and tails --------------------------------------------------------------------------

    def _after_sync(self) -> None:
        """Answer the topics of the last answer, then send tails; a failed call waits a pass."""
        try:
            for topic in self._topics:
                if self._stop.is_set():
                    return
                self._answer_topic(topic)
            self._send_tails()
        except Transient as error:
            log.warning("logs: %s; trying again at the next sync", error)

    def _topic_sources(self) -> dict[str, registry.TopicSource]:
        if self._sources is None:
            self._sources = {name: cls() for name, cls in registry.topic_sources().items()}
        for source in self._sources.values():
            if isinstance(source, LogSource):
                source.chunk_bytes = self.limits.max_log_chunk_bytes
        return self._sources

    def _answer_topic(self, topic: Topic) -> None:
        ctx = self._context()
        source = self._topic_sources().get(topic.source)
        if source is None:
            if self._first_time(f"topic:{topic.name}"):
                log.info("ignored topic %s: no source answers it", topic.name)
            return
        if source.SHARE not in ctx.shared:
            if self._first_time(f"topic:{topic.name}"):
                log.info("ignored topic %s: '%s' is not shared", topic.name, source.SHARE)
            return
        try:
            self._drive(source.answer(ctx, topic))
        except registry.TopicRefused as error:
            if self._first_time(f"refused:{topic.name}"):
                log.warning("refused topic %s: %s", topic.name, error.refusal.reason)
        except (PrefectUnavailable, ControlError, OSError) as error:
            log.warning("topic %s: %s", topic.name, redact(str(error)))
        except CallError:
            raise
        except Exception as error:
            log.warning("topic %s failed: %s", topic.name, redact(repr(error)))

    def _drive(self, stream: registry.TopicStream) -> None:
        """Send each message ``stream`` yields and pass the service's answer back."""
        try:
            message: Message = next(stream)
            while True:
                answer = self._send_topic_message(message)
                message = stream.send(answer)
        except StopIteration:
            return
        finally:
            stream.close()

    def _send_topic_message(self, message: Message) -> Message:
        if isinstance(message, Logs):
            return self.client.logs(message)
        log.warning("a topic source yielded %s, which this torca does not send", type(message))
        return LogsAnswer(stop=True)

    def _send_tails(self) -> None:
        """Send once the last lines of each run of this installation that ended badly."""
        if "logs" not in self.settings.share:
            return
        source = next((s for s in self._topic_sources().values() if isinstance(s, LogSource)), None)
        if source is None:
            return
        if self.state.tail_mark is None:
            self.state.tail_mark = last_event_id(self.store)
            self._save()
            return
        found, mark = bad_ends(self.store, self.state.tail_mark, self.settings.installation)
        sent = 0
        for event_id, job_key in found:
            if job_key in self.state.tailed:
                continue
            if sent >= TAILS_PER_PASS:
                mark = event_id - 1
                break
            try:
                message = source.tail(self._context(), job_key)
            except registry.TopicRefused as error:
                log.warning("no tail for %s: %s", job_key, error.refusal.reason)
                continue
            except (PrefectUnavailable, ControlError, OSError) as error:
                log.warning("tail of %s waits: %s", job_key, redact(str(error)))
                mark = event_id - 1
                break
            try:
                self.client.logs(message)
            except Transient:
                self.state.tail_mark = event_id - 1
                self._save()
                raise
            self.state.tailed = [*self.state.tailed, job_key][-MAX_TAILED:]
            self.state.tail_mark = event_id
            self._save()
            sent += 1
        self.state.tail_mark = mark
        self._save()

    def _first_time(self, key: str) -> bool:
        if key in self._seen:
            return False
        self._seen[key] = None
        while len(self._seen) > _SEEN_MAX:
            del self._seen[next(iter(self._seen))]
        return True

    def _shrink(self) -> None:
        self._max_records = max(1, (self._max_records or self.limits.max_records) // 2)
        self._max_events = max(1, (self._max_events or self.limits.max_events) // 2)

    def _fatal(self, error: Fatal) -> Outcome:
        self._said_hello = False  # the service does not hold this session: no bye
        if isinstance(error, Unauthorized):
            self.state.stopped = Stop(
                code="unauthorized",
                token=self.settings.token_mark,
                at=self.clock().isoformat(timespec="seconds"),
            )
            self._save()
            return Outcome(1, "unauthorized", str(error))
        if isinstance(error, OtherConnector):
            return Outcome(1, error.code or "other_instance", str(error))
        if isinstance(error, UpgradeRequired):
            return Outcome(1, "upgrade_required", str(error))
        return Outcome(1, error.code or "refused", str(error))

    def _bye(self) -> None:
        if not self._said_hello:
            return
        self._said_hello = False
        try:
            self.client.bye(Bye(reason="stop", clock=self.clock()))
        except CallError as error:
            log.warning("bye not sent: %s", error)


def _event_order(row: EventRow) -> tuple[datetime, int, int]:
    return row.time, EVENT_TABLES.index(row.table), row.id


def _clamp(seconds: int) -> int:
    return max(1, min(MAX_INTERVAL_S, seconds))


def _event_row(table: str, event: Event | TicketEvent) -> EventRow:
    if isinstance(event, TicketEvent):
        return EventRow(
            table=table,
            id=event.id,
            time=event.ts,
            type=f"ticket.{event.kind}",
            ticket_id=event.ticket_id,
            data=dict(event.data),
        )
    return EventRow(
        table=table,
        id=event.id,
        time=event.ts,
        type=event.type,
        ticket_id=event.ticket_id,
        job_key=event.job_key,
        data=dict(event.data),
    )


# Wiring ------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Prepared:
    """Everything :func:`prepare` read from ``torca.toml``."""

    settings: Settings
    token: str
    state_dir: Path
    data_dir: str | None


def prepare(config_path: str | os.PathLike[str] | None = None) -> Prepared:
    """Read ``[cloud]``, resolve the token and register it with the redactor.

    Raises :class:`~torca.control.NotFound` without a ``[cloud]`` table, and
    :class:`~torca.config.secrets.SecretError` when the token cannot be read.
    """
    config = load_config(config_path)
    cloud = config.cloud
    if cloud is None:
        raise NotFound("no [cloud] table in torca.toml; run 'torca cloud connect' first")
    token = SecretResolver().resolve(cloud.token).get_secret_value().strip()
    get_redactor().register(token)
    state_dir = paths.state_dir(config.bridge.state_dir)
    installation = config.bridge.installation or paths.installation_id(
        paths.data_dir(config.bridge.data_dir)
    )
    pinned_at = None
    with contextlib.suppress(OSError, ValueError, AttributeError):
        pinned_at = json.loads((state_dir / KEYS_FILE).read_text(encoding="utf-8")).get("pinned_at")
    settings = Settings(
        url=cloud.url,
        installation=installation,
        token_mark=token_mark(token, pinned_at if isinstance(pinned_at, str) else None),
        accept=frozenset(cloud.accept),
        share=frozenset(cloud.share),
        config_path=os.fspath(config_path) if config_path is not None else None,
    )
    return Prepared(settings, token, state_dir, config.bridge.data_dir)


def state_path(state_dir: Path) -> Path:
    """``cloud-state.json`` in ``state_dir``."""
    return state_dir / STATE_FILE
