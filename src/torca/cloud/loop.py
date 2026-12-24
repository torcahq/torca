"""``torca cloud run``: the push loop (R3-ONE-RUN; SPEC-R3-UI §3.4 to 3.6, DESIGN-one-path §4).

One connector per Bridge (an ``flock`` in the state folder). It says ``hello``, then ``sync`` at
the interval the service gives, and ``bye`` when stopped. Each ``sync`` carries:

- the records of the discovered collectors (:func:`torca.cloud.registry.collectors`) whose ``rev``
  differs from the one the service has, and the keys that are gone;
- the events of ``torca.db`` after the last position the service stored, read in pages, oldest
  first, with no wait between pages while catching up.

What was sent is kept in :mod:`torca.cloud.state` only once the service has answered, so a call
whose answer is lost is sent again as it was; the service ignores what it already has.

It runs the signed requests whose handler (:mod:`torca.cloud.commands`) is turned on: the host
actions (``pause_host``, ``resume_host``) with ``[cloud] host_actions``, the ticket requests
(``ticket.approve``, ``ticket.hold``, ``ticket.set_priority``, ``ticket.move``) with ``[cloud]
ticket_actions``, the queue requests (``queue.*``) and ``project.set`` with ``[cloud]
queue_actions``, each only with ``tickets`` accepted (:func:`.actions.enabled`). Each request is
checked (signature, Bridge, epoch, expiry, scope), written to the ledger in ``cloud-state.json``
before it runs, and its result goes into the next ``sync``. With every setting off, requests and
``rotate`` in an answer are logged once and dropped. Topics are answered after each sync pass by
the discovered topic sources (:func:`torca.cloud.registry.topic_sources`): today ``log:<run key>``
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
import logging
import os
import random
import secrets
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, assert_never

from torca import __version__, pass_time, paths
from torca.cloud import actions, registry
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
    MAX_ACTIONS,
    MAX_TAILED,
    STATE_FILE,
    ActionEntry,
    ActionState,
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
    Refusal,
    RequestResult,
    Sync,
    SyncAnswer,
)
from torca.control import ControlError, NotFound, PrefectUnavailable
from torca.control.cloud import KEYS_FILE, PinnedKey, read_pinned
from torca.redact import get_redactor, redact
from torca.store import Event, Store, TicketEvent

__all__ = [
    "LOCK_FILE",
    "AlreadyRunning",
    "Connector",
    "EventFilter",
    "EventWriter",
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
MAX_REQUESTS_PER_SYNC = 10
"""Most requests taken from one answer; the service sends the rest again."""
MAX_RESULTS = 20
"""Most request results in one ``sync``."""
ACTION_KEEP = timedelta(minutes=10)
"""How long a reported request stays in the ledger after it expired."""
SLOW_COLLECT_SHARE = 0.5
"""Collecting that takes more than this share of the push interval logs a warning."""


def _no_event_writer(_type: str, _data: dict[str, Any], _key: str) -> None:
    raise RuntimeError("this connector has no way to write Bridge events")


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
    host_actions: bool = False
    """``[cloud] host_actions``: run ``pause_host`` and ``resume_host`` requests."""
    ticket_actions: bool = False
    """``[cloud] ticket_actions``: run the ``ticket.*`` requests."""
    queue_actions: bool = False
    """``[cloud] queue_actions``: run the ``queue.*`` requests."""
    keys_file: Path | None = None
    """The service signing keys pinned at ``torca cloud connect``."""


_Final = Literal["done", "refused", "failed", "unknown"]
"""The :data:`~torca.cloud.state.ActionState` values of a request that has a result."""


def _finished(state: ActionState) -> bool:
    """Whether a ledger entry in ``state`` has a result to report (``started`` has none yet)."""
    match state:
        case "started":
            return False
        case "done" | "refused" | "failed" | "unknown":
            return True
        case _:
            assert_never(state)


EventWriter = Callable[[str, dict[str, Any], str], None]
"""``(type, data, dedup_key)``: writes one event to the Bridge's ``events`` table."""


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
        record_event: EventWriter | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.record_event = record_event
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
        self.monotonic = monotonic
        self._slow = pass_time.SlowPassWarning()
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
        self._skew = timedelta(0)
        """The service's clock minus ours, from its last answer."""
        self._token_scopes: frozenset[str] = frozenset()
        self._unsigned: list[RequestResult] = []
        """Refusals of requests that could not be told from forgeries: sent once, not kept."""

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
        self._recover_actions()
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

    def _recover_actions(self) -> None:
        """A request started before a stop is reported as ``unknown`` and never run again."""
        for rid, entry in self.state.actions.items():
            if not _finished(entry.state):
                entry.state = "unknown"
                entry.reported = False
                entry.result = RequestResult(id=rid, state="unknown", finished_at=self.clock())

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
                        accept=sorted(self.settings.accept),
                        share=sorted(self.settings.share),
                        host_actions=any(
                            h.SETTING == "host_actions" for h in self._handlers().values()
                        ),
                        ticket_actions=any(
                            h.SETTING == "ticket_actions" for h in self._handlers().values()
                        ),
                        queue_actions=any(
                            h.SETTING == "queue_actions" for h in self._handlers().values()
                        ),
                        requests=sorted(self._handlers()),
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
        self._token_scopes = frozenset(answer.scopes)
        self._skew = answer.clock - self.clock()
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
            self._skew = answer.clock - self.clock()
            self._note_unrun(answer)
            self._take_requests()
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
        timer = pass_time.PassTimer(self.monotonic)
        for kind, collector in sorted(self.collectors.items()):
            known = kinds.get(kind)
            if known is None or known.SHARE not in ctx.shared:
                continue
            try:
                with timer.part(kind):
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
        self._report_time(timer)
        for kind, records in current.items():
            sent = self.state.revs.get(kind, {})
            changes.records += [r for key, r in records.items() if sent.get(key) != r.rev]
        for kind, sent in sorted(self.state.revs.items()):
            if kind in failed:
                continue
            still = current.get(kind, {})
            changes.removed += [RemovedRecord(kind=kind, key=k) for k in sent if k not in still]
        return changes

    def _report_time(self, timer: pass_time.PassTimer) -> None:
        """Log the collecting time at DEBUG, and warn (throttled) when it took more than
        :data:`SLOW_COLLECT_SHARE` of the push interval."""
        pass_time.report(
            log,
            "pass",
            timer,
            timer.elapsed(),
            self.interval_s * SLOW_COLLECT_SHARE,
            f"of a {self.interval_s} s interval",
            self._slow,
        )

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
                results=self._results(),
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
        self._reported(batch.message.results)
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
        """Log, once each, the requests of the service that are not run; keep the topics."""
        for request in [] if self._acting() else answer.requests:
            if self._first_time(f"request:{request.id}"):
                log.warning(
                    "dropped request %s (%s) from the service: this torca runs no requests",
                    request.id,
                    request.name,
                )
        self._topics = list(answer.topics)
        if answer.rotate and self._first_time("rotate"):
            log.info("the service asks for a new token; rotate it in the UI, then connect again")

    # Requests ----------------------------------------------------------------------------------

    def _handlers(self) -> actions.Handlers:
        """The request handlers turned on by ``[cloud]`` whose scope is accepted."""
        return actions.enabled(
            {
                "host_actions": self.settings.host_actions,
                "ticket_actions": self.settings.ticket_actions,
                "queue_actions": self.settings.queue_actions,
            },
            self.settings.accept,
        )

    def _acting(self) -> bool:
        """Some request runs: the owner turned a kind on, and accepts its scope."""
        return bool(self._handlers())

    def _pinned_keys(self) -> list[PinnedKey]:
        return read_pinned(self.settings.keys_file).keys

    def _results(self) -> list[RequestResult]:
        """Results not yet reported, for the next ``sync``."""
        out = list(self._unsigned)
        for entry in self.state.actions.values():
            if entry.result is not None and not entry.reported and _finished(entry.state):
                out.append(entry.result)
        return out[:MAX_RESULTS]

    def _reported(self, results: list[RequestResult]) -> None:
        """The service answered a ``sync`` that carried ``results``: they need not be sent again."""
        sent = {r.id for r in results}
        for rid in sent:
            entry = self.state.actions.get(rid)
            if entry is not None:
                entry.reported = True
        self._unsigned = [r for r in self._unsigned if r.id not in sent]

    def _take_requests(self) -> None:
        """Run the requests of the last answer, each at most once (see :mod:`.actions`)."""
        if not self._acting():
            return
        now = self.clock() + self._skew
        self._prune_actions(now)
        for raw in self.client.raw_requests[:MAX_REQUESTS_PER_SYNC]:
            rid = raw.get("id")
            if not actions.is_request_id(rid):
                log.warning("dropped a request without a valid id")
                continue
            entry = self.state.actions.get(str(rid))
            if entry is not None:  # the service still sends it: it has not seen the result
                if _finished(entry.state):
                    entry.reported = False
                continue
            self._run_request(str(rid), raw, now)
        self._save()

    def _prune_actions(self, now: datetime) -> None:
        """Drop reported requests that can no longer be accepted.

        Only the Bridge's own clock decides that: ``now`` is corrected by the service's clock, and
        a wrong one must not make the Bridge forget a request that is still valid.
        :data:`ACTION_KEEP` is longer than ``actions.MAX_SKEW``, so :func:`.actions.check` refuses
        a dropped request as expired by the same clock.

        An entry whose expiry is not known (it did not load, or its time has no zone) gets the
        latest one its request can have, so that it outlives the signed request too.
        """
        local = self.clock()
        for rid, entry in list(self.state.actions.items()):
            if entry.expires_at is None or entry.expires_at.tzinfo is None:
                entry.expires_at = max(now, local) + actions.MAX_SKEW + actions.MAX_LIFETIME
            if entry.reported and local - entry.expires_at > ACTION_KEEP:
                del self.state.actions[rid]

    def _run_request(self, rid: str, raw: Mapping[str, Any], now: datetime) -> None:
        try:
            request, args = actions.check(
                raw,
                keys=self._pinned_keys(),
                now=now,
                local=self.clock(),
                bridge_id=self.bridge_id,
                epoch=self.state.epoch,
                token_scopes=self._token_scopes,
                accept=self.settings.accept,
                handlers=self._handlers(),
            )
        except actions.Refused as refused:
            log.warning("refused request %s: %s", rid, refused)
            if refused.request is None:
                # Not shown to come from the service: report once, keep nothing.
                if self._first_time(f"request:{rid}") and len(self._unsigned) < MAX_RESULTS:
                    self._unsigned.append(self._result(rid, "refused", refused))
                return
            self._keep(rid, refused.request.expires_at, self._result(rid, "refused", refused))
            return
        if len(self.state.actions) >= MAX_ACTIONS:
            log.warning("request %s dropped: %d requests are open", rid, MAX_ACTIONS)
            return
        entry = ActionEntry(state="started", expires_at=request.expires_at)
        self.state.actions[rid] = entry  # written before it runs: a crash must not run it again
        self._save()
        writer = self.record_event or _no_event_writer
        state: _Final
        try:
            state = "done"
            done = self._result(
                rid,
                state,
                result=actions.perform(
                    self._context(),
                    request,
                    args,
                    handlers=self._handlers(),
                    record_event=writer,
                ),
            )
        except actions.Refused as refused:
            log.warning("request %s %s: %s", rid, refused.state, refused)
            state = refused.state
            done = self._result(rid, state, refused, refused.result)
        entry.state = state
        entry.result = done
        log.info("request %s (%s %s): %s", rid, request.name, request.created_by, state)

    def _keep(self, rid: str, expires_at: datetime, result: RequestResult) -> None:
        """Keep a refusal of a request that verified, so the same id is not checked again."""
        if len(self.state.actions) >= MAX_ACTIONS:
            return
        self.state.actions[rid] = ActionEntry(state="refused", expires_at=expires_at, result=result)

    def _result(
        self,
        rid: str,
        state: _Final,
        refused: actions.Refused | None = None,
        result: dict[str, Any] | None = None,
    ) -> RequestResult:
        refusal = None
        if refused is not None:
            refusal = Refusal(code=refused.code, reason=redact(refused.reason))
        return RequestResult(
            id=rid, state=state, refusal=refusal, result=result or {}, finished_at=self.clock()
        )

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
    pinned_at = read_pinned(state_dir / KEYS_FILE).pinned_at
    settings = Settings(
        url=cloud.url,
        installation=installation,
        token_mark=token_mark(token, pinned_at),
        accept=frozenset(cloud.accept),
        share=frozenset(cloud.share),
        config_path=os.fspath(config_path) if config_path is not None else None,
        host_actions=cloud.host_actions,
        ticket_actions=cloud.ticket_actions,
        queue_actions=cloud.queue_actions,
        keys_file=state_dir / KEYS_FILE,
    )
    return Prepared(settings, token, state_dir, config.bridge.data_dir)


def state_path(state_dir: Path) -> Path:
    """``cloud-state.json`` in ``state_dir``."""
    return state_dir / STATE_FILE
