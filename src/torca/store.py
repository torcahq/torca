"""The Bridge store: one SQLite file, ``<data_dir>/torca.db`` (SPEC §4.9, §5.1a, R31).

It holds the tickets of torca tickets, their history (``ticket_events``), the lifecycle events
(``events``, append-only), the notification dedup (``notifications``) and the last-seen usage of
each runner account's quota windows (``quota_windows``) and why each ready ticket waits
(``wait_reasons``, ``wait_pass``) with the forecast of what starts next (``forecast_slots``,
``forecast_pass``) and the first three places of the forecasts of the last days
(``forecast_tops``) and the time of the last ``queue_idle`` pass (``queue_idle_pass``). Only the
Bridge writes it.

Every operation opens its own connection, so one :class:`Store` may be shared between threads, and
several processes may use the same file. Writes run in a ``BEGIN IMMEDIATE`` transaction. Times are
stored as fixed-width UTC strings, so that text order is time order.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import logging
import pkgutil
import re
import sqlite3
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any, Literal

from pydantic import TypeAdapter

from torca import store_migrations
from torca.model import (
    LANDED_TRANSITION,
    InvalidTransition,
    ItemState,
    TicketOverrides,
    TicketSource,
    Touches,
    check_item_transition,
)
from torca.paths import data_dir
from torca.redact import redact

_log = logging.getLogger(__name__)

__all__ = [
    "DB_NAME",
    "MIGRATIONS",
    "AgentToken",
    "DependencyCycle",
    "Event",
    "ForecastPass",
    "ForecastRow",
    "ForecastTop",
    "HostToken",
    "NotAReview",
    "QuotaWindowRow",
    "Store",
    "StoreError",
    "Ticket",
    "TicketEvent",
    "TicketEventKind",
    "UnknownPrerequisite",
    "Unmet",
    "WaitReasonRow",
]

DB_NAME = "torca.db"
#: The order of the line of tickets, the same as :func:`torca.model.queue_key`.
TICKET_ORDER = "t.priority DESC, t.place, t.created_at, t.id"
BUSY_TIMEOUT_MS = 5000
RUN_CLAIM_KEEP = timedelta(days=7)
"""How long a ``run_claims`` row is kept: jobs run for hours, never for days."""
_TOUCHES: TypeAdapter[list[str]] = TypeAdapter(Touches)

TicketEventKind = Literal["comment", "claim", "release", "state", "link", "reset", "flag"]


def _load_migrations(package: ModuleType) -> tuple[tuple[str, ...], ...]:
    """The ``STATEMENTS`` of the modules of ``package``, in the order of their numbers.

    Raises :class:`ImportError` unless every module is named ``m<NNNN>_<name>`` and the numbers are
    1..N with no gap and no repeat.
    """
    numbered: list[tuple[int, str]] = []
    for module in pkgutil.iter_modules(package.__path__):
        match = re.fullmatch(r"m([0-9]{4})_\w+", module.name)
        if match is None:
            raise ImportError(f"{package.__name__}.{module.name}: not named m<NNNN>_<name>")
        numbered.append((int(match[1]), module.name))
    numbered.sort()
    if [number for number, _ in numbered] != list(range(1, len(numbered) + 1)):
        names = ", ".join(name for _, name in numbered)
        raise ImportError(
            f"{package.__name__}: migration numbers must be 1..N with no gap and no repeat, "
            f"found {names}"
        )
    return tuple(
        importlib.import_module(f"{package.__name__}.{name}").STATEMENTS for _, name in numbered
    )


#: Forward migrations: entry ``n`` (from 0) takes the schema from version ``n`` to ``n + 1``.
#: Each is a module of :mod:`torca.store_migrations`; a released one is never edited.
MIGRATIONS: tuple[tuple[str, ...], ...] = _load_migrations(store_migrations)


class StoreError(Exception):
    """The store file cannot be used (for example it was written by a newer torca)."""


_read_only = False


def set_read_only(on: bool = True) -> None:
    """Open every :class:`Store` of this process read-only from now on.

    For a process that only reads another process's store, such as ``torca web run`` reading the
    Bridge's: the file is opened with SQLite's ``mode=ro`` and ``query_only``, never created, never
    migrated and never written (:meth:`Store.transaction` raises). A store whose schema version is
    not this torca's is refused, because reading it with other queries could give wrong answers
    and migrating it is the Bridge's job.
    """
    global _read_only
    _read_only = on


def is_read_only() -> bool:
    """Whether :func:`set_read_only` is on."""
    return _read_only


class UnknownPrerequisite(ValueError):
    """A ticket names a prerequisite (an id or an ``external_ref``) that no ticket has."""


class DependencyCycle(ValueError):
    """A ticket's prerequisites would make it wait for itself."""


class NotAReview(ValueError):
    """A ticket waits for a PASS (``after_pass``) of a ticket that gives no verdict."""


class BadRepeat(ValueError):
    """A review repeats what it cannot: a ticket that is no review, or of another repository, or
    a ticket that is not a review itself."""


@dataclass(frozen=True, slots=True)
class Ticket:
    """One row of ``tickets``."""

    id: int
    project: str
    repo: str | None
    title: str
    body: str
    labels: tuple[str, ...]
    priority: int
    state: ItemState
    runs: int
    attempts: int
    infra_failures: int
    claim_id: str | None
    external_ref: str | None
    start_ref: str | None
    push_to: str | None
    branch: str | None
    pr_url: str | None
    cost_usd: float | None
    created_by: str
    created_at: datetime
    updated_at: datetime
    after: tuple[int, ...]
    overrides: TicketOverrides
    #: The id shared by the tickets of one story file import.
    batch: str | None = None
    #: The files, folders and globs the ticket says it will change.
    touches: tuple[str, ...] = ()
    #: Where the ticket came from; ``None`` when it does not say.
    source: TicketSource | None = None
    #: The named set the ticket belongs to, such as a story; a set exists while a ticket names it.
    group: str | None = None
    release: str | None = None
    #: Who last set the priority with ``ticket set`` or ``ticket move``, and when; ``None`` before.
    priority_set_by: str | None = None
    priority_set_at: datetime | None = None
    #: The place among tickets of the same priority, lowest first; 0 unless ``ticket move`` set it.
    place: int = 0
    #: The tracker's own priority word, as the tracker gave it; ``None`` when it gave none.
    tracker_priority: str | None = None
    #: ``priority`` follows the project's ``tracker_priorities`` map; a person's choice ends it.
    follows_tracker: bool = False
    #: The base branch the ticket names; ``None``: its queue's, else its project's decides.
    base: str | None = None
    #: The base it resolved to from ``base`` or its queue's when it was first claimed, and where
    #: that came from (``ticket`` or ``queue:<name>``); it keeps it for good.
    base_pin: str | None = None
    base_pin_from: str | None = None
    #: What the ticket delivers: ``change``, ``report`` or ``review``.
    delivers: str = "change"
    #: The ref a report or review looks at; ``None`` leaves it to the base.
    from_ref: str | None = None
    #: ``pass`` or ``block`` once a review decided; ``None`` before.
    verdict: str | None = None
    #: Prerequisites that must pass, not only be done; each is in ``after`` too.
    after_pass: tuple[int, ...] = ()
    #: The review this review repeats (``delivers`` is ``review``); ``None`` for the others.
    repeats: int | None = None

    @property
    def following(self) -> bool:
        """The priority follows a word the tracker gave. What people and the web app are told: a
        ticket whose tracker gave none has nothing to follow, though a first word would count."""
        return self.follows_tracker and self.tracker_priority is not None


@dataclass(frozen=True, slots=True)
class Unmet:
    """A prerequisite of a ready ticket that is not met, and what it is now."""

    prerequisite: int
    #: It is in ``after_pass``: ``done`` is not enough, it must have the verdict ``pass``.
    must_pass: bool
    #: ``None`` when no ticket has the id.
    state: str | None
    verdict: str | None
    #: The review that counts in place of ``prerequisite`` (the newest of the reviews that repeat
    #: it) when that is another ticket; ``state`` and ``verdict`` are then its own. ``None``
    #: when the prerequisite counts itself.
    counts: int | None = None


@dataclass(frozen=True, slots=True)
class Counting:
    """The review that counts for a review named in ``after_pass``, and what it is now."""

    id: int
    state: str
    verdict: str | None


@dataclass(frozen=True, slots=True)
class TicketReport:
    """One row of ``ticket_reports``: what one job of a ticket reported."""

    id: int
    ticket_id: int
    job_key: str
    run: int
    at: datetime
    commit: str | None
    from_ref: str | None
    verdict: str | None
    truncated: bool
    text: str


@dataclass(frozen=True, slots=True)
class TicketEvent:
    """One row of ``ticket_events``."""

    id: int
    ticket_id: int
    ts: datetime
    kind: TicketEventKind
    body: str
    dedup_key: str | None
    data: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Event:
    """One row of ``events``."""

    id: int
    ts: datetime
    type: str
    job_key: str | None
    ticket_id: int | None
    dedup_key: str | None
    data: dict[str, Any]


@dataclass(frozen=True, slots=True)
class QuotaWindowRow:
    """The latest numbers seen for one usage window of one runner account."""

    account: str
    window: str
    utilization: float
    resets_at: datetime | None
    seen_at: datetime


@dataclass(frozen=True, slots=True)
class WaitReasonRow:
    """Why a ready ticket waited at the last intake pass (``docs/queues.md``).

    ``since`` is when this code with these arguments began; it stays while they do not change.
    """

    ticket_id: int
    code: str
    args: dict[str, Any]
    text: str
    since: datetime


@dataclass(frozen=True, slots=True)
class ForecastRow:
    """Where a ready ticket stands in the forecast of the last intake pass (``docs/queues.md``)."""

    ticket_id: int
    position: int
    likely_host: str | None
    wave: int
    eta_s: float | None
    """Seconds from the pass to the expected start; ``None`` without enough run history."""


@dataclass(frozen=True, slots=True)
class ForecastPass:
    """The facts of the pass that made the stored forecast. ``old`` is set when a later pass
    could not make one, so the rows are those of an earlier pass."""

    at: datetime
    horizon_s: float
    lookahead: int
    placed: int
    cut: bool
    old: bool = False


def _minute(at: datetime, eta_s: float) -> str:
    """The expected start ``eta_s`` after ``at``, rounded to the minute."""
    start = at.astimezone(UTC) + timedelta(seconds=eta_s)
    return _stamp((start + timedelta(seconds=30)).replace(second=0, microsecond=0))


def _args_json(args: Mapping[str, Any]) -> str:
    return json.dumps(_redacted(args), sort_keys=True, separators=(",", ":"))


@dataclass(frozen=True, slots=True)
class HostToken:
    """One row of ``host_tokens``: never the token itself, only its prefix and salted hash."""

    id: int
    host: str
    prefix: str
    hash: str
    created_at: datetime | None
    created_by: str | None
    last_used_at: datetime | None
    revoked_at: datetime | None


def _host_token(row: sqlite3.Row) -> HostToken:
    values = dict(row)
    for name in ("created_at", "last_used_at", "revoked_at"):
        if values[name] is not None:
            values[name] = datetime.fromisoformat(values[name])
    return HostToken(**values)


@dataclass(frozen=True, slots=True)
class AgentToken:
    """One row of ``agent_tokens``: a token that can only be used for MCP. Never the token itself.

    ``repos`` are the repositories it may add tickets to.
    """

    id: int
    name: str
    prefix: str
    hash: str
    repos: tuple[str, ...]
    created_at: datetime | None
    created_by: str | None
    last_used_at: datetime | None
    revoked_at: datetime | None


def _agent_token(row: sqlite3.Row) -> AgentToken:
    values = dict(row)
    values["repos"] = tuple(json.loads(values.pop("repos_json")))
    for name in ("created_at", "last_used_at", "revoked_at"):
        if values[name] is not None:
            values[name] = datetime.fromisoformat(values[name])
    return AgentToken(**values)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _stamp(when: datetime) -> str:
    if when.tzinfo is None:
        raise ValueError("times must carry a time zone")
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _redacted(value: Any) -> Any:  # noqa: ANN401 - walks arbitrary JSON data
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, Mapping):
        return {_redacted(k): _redacted(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_redacted(v) for v in value]
    return value


def _ticket(row: sqlite3.Row) -> Ticket:
    values = dict(row)
    # Not validated again: a stored ticket must stay readable whatever the rules become.
    source = TicketSource.model_construct(
        **{name: values.pop(f"source_{name}") for name in TicketSource.model_fields}
    )
    values["source"] = source or None
    values["group"] = values.pop("grp")
    values["labels"] = tuple(json.loads(values.pop("labels_json")))
    values["after"] = tuple(json.loads(values.pop("after_json")))
    values["after_pass"] = tuple(json.loads(values.pop("after_pass_json", "[]")))
    values["overrides"] = TicketOverrides.model_validate_json(values.pop("overrides_json"))
    values["touches"] = tuple(json.loads(values.pop("touches_json") or "[]"))
    values["state"] = ItemState(values["state"])
    values["follows_tracker"] = bool(values["follows_tracker"])
    values["created_at"] = datetime.fromisoformat(values["created_at"])
    values["updated_at"] = datetime.fromisoformat(values["updated_at"])
    if values["priority_set_at"] is not None:
        values["priority_set_at"] = datetime.fromisoformat(values["priority_set_at"])
    return Ticket(**values)


def _event(r: sqlite3.Row) -> Event:
    return Event(
        id=r["id"],
        ts=datetime.fromisoformat(r["ts"]),
        type=r["type"],
        job_key=r["job_key"],
        ticket_id=r["ticket_id"],
        dedup_key=r["dedup_key"],
        data=json.loads(r["data_json"]),
    )


def _ticket_event(r: sqlite3.Row) -> TicketEvent:
    return TicketEvent(
        id=r["id"],
        ticket_id=r["ticket_id"],
        ts=datetime.fromisoformat(r["ts"]),
        kind=r["kind"],
        body=r["body"],
        dedup_key=r["dedup_key"],
        data=json.loads(r["data_json"]),
    )


def _overrides(given: TicketOverrides | Mapping[str, Any] | None) -> TicketOverrides:
    overrides = TicketOverrides.model_validate({} if given is None else given)
    for name in ("model", "route", "runner"):
        value = getattr(overrides, name)
        if value is not None and not value.strip():
            raise ValueError(f"{name} override must not be empty")
    return overrides


def _prerequisites(
    db: sqlite3.Connection, after: Sequence[int | str], external_ref: str | None
) -> list[int]:
    """The ticket ids named by ``after`` (ids or external refs), in order, without repeats."""
    found: dict[int, None] = {}
    for wanted in after:
        # A new ticket has no dependents yet, so the only cycle it can close is on itself.
        if external_ref is not None and wanted == external_ref:
            raise DependencyCycle(f"ticket {external_ref!r} cannot come after itself")
        if isinstance(wanted, str):
            column, known = "external_ref", True
        elif isinstance(wanted, int) and not isinstance(wanted, bool):
            column, known = "id", 0 < wanted < 2**63  # larger numbers do not fit SQLite
        else:
            raise ValueError(f"a prerequisite is a ticket id or an external ref, got {wanted!r}")
        row = None
        if known:
            # `column` is one of the two constants above.
            query = f"SELECT id FROM tickets WHERE {column} = ?"  # noqa: S608
            row = db.execute(query, (wanted,)).fetchone()
        if row is None:
            raise UnknownPrerequisite(f"unknown prerequisite: {wanted!r}")
        found[row["id"]] = None
    return list(found)


def _only_reviews(db: sqlite3.Connection, ids: Sequence[int]) -> None:
    """Raise :class:`NotAReview` if one of the tickets ``ids`` does not deliver a ``review``."""
    for ticket_id in ids:
        row = db.execute("SELECT delivers FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        if row is not None and row["delivers"] != "review":
            raise NotAReview(
                f"ticket {ticket_id} delivers a {row['delivers']}, not a review: only a review "
                "gives a verdict, so after_pass cannot wait for it"
            )


_COUNTING = (
    "COALESCE((WITH RECURSIVE chain(id) AS (SELECT {start} UNION"
    " SELECT r.id FROM tickets r JOIN chain ON r.repeats = chain.id)"
    " SELECT MAX(c.id) FROM chain JOIN tickets c ON c.id = chain.id"
    " WHERE c.state IS NOT 'cancelled'), {start})"
)
"""The SQL of the id of the review that counts for the review ``{start}`` (an expression): the
newest, that is the highest id, of it and the reviews that repeat it, directly or through others,
that is not ``cancelled``; the review itself when all of them are. One statement: the walk follows
``tickets_repeats``."""

_UNMET = (
    "(p.state IS NOT 'done' OR (EXISTS (SELECT 1 FROM"
    " json_each(t.after_pass_json) w WHERE w.value = a.value) AND NOT EXISTS (SELECT 1 FROM"
    " tickets n WHERE n.id = " + _COUNTING.format(start="a.value") + " AND n.state = 'done'"
    " AND n.verdict = 'pass')))"
)
"""The condition on ``a`` (a row of ``json_each(t.after_json)``) and ``p`` (its ticket, left
joined) that says a prerequisite of ``t`` is not met: not ``done``, or in ``after_pass`` and the
review that counts for it (:data:`_COUNTING`) is not ``done`` with the verdict ``pass``."""


def _repeating(db: sqlite3.Connection, reviews: Sequence[int]) -> list[int]:
    """``reviews`` and the reviews that repeat them, directly or through others: each of them may
    be the one that counts."""
    if not reviews:
        return []
    rows = db.execute(
        "WITH RECURSIVE chain(id) AS (SELECT value FROM json_each(?) UNION"
        " SELECT r.id FROM tickets r JOIN chain ON r.repeats = chain.id) SELECT id FROM chain",
        (json.dumps(list(reviews)),),
    ).fetchall()
    return [int(row["id"]) for row in rows]


_PAST_WAITING = frozenset({"in_review", "done", "cancelled"})
"""States in which a ticket does not wait for a PASS any more: a later review does not stop it."""


def _way_back(
    db: sqlite3.Connection,
    after: Sequence[int],
    after_pass: Sequence[int],
    *,
    me: int | None = None,
    counts_for: Collection[int] = (),
) -> int | None:
    """The ticket through which one that waits for ``after`` and ``after_pass`` would wait for
    itself, or ``None``; ``0`` when it would do so directly.

    ``me`` is its id when it exists. A new review has none: ``counts_for`` holds the reviews it
    repeats, and whatever waits for a PASS of one of them will wait for it."""
    if counts_for and not set(counts_for).isdisjoint(after_pass):
        return 0
    todo = [(0, n) for n in (*after, *_repeating(db, after_pass))]
    seen: set[int] = set()
    while todo:
        via, current = todo.pop()
        if current == me:
            return via
        if current in seen:
            continue
        seen.add(current)
        row = db.execute(
            "SELECT state, after_json, after_pass_json FROM tickets WHERE id = ?", (current,)
        ).fetchone()
        if row is None:
            continue
        nexts = json.loads(row["after_json"])
        if row["state"] not in _PAST_WAITING:
            passing = json.loads(row["after_pass_json"])
            if not set(counts_for).isdisjoint(passing):
                return current
            nexts += _repeating(db, passing)
        todo += [(current, n) for n in nexts]
    return None


def _same_repository(db: sqlite3.Connection, one: str, other: str) -> bool:
    """Whether the repository profiles ``one`` and ``other`` have the same address."""
    if one == other:
        return True
    rows = db.execute(
        "SELECT address_key FROM repos WHERE name IN (?, ?) AND address_key != ''", (one, other)
    ).fetchall()
    return len(rows) == 2 and rows[0]["address_key"] == rows[1]["address_key"]


def _repeat_target(
    db: sqlite3.Connection,
    repeats: int | str,
    *,
    delivers: str,
    project: str,
    external_ref: str | None,
    after: Sequence[int],
    after_pass: Sequence[int],
) -> int:
    """The id of the review a new review repeats. Raises :class:`BadRepeat`,
    :class:`UnknownPrerequisite`, or :class:`DependencyCycle` when the new review would wait for
    itself: it counts for every review it repeats, so nothing it waits for may wait for a PASS of
    one of them."""
    if delivers != "review":
        raise BadRepeat(f"repeats with delivers {delivers}: only a review can repeat a review")
    (target,) = _prerequisites(db, [repeats], external_ref)
    row = db.execute(
        "SELECT delivers, project, repeats FROM tickets WHERE id = ?", (target,)
    ).fetchone()
    if row["delivers"] != "review":
        raise BadRepeat(f"ticket {target} delivers a {row['delivers']}, not a review")
    if not _same_repository(db, project, row["project"]):
        raise BadRepeat(
            f"ticket {target} is a review of another repository ({row['project']}), "
            f"not of {project}"
        )
    seen = {target}
    while (up := row["repeats"]) is not None:  # the chain above it ends: check all the same
        if up in seen:
            raise DependencyCycle(f"ticket {target} is in a cycle of repeats")
        seen.add(up)
        row = db.execute("SELECT repeats FROM tickets WHERE id = ?", (up,)).fetchone()
    via = _way_back(db, after, after_pass, counts_for=seen)
    if via is not None:
        raise DependencyCycle(
            f"a review that repeats ticket {target} cannot wait for its PASS: it would wait for "
            "itself"
            if via == 0
            else f"a review that repeats ticket {target} cannot come after ticket {via}: that one "
            "waits for a PASS the new review would have to give"
        )
    return target


TOP_PLACES = 3
"""How many first places of a forecast ``forecast_tops`` keeps (``torca plan --check``)."""

TOP_KEEP = timedelta(days=7)
"""How long a row of ``forecast_tops`` is kept."""

TOP_ROWS = 2000
"""Most rows ``forecast_tops`` keeps, whatever their age."""


@dataclass(frozen=True, slots=True)
class ForecastTop:
    """The first places of one forecast, as stored in ``forecast_tops``."""

    at: datetime
    tickets: tuple[int, ...]


def _write_top(db: sqlite3.Connection, at: datetime, rows: Sequence[ForecastRow]) -> None:
    """Keep the first :data:`TOP_PLACES` of a forecast when they differ from the last kept."""
    top = [r.ticket_id for r in sorted(rows, key=lambda r: r.position)[:TOP_PLACES]]
    if not top:
        return
    last = db.execute(
        "SELECT first, second, third FROM forecast_tops ORDER BY id DESC LIMIT 1"
    ).fetchone()
    padded = (top + [None] * TOP_PLACES)[:TOP_PLACES]
    if last is not None and list(last) == padded:
        return
    db.execute(
        "INSERT INTO forecast_tops (at, first, second, third) VALUES (?, ?, ?, ?)",
        (_stamp(at), *padded),
    )
    db.execute("DELETE FROM forecast_tops WHERE at < ?", (_stamp(at - TOP_KEEP),))
    db.execute(
        "DELETE FROM forecast_tops WHERE id <= (SELECT id FROM forecast_tops"
        " ORDER BY id DESC LIMIT 1 OFFSET ?)",
        (TOP_ROWS,),
    )


class Store:
    """Access to one ``torca.db``. Opening it creates or upgrades the schema."""

    def __init__(
        self,
        path: Path,
        *,
        clock: Callable[[], datetime] = _utc_now,
        read_only: bool = False,
    ) -> None:
        """``read_only`` opens this one store without writing: no migration, no new file; a store
        of another schema version is refused (:class:`StoreError`)."""
        self.path = Path(path)
        self.clock = clock
        self.read_only = read_only or _read_only
        if self.read_only:
            self._check_readable()
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._migrate()

    def _check_readable(self) -> None:
        """Read-only: the file must exist and have exactly this torca's schema version."""
        if not self.path.is_file():
            raise StoreError(f"{self.path} does not exist; start torca on the Bridge first")
        with self.read() as db:
            version = self._version(db)
        if version != len(MIGRATIONS):
            raise StoreError(
                f"{self.path} has schema version {version}; this torca reads version "
                f"{len(MIGRATIONS)} only. Run the same torca version as the Bridge."
            )

    @classmethod
    def in_data_dir(
        cls, configured: str | None = None, *, clock: Callable[[], datetime] = _utc_now
    ) -> Store:
        """The store of this installation (:func:`torca.paths.data_dir`)."""
        return cls(data_dir(configured) / DB_NAME, clock=clock)

    # ------------------------------------------------------------------------------- connections

    def _connect(self) -> sqlite3.Connection:
        if getattr(self, "read_only", False):
            db = sqlite3.connect(
                f"{self.path.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None
            )
            db.execute("PRAGMA query_only = ON")
        else:
            db = sqlite3.connect(self.path, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
        db.execute("PRAGMA foreign_keys = ON")
        return db

    @contextlib.contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """A connection for queries."""
        with contextlib.closing(self._connect()) as db:
            yield db

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """A write transaction: committed on success, rolled back on any error."""
        if self.read_only:
            raise StoreError(f"{self.path} is open read-only in this process; it cannot be written")
        with self.read() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    # -------------------------------------------------------------------------------- migrations

    @staticmethod
    def _version(db: sqlite3.Connection) -> int:
        found = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
        ).fetchone()
        if found is None:
            return 0
        row = db.execute("SELECT version FROM schema_version").fetchone()
        return 0 if row is None else int(row["version"])

    def _enable_wal(self) -> None:
        # Switching a new file to WAL can report "locked" without waiting for busy_timeout.
        deadline = time.monotonic() + BUSY_TIMEOUT_MS / 1000
        while True:
            try:
                with self.read() as db:
                    db.execute("PRAGMA journal_mode = WAL")
                return
            except sqlite3.OperationalError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)

    def _migrate(self) -> None:
        with self.read() as db:
            version = self._version(db)
        if version == len(MIGRATIONS):
            return
        self._check_not_newer(version)
        self._enable_wal()
        with self.transaction() as db:
            version = self._version(db)  # another process may have upgraded it meanwhile
            self._check_not_newer(version)
            if version == len(MIGRATIONS):
                return
            if version > 0:
                self._backup(version)
            db.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)")
            for statements in MIGRATIONS[version:]:
                for statement in statements:
                    db.execute(statement)
            db.execute("DELETE FROM schema_version")
            db.execute("INSERT INTO schema_version (version) VALUES (?)", (len(MIGRATIONS),))

    def _check_not_newer(self, version: int) -> None:
        if version > len(MIGRATIONS):
            raise StoreError(
                f"{self.path} has schema version {version}; this torca knows up to "
                f"{len(MIGRATIONS)}. Upgrade torca."
            )

    def _backup(self, version: int) -> None:
        """Copy the file as it is now to ``<name>.bak-<version>`` (including what is in the WAL)."""
        target = self.path.with_name(f"{self.path.name}.bak-{version}")
        partial = target.with_name(f"{target.name}.partial")
        partial.unlink(missing_ok=True)
        with self.read() as source, contextlib.closing(sqlite3.connect(partial)) as copy:
            source.backup(copy)
        partial.replace(target)

    # ----------------------------------------------------------------------------------- tickets

    def add_ticket(
        self,
        *,
        project: str,
        title: str,
        created_by: str,
        body: str = "",
        repo: str | None = None,
        labels: Sequence[str] = (),
        priority: int = 50,
        external_ref: str | None = None,
        start_ref: str | None = None,
        push_to: str | None = None,
        after: Sequence[int | str] = (),
        overrides: TicketOverrides | Mapping[str, Any] | None = None,
        state: ItemState = ItemState.READY,
        batch: str | None = None,
        touches: Sequence[str] = (),
        source: TicketSource | None = None,
        group: str | None = None,
        release: str | None = None,
        tracker_priority: str | None = None,
        follows_tracker: bool = False,
        base: str | None = None,
        delivers: str = "change",
        from_ref: str | None = None,
        after_pass: Sequence[int | str] = (),
        repeats: int | str | None = None,
        db: sqlite3.Connection | None = None,
    ) -> tuple[Ticket, bool]:
        """Add a ticket and return ``(ticket, True)``.

        ``state`` is ``ready`` or ``held``; a ``held`` one gets a ``state`` ticket event.

        If a ticket with ``external_ref`` exists, return it unchanged with ``False``.
        ``created_by`` records who added it (for example ``cli:<user>@<host>``).

        ``after`` lists prerequisites as ticket ids (``int``) or external refs (``str``); they are
        stored as ids, so a later change of refs has no effect. An unknown one raises
        :class:`UnknownPrerequisite` and a ticket naming its own ``external_ref`` raises
        :class:`DependencyCycle`; neither adds anything. ``overrides`` holds the fields of
        :class:`~torca.model.TicketOverrides`.

        ``touches`` is checked and normalised as :data:`~torca.model.Touches`. ``source`` says
        where the ticket came from; it never decides whether a ticket exists already.
        ``group`` and ``release`` name the sets the ticket belongs to; nothing declares a set.

        ``tracker_priority`` is the tracker's own word, stored as given; ``follows_tracker`` says
        that nobody chose ``priority``: it follows the tracker's word through the project's map,
        also a first word that comes later.

        ``base`` is the branch the ticket's job clones from and its pull request targets; ``None``
        leaves it to the ticket's queue, then the project.

        ``delivers`` is ``change``, ``report`` or ``review``; ``from_ref`` is the ref a report or
        review looks at. ``after_pass`` lists prerequisites (as ``after`` does) that must pass;
        each is also added to ``after``, so readers that know only ``after`` wait for ``done``. One
        that is not a ``review`` ticket raises :class:`NotAReview`.

        ``repeats`` (a ticket id or external ref) is the review a ``review`` repeats: a ticket in
        ``after_pass`` that it repeats is met by the newest of the reviews that repeat it. A
        ticket that is no review, or of another repository, raises :class:`BadRepeat`.

        ``batch`` names the import the ticket came with. Pass ``db``, a :meth:`transaction`, to add
        several tickets all or nothing.
        """
        for name, value in (("project", project), ("title", title), ("created_by", created_by)):
            if not value.strip():
                raise ValueError(f"{name} must not be empty")
        if external_ref is not None and not external_ref.strip():
            raise ValueError("external_ref must not be empty")
        if not 0 <= priority <= 100:
            raise ValueError(f"priority must be between 0 and 100, got {priority}")
        if isinstance(after, str):
            raise ValueError("after must be a list of prerequisites, not one string")
        if delivers not in ("change", "report", "review"):
            raise ValueError(f"delivers must be change, report or review, got {delivers!r}")
        if isinstance(after_pass, str):
            raise ValueError("after_pass must be a list of ticket ids, not one string")
        after = [*after, *after_pass]
        own = _overrides(overrides)
        if isinstance(touches, str):
            raise ValueError("touches must be a list of paths, not one string")
        paths = _TOUCHES.validate_python(list(touches))
        came = source or TicketSource()
        if state not in (ItemState.READY, ItemState.HELD):
            raise ValueError(f"a new ticket is ready or held, not {state!r}")
        with self.transaction() if db is None else contextlib.nullcontext(db) as db:
            if external_ref is not None:
                row = db.execute(
                    "SELECT * FROM tickets WHERE external_ref = ?", (external_ref,)
                ).fetchone()
                if row is not None:
                    return _ticket(row), False
            prerequisites = _prerequisites(db, after, external_ref)
            passing = _prerequisites(db, after_pass, external_ref)
            _only_reviews(db, passing)
            repeated = (
                None
                if repeats is None
                else _repeat_target(
                    db,
                    repeats,
                    delivers=delivers,
                    project=project,
                    external_ref=external_ref,
                    after=prerequisites,
                    after_pass=passing,
                )
            )
            now = _stamp(self.clock())
            cursor = db.execute(
                "INSERT INTO tickets (project, repo, title, body, labels_json, priority, state,"
                " external_ref, start_ref, push_to, created_by, created_at, updated_at,"
                " after_json, overrides_json, batch, touches_json, source_system, source_id,"
                " source_key, source_type, source_parent, source_url, source_rev, grp, release,"
                " tracker_priority, follows_tracker)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
                " ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    project,
                    repo,
                    title,
                    body,
                    json.dumps(list(labels)),
                    priority,
                    state.value,
                    external_ref,
                    start_ref,
                    push_to,
                    created_by,
                    now,
                    now,
                    json.dumps(prerequisites),
                    own.model_dump_json(exclude_none=True),
                    batch,
                    json.dumps(paths) if paths else None,
                    came.system,
                    came.id,
                    came.key,
                    came.type,
                    came.parent,
                    came.url,
                    came.rev,
                    group,
                    release,
                    tracker_priority,
                    int(follows_tracker),
                ),
            )
            if delivers != "change" or from_ref is not None or passing:
                # Only then: a store of the version before has none of these columns
                db.execute(
                    "UPDATE tickets SET delivers = ?, from_ref = ?, after_pass_json = ?"
                    " WHERE id = ?",
                    (
                        delivers,
                        from_ref,
                        json.dumps(passing),
                        cursor.lastrowid,
                    ),
                )
            if repeated is not None:
                db.execute(
                    "UPDATE tickets SET repeats = ? WHERE id = ?", (repeated, cursor.lastrowid)
                )
            if base is not None:  # a store of the version before has no such column
                db.execute("UPDATE tickets SET base = ? WHERE id = ?", (base, cursor.lastrowid))
            if state is ItemState.HELD:
                assert cursor.lastrowid is not None  # noqa: S101 - set by the INSERT
                self.record(db, cursor.lastrowid, "state", data={"to": state.value})
            row = db.execute("SELECT * FROM tickets WHERE id = ?", (cursor.lastrowid,)).fetchone()
            return _ticket(row), True

    @staticmethod
    def edit_prerequisites(
        db: sqlite3.Connection,
        ticket_id: int,
        after: Sequence[int | str],
        keep: Sequence[int] | None = None,
    ) -> list[int]:
        """The ids ``after`` names for the existing ticket ``ticket_id``, in order.

        Raises :class:`UnknownPrerequisite`, or :class:`DependencyCycle` when the ticket would
        wait for itself, directly or through the prerequisites of its prerequisites.

        ``keep`` is the ticket's ``after_pass`` as it will be; ``None`` reads the stored one.
        """
        ids = _prerequisites(db, after, None)
        if keep is None:
            row = db.execute(
                "SELECT after_pass_json FROM tickets WHERE id = ?", (ticket_id,)
            ).fetchone()
            keep = json.loads(row["after_pass_json"]) if row is not None else []
        # What must pass stays a prerequisite: dropping it from `after` would lose the rule.
        ids += [n for n in keep if n not in ids]
        if ticket_id in ids:
            raise DependencyCycle(f"ticket {ticket_id} cannot come after itself")
        via = _way_back(db, ids, keep, me=ticket_id)
        if via == 0:  # it repeats a review it must wait for
            raise DependencyCycle(
                f"ticket {ticket_id} cannot wait for a PASS that it has to give itself"
            )
        if via is not None:
            raise DependencyCycle(
                f"ticket {ticket_id} cannot come after ticket {via}: "
                f"ticket {via} already waits for it"
            )
        return ids

    @staticmethod
    def edit_after_pass(
        db: sqlite3.Connection, ticket_id: int, after_pass: Sequence[int | str]
    ) -> list[int]:
        """The ids ``after_pass`` names for the existing ticket ``ticket_id``, in order.

        Raises what :meth:`edit_prerequisites` raises, and :class:`NotAReview` for a ticket that is
        not a ``review``.
        """
        ids = _prerequisites(db, after_pass, None)
        _only_reviews(db, ids)
        row = db.execute("SELECT after_json FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        current = json.loads(row["after_json"]) if row is not None else []
        # The cycle check of the whole list, as the ticket will have it.
        Store.edit_prerequisites(db, ticket_id, [*current, *ids], keep=ids)
        return ids

    @staticmethod
    def waiting_for_pass(db: sqlite3.Connection, ticket_id: int) -> list[int]:
        """The tickets that start only after ``ticket_id`` says PASS."""
        rows = db.execute(
            "SELECT t.id FROM tickets t, json_each(t.after_pass_json) w"
            " WHERE w.value = ? ORDER BY t.id",
            (ticket_id,),
        ).fetchall()
        return [row["id"] for row in rows]

    @staticmethod
    def repeated_by(db: sqlite3.Connection, ticket_id: int) -> list[int]:
        """The reviews that repeat the review ``ticket_id`` directly, by id."""
        rows = db.execute(
            "SELECT id FROM tickets WHERE repeats = ? ORDER BY id", (ticket_id,)
        ).fetchall()
        return [row["id"] for row in rows]

    def counting_reviews(self, ids: Collection[int]) -> dict[int, Counting]:
        """For each review of ``ids`` that exists the review that counts for it in ``after_pass``:
        the newest review that is not ``cancelled`` of those that repeat it, directly or through
        others, itself when none does. One read, whatever the number of tickets."""
        if not ids:
            return {}
        with self.read() as db:
            rows = db.execute(
                "SELECT w.value AS review, n.id AS id, n.state AS state, n.verdict AS verdict"  # noqa: S608
                " FROM json_each(?) w JOIN tickets n ON n.id = "
                + _COUNTING.format(start="w.value"),
                (json.dumps(sorted(ids)),),
            ).fetchall()
        return {int(r["review"]): Counting(int(r["id"]), r["state"], r["verdict"]) for r in rows}

    @staticmethod
    def edit_ticket(
        db: sqlite3.Connection,
        ticket_id: int,
        *,
        title: str | None = None,
        body: str | None = None,
        touches: Sequence[str] | None = None,
        after: Sequence[int] | None = None,
        after_pass: Sequence[int] | None = None,
        overrides: TicketOverrides | None = None,
        base: str | None = None,
        clear_base: bool = False,
        delivers: str | None = None,
        from_ref: str | None = None,
        clear_from_ref: bool = False,
    ) -> None:
        """Write the given fields of a ticket inside a transaction; ``None`` leaves a field.

        Checks nothing about the state and records no event: the caller reads the ticket in the
        same transaction, and records who changed what.
        """
        sets: dict[str, object] = {}
        if title is not None:
            sets["title"] = title
        if body is not None:
            sets["body"] = body
        if touches is not None:
            paths = _TOUCHES.validate_python(list(touches))
            sets["touches_json"] = json.dumps(paths) if paths else None
        if after is not None or after_pass is not None:
            row = db.execute(
                "SELECT after_json, after_pass_json FROM tickets WHERE id = ?", (ticket_id,)
            ).fetchone()
            if row is None:
                return
            passing = list(json.loads(row["after_pass_json"]) if after_pass is None else after_pass)
            wanted = list(json.loads(row["after_json"]) if after is None else after)
            # Every id that must pass is also a prerequisite.
            wanted += [n for n in passing if n not in wanted]
            sets["after_json"] = json.dumps(wanted)
            if after_pass is not None:
                sets["after_pass_json"] = json.dumps(list(dict.fromkeys(passing)))
        if overrides is not None:
            sets["overrides_json"] = overrides.model_dump_json(exclude_none=True)
        if base is not None or clear_base:
            sets["base"] = base
        if delivers is not None:
            sets["delivers"] = delivers
        if from_ref is not None or clear_from_ref:
            sets["from_ref"] = from_ref
        if not sets:
            return
        # The column names are the constants above; values go through the parameters.
        assignments = ", ".join(f"{name} = ?" for name in sets)
        db.execute(
            f"UPDATE tickets SET {assignments} WHERE id = ?",  # noqa: S608
            (*sets.values(), ticket_id),
        )

    @staticmethod
    def set_ticket_project(db: sqlite3.Connection, ticket_id: int, project: str) -> None:
        """Change the stored key (the repository profile's name) of a ticket inside a transaction.

        Like :meth:`edit_ticket` it records no event: the caller says who changed it.
        """
        if not project.strip():
            raise ValueError("project must not be empty")
        db.execute("UPDATE tickets SET project = ? WHERE id = ?", (project, ticket_id))

    @staticmethod
    def find_ticket(db: sqlite3.Connection, ticket_id: int) -> Ticket | None:
        """:meth:`get_ticket` inside an open connection or transaction."""
        row = db.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        return None if row is None else _ticket(row)

    def get_ticket(self, ticket_id: int) -> Ticket | None:
        """The ticket, or ``None``."""
        with self.read() as db:
            return self.find_ticket(db, ticket_id)

    def _select(
        self, where: str, params: Sequence[object], tail: str, *, bodies: bool = True
    ) -> list[Ticket]:
        # `where` and `tail` are constants of this module; values always go through `params`.
        with self.read() as db:
            columns = "*"
            if not bodies:  # every column but the body, which comes back empty
                columns = ", ".join(
                    "'' AS body" if r["name"] == "body" else f't."{r["name"]}"'
                    for r in db.execute("PRAGMA table_info(tickets)")
                )
            query = f"SELECT {columns} FROM tickets t WHERE {where} {tail}"  # noqa: S608
            return [_ticket(row) for row in db.execute(query, params)]

    def list_tickets(
        self,
        states: Collection[ItemState] | None = None,
        *,
        limit: int | None = None,
        unblocked: bool = False,
        per_project: bool = False,
        bodies: bool = True,
    ) -> list[Ticket]:
        """Tickets in ``states`` (default: all) in line order: highest priority first, then by
        ``place`` (which ``ticket move`` sets), then oldest first, then by id.

        ``unblocked`` leaves out tickets with a prerequisite that is not ``done``, or, for one in
        ``after_pass``, has not the verdict ``pass``.

        With ``per_project``, a ``limit`` below the number of matching tickets is shared out over
        the projects: every project's best ticket is chosen first, then every project's second
        best, and so on (within a round, in the usual order) until ``limit`` is reached. The
        chosen tickets come back in the usual order. Without it, ``limit`` keeps the first
        tickets overall, so one busy project can fill it alone.

        Without ``bodies``, each ticket's ``body`` is empty and is not read.
        """
        where, params = "1", list[object]()
        if states is not None:
            where = f"t.state IN ({', '.join('?' * len(states))})"
            params = [ItemState(s).value for s in states]
        if unblocked:
            # A prerequisite with no row counts as not done; one in after_pass must also have
            # passed.
            where += (
                " AND NOT EXISTS (SELECT 1 FROM json_each(t.after_json) a"  # noqa: S608
                " LEFT JOIN tickets p ON p.id = a.value WHERE " + _UNMET + ")"
            )
        order = TICKET_ORDER
        tail = f"ORDER BY {order}"
        if limit is not None and per_project:
            # Rank tickets within their project, take whole rounds of ranks, keep today's order.
            # Only constants of this module go into the text; values go through `params`.
            where = (
                "t.id IN (SELECT r.id FROM (SELECT t.id, t.priority, t.place,"  # noqa: S608
                f" t.created_at, ROW_NUMBER() OVER (PARTITION BY t.project ORDER BY {order}) AS rnk"
                f" FROM tickets t WHERE {where}) r"
                f" ORDER BY r.rnk, {order.replace('t.', 'r.')} LIMIT ?)"
            )
            params.append(max(limit, 0))
        elif limit is not None:
            tail += " LIMIT ?"
            params.append(max(limit, 0))
        return self._select(where, params, tail, bodies=bodies)

    def tickets_since(self, ts: datetime) -> list[Ticket]:
        """Tickets changed at or after ``ts`` (by ``updated_at``), oldest change first."""
        return self._select("t.updated_at >= ?", [_stamp(ts)], "ORDER BY t.updated_at, t.id")

    def tickets_needing_attention(self) -> list[Ticket]:
        """``blocked`` tickets, and tickets flagged since their last state change."""
        # A ticket event that changed the state carries the new state as `to`.
        where = """t.state = ? OR EXISTS (
            SELECT 1 FROM ticket_events f
            WHERE f.ticket_id = t.id AND f.kind = 'flag' AND f.id > COALESCE((
                SELECT MAX(s.id) FROM ticket_events s
                WHERE s.ticket_id = t.id AND json_extract(s.data_json, '$.to') IS NOT NULL
            ), 0))"""
        return self._select(where, [ItemState.BLOCKED.value], f"ORDER BY {TICKET_ORDER}")

    def move(
        self,
        db: sqlite3.Connection,
        ticket: Ticket,
        to: ItemState,
        *,
        kind: TicketEventKind = "state",
        body: str = "",
        data: Mapping[str, Any] | None = None,
        clear_claim: bool = False,
        landed: bool = False,
    ) -> None:
        """Change a ticket's state inside a transaction and record it in ``ticket_events``.

        ``to`` may equal the current state, which only records the event (and clears the claim if
        asked). Any other change must be allowed by :data:`torca.model.ITEM_TRANSITIONS`, else
        :class:`torca.model.InvalidTransition` is raised. ``blocked → done`` (T17) also needs
        ``landed``: only the landing step has the proof, so no other caller can finish a ticket
        that was blocked after it looked.
        """
        extra = dict(data or {})
        if to != ticket.state:
            rows = check_item_transition(ticket.state, to)
            if not landed and all(row.id == LANDED_TRANSITION for row in rows):
                raise InvalidTransition("item", ticket.state, to)
            extra |= {"from": ticket.state.value, "to": to.value}
        claim_id = None if clear_claim else ticket.claim_id
        db.execute(
            "UPDATE tickets SET state = ?, claim_id = ? WHERE id = ?",
            (to.value, claim_id, ticket.id),
        )
        self.record(db, ticket.id, kind, body=body, data=extra)

    @staticmethod
    def set_priority(
        db: sqlite3.Connection,
        ticket_id: int,
        priority: int,
        *,
        place: int,
        by: str,
        at: datetime,
        follows: bool = False,
    ) -> None:
        """Store a ticket's priority, place and who set them, inside a transaction.

        A person set them, so the ticket no longer follows its tracker's priority (``follows``
        True is :func:`torca.control.tickets.follow_tracker`, which gives it back).
        Records no event: the caller does, with the old and the new value.
        """
        if not 0 <= priority <= 100:
            raise ValueError(f"priority must be between 0 and 100, got {priority}")
        db.execute(
            "UPDATE tickets SET priority = ?, place = ?, priority_set_by = ?, priority_set_at = ?,"
            " follows_tracker = ? WHERE id = ?",
            (priority, place, by, _stamp(at), int(follows), ticket_id),
        )

    @staticmethod
    def set_tracker_priority(
        db: sqlite3.Connection, ticket_id: int, word: str, priority: int | None
    ) -> None:
        """Store the tracker's word and, for a ticket that follows it, the mapped ``priority``.

        Leaves ``priority_set_by``: nobody set the priority by hand. A changed priority starts
        the place afresh (0, its age among that priority), so a place a move gave it in its old
        group never puts it ahead of older tickets in the new one. Records no event: the caller
        does, with the old and the new value.
        """
        if priority is None:
            db.execute("UPDATE tickets SET tracker_priority = ? WHERE id = ?", (word, ticket_id))
            return
        if not 0 <= priority <= 100:
            raise ValueError(f"priority must be between 0 and 100, got {priority}")
        db.execute(
            "UPDATE tickets SET tracker_priority = ?,"
            " place = CASE WHEN priority = ? THEN place ELSE 0 END, priority = ? WHERE id = ?",
            (word, priority, priority, ticket_id),
        )

    @staticmethod
    def stop_following(db: sqlite3.Connection, ticket_id: int) -> None:
        """A person chose the priority the ticket has already, before its tracker gave a word: a
        later word is stored and not followed. Nothing else changes, so there is no event."""
        db.execute("UPDATE tickets SET follows_tracker = 0 WHERE id = ?", (ticket_id,))

    @staticmethod
    def following(db: sqlite3.Connection) -> list[Ticket]:
        """The ``held`` and ``ready`` tickets whose priority follows their tracker's word. Those
        whose tracker gave no word yet are not read: there is nothing to follow."""
        rows = db.execute(
            "SELECT * FROM tickets INDEXED BY tickets_follows WHERE follows_tracker = 1"
            " AND tracker_priority IS NOT NULL AND state IN (?, ?) ORDER BY id",
            (ItemState.HELD.value, ItemState.READY.value),
        )
        return [_ticket(row) for row in rows]

    @staticmethod
    def set_place(db: sqlite3.Connection, ticket_id: int, place: int) -> None:
        """Only renumber a ticket's place; callers keep its order among the others."""
        db.execute("UPDATE tickets SET place = ? WHERE id = ?", (place, ticket_id))

    @staticmethod
    def tickets_of(
        db: sqlite3.Connection, project: str, states: Collection[ItemState]
    ) -> list[Ticket]:
        """The tickets of ``project`` in ``states`` in line order, read inside a transaction."""
        marks = ", ".join("?" * len(states))
        rows = db.execute(
            f"SELECT * FROM tickets t WHERE t.project = ? AND t.state IN ({marks})"  # noqa: S608
            f" ORDER BY {TICKET_ORDER}",
            (project, *(ItemState(s).value for s in states)),
        )
        return [_ticket(row) for row in rows]

    @staticmethod
    def lines(db: sqlite3.Connection) -> list[Ticket]:
        """The ``held`` and ``ready`` tickets of every project in line order (a queue's line is
        the ones of its queue: :func:`torca.queue_store.line_in`)."""
        query = (
            "SELECT * FROM tickets t WHERE t.state IN (?, ?)"  # noqa: S608
            f" ORDER BY {TICKET_ORDER}"
        )
        return [
            _ticket(row) for row in db.execute(query, (ItemState.HELD.value, ItemState.READY.value))
        ]

    @staticmethod
    def line(db: sqlite3.Connection, project: str) -> list[Ticket]:
        """The ``held`` and ``ready`` tickets of ``project`` in line order."""
        # Only the module's constant goes into the text; values go through the parameters.
        query = (
            "SELECT * FROM tickets t WHERE t.project = ? AND t.state IN (?, ?)"  # noqa: S608
            f" ORDER BY {TICKET_ORDER}"
        )
        params = (project, ItemState.HELD.value, ItemState.READY.value)
        return [_ticket(row) for row in db.execute(query, params)]

    def record(
        self,
        db: sqlite3.Connection,
        ticket_id: int,
        kind: TicketEventKind,
        *,
        body: str = "",
        dedup_key: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> bool:
        """:meth:`add_ticket_event` inside an open transaction."""
        now = _stamp(self.clock())
        cursor = db.execute(
            "INSERT INTO ticket_events (ticket_id, ts, kind, body, dedup_key, data_json)"
            " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (dedup_key) DO NOTHING",
            (ticket_id, now, kind, redact(body), dedup_key, json.dumps(_redacted(data or {}))),
        )
        if cursor.rowcount == 0:
            return False
        db.execute("UPDATE tickets SET updated_at = ? WHERE id = ?", (now, ticket_id))
        return True

    def add_ticket_event(
        self,
        ticket_id: int,
        kind: TicketEventKind,
        *,
        body: str = "",
        dedup_key: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> bool:
        """Add to a ticket's history (body and data redacted); False if ``dedup_key`` was used.

        ``dedup_key`` is unique across all tickets. ``flag`` events added after the latest state
        change put the ticket in :meth:`tickets_needing_attention`.
        """
        with self.transaction() as db:
            return self.record(db, ticket_id, kind, body=body, dedup_key=dedup_key, data=data)

    def add_report(
        self,
        ticket_id: int,
        *,
        job_key: str,
        run: int,
        commit: str | None,
        from_ref: str | None,
        verdict: str | None,
        truncated: bool,
        text: str,
    ) -> bool:
        """Store what a job reported. ``False`` when ``job_key`` was used: nothing changes."""
        with self.transaction() as db:
            cursor = db.execute(
                "INSERT OR IGNORE INTO ticket_reports (ticket_id, job_key, run, at, commit_sha,"
                " from_ref, verdict, truncated, text) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    ticket_id,
                    job_key,
                    run,
                    _stamp(self.clock()),
                    commit,
                    from_ref,
                    verdict,
                    int(truncated),
                    text,
                ),
            )
            return cursor.rowcount > 0

    def reports(self, ticket_id: int) -> list[TicketReport]:
        """The reports of one ticket, oldest first."""
        with self.read() as db:
            rows = db.execute(
                "SELECT * FROM ticket_reports WHERE ticket_id = ? ORDER BY id", (ticket_id,)
            ).fetchall()
        return [
            TicketReport(
                id=r["id"],
                ticket_id=r["ticket_id"],
                job_key=r["job_key"],
                run=r["run"],
                at=datetime.fromisoformat(r["at"]),
                commit=r["commit_sha"],
                from_ref=r["from_ref"],
                verdict=r["verdict"],
                truncated=bool(r["truncated"]),
                text=r["text"],
            )
            for r in rows
        ]

    @staticmethod
    def set_verdict(db: sqlite3.Connection, ticket_id: int, verdict: str | None) -> None:
        """Set the verdict of a ticket (``pass``, ``block`` or ``None``) inside the open
        transaction ``db``."""
        if verdict not in (None, "pass", "block"):
            raise ValueError(f"verdict must be pass or block, got {verdict!r}")
        db.execute("UPDATE tickets SET verdict = ? WHERE id = ?", (verdict, ticket_id))

    def ticket_events(self, ticket_id: int) -> list[TicketEvent]:
        """The history of one ticket, oldest first."""
        with self.read() as db:
            rows = db.execute(
                "SELECT * FROM ticket_events WHERE ticket_id = ? ORDER BY id", (ticket_id,)
            ).fetchall()
        return [_ticket_event(r) for r in rows]

    def flag_events(self, ticket_ids: Collection[int]) -> dict[int, list[TicketEvent]]:
        """The ticket events that the flags of ``ticket_ids`` are read from, oldest first, per
        ticket: ``flag`` and ``claim`` events and those that changed the state (data with a
        ``to``). One read for any number of tickets; a ticket without one is left out."""
        ids = sorted(set(ticket_ids))
        if not ids:
            return {}
        # One variable however many tickets there are: SQLite limits the variables of a statement.
        query = (
            "SELECT * FROM ticket_events WHERE ticket_id IN (SELECT value FROM json_each(?))"
            " AND (kind IN ('flag', 'claim') OR json_type(data_json, '$.to') IS NOT NULL)"
            " ORDER BY id"
        )
        out: dict[int, list[TicketEvent]] = {}
        with self.read() as db:
            for row in db.execute(query, (json.dumps(ids),)):
                event = _ticket_event(row)
                out.setdefault(event.ticket_id, []).append(event)
        return out

    def last_reasons(self, ticket_ids: Collection[int]) -> dict[int, str]:
        """The body of the newest ``state`` or ``flag`` ticket event that has one, per ticket of
        ``ticket_ids`` (one read for all of them); a ticket without one is left out."""
        ids = sorted(set(ticket_ids))
        if not ids:
            return {}
        marks = ", ".join("?" * len(ids))
        query = (
            "SELECT ticket_id, body FROM ticket_events WHERE id IN (SELECT MAX(id)"  # noqa: S608
            f" FROM ticket_events WHERE ticket_id IN ({marks}) AND kind IN ('state', 'flag')"
            " AND body != '' GROUP BY ticket_id)"
        )
        with self.read() as db:
            return {int(r["ticket_id"]): str(r["body"]) for r in db.execute(query, ids)}

    def ticket_events_after(self, after_id: int, limit: int) -> list[TicketEvent]:
        """At most ``limit`` rows of ``ticket_events`` with an id above ``after_id``, by id."""
        with self.read() as db:
            rows = db.execute(
                "SELECT * FROM ticket_events WHERE id > ? ORDER BY id LIMIT ?",
                (after_id, max(limit, 0)),
            ).fetchall()
        return [_ticket_event(r) for r in rows]

    def set_result(
        self,
        ticket_id: int,
        *,
        dedup_key: str,
        branch: str | None = None,
        cost_usd: float | None = None,
    ) -> bool:
        """Store what one run produced: its branch, and its cost added to the ticket's total.

        Applied once per ``dedup_key`` (for example the job key), so a replayed report does not
        count the cost twice. Returns False for a key already used.
        """
        with self.transaction() as db:
            data = {"branch": branch, "cost_usd": cost_usd}
            key = f"result:{dedup_key}"
            if not self.record(db, ticket_id, "link", dedup_key=key, data=data):
                return False
            db.execute(
                "UPDATE tickets SET branch = COALESCE(?, branch), cost_usd = CASE"
                " WHEN ? IS NULL THEN cost_usd ELSE COALESCE(cost_usd, 0) + ? END WHERE id = ?",
                (branch, cost_usd, cost_usd, ticket_id),
            )
            return True

    # ------------------------------------------------------------------------------------ events

    def append_event(
        self,
        type: str,
        *,
        dedup_key: str | None = None,
        job_key: str | None = None,
        ticket_id: int | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> bool:
        """Append a lifecycle event with ``data`` redacted; False if ``dedup_key`` was used."""
        with self.transaction() as db:
            return (
                self.insert_event(
                    db, type, dedup_key=dedup_key, job_key=job_key, ticket_id=ticket_id, data=data
                )
                is not None
            )

    def insert_event(
        self,
        db: sqlite3.Connection,
        type: str,
        *,
        dedup_key: str | None = None,
        job_key: str | None = None,
        ticket_id: int | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> int | None:
        """:meth:`append_event` inside an open transaction: the new event's id, or None if
        ``dedup_key`` was used."""
        cursor = db.execute(
            "INSERT INTO events (ts, type, job_key, ticket_id, dedup_key, data_json)"
            " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (dedup_key) DO NOTHING",
            (
                _stamp(self.clock()),
                type,
                job_key,
                ticket_id,
                dedup_key,
                json.dumps(_redacted(data or {})),
            ),
        )
        return cursor.lastrowid if cursor.rowcount == 1 else None

    def list_events(self, ticket_id: int | None = None) -> list[Event]:
        """Lifecycle events, oldest first; all of them or those of one ticket."""
        # Two texts: SQLite cannot use the `events_ticket` index through `? IS NULL OR`.
        with self.read() as db:
            if ticket_id is None:
                rows = db.execute("SELECT * FROM events ORDER BY id").fetchall()
            else:
                rows = db.execute(
                    "SELECT * FROM events WHERE ticket_id = ? ORDER BY id", (ticket_id,)
                ).fetchall()
        return [_event(r) for r in rows]

    def last_event(self, types: Iterable[str]) -> Event | None:
        """The newest lifecycle event of one of ``types``, or ``None`` (one read per type)."""
        found: list[Event] = []
        with self.read() as db:
            for type_ in types:
                row = db.execute(
                    "SELECT * FROM events WHERE type = ? ORDER BY id DESC LIMIT 1", (type_,)
                ).fetchone()
                if row is not None:
                    found.append(_event(row))
        return max(found, key=lambda e: e.id, default=None)

    def events_after(self, after_id: int, limit: int) -> list[Event]:
        """At most ``limit`` lifecycle events with an id above ``after_id``, by id (paged reads)."""
        with self.read() as db:
            rows = db.execute(
                "SELECT * FROM events WHERE id > ? ORDER BY id LIMIT ?", (after_id, max(limit, 0))
            ).fetchall()
        return [_event(r) for r in rows]

    # ----------------------------------------------------------------------------- quota windows

    def upsert_quota_windows(
        self,
        account: str,
        windows: Iterable[tuple[str, float, datetime | None]],
        seen_at: datetime,
    ) -> None:
        """Store ``(window, utilization, resets_at)`` of ``account`` as seen at ``seen_at``.

        A row already seen later is kept, so a late or replayed report does not undo newer numbers.
        """
        rows = [
            (account, window, utilization, _stamp(resets) if resets else None, _stamp(seen_at))
            for window, utilization, resets in windows
        ]
        with self.transaction() as db:
            db.executemany(
                "INSERT INTO quota_windows (account, window, utilization, resets_at, seen_at)"
                " VALUES (?, ?, ?, ?, ?) ON CONFLICT (account, window) DO UPDATE"
                " SET utilization = excluded.utilization, resets_at = excluded.resets_at,"
                " seen_at = excluded.seen_at WHERE excluded.seen_at >= quota_windows.seen_at",
                rows,
            )

    def list_quota_windows(self) -> list[QuotaWindowRow]:
        """Every stored usage window, by account and window name."""
        with self.read() as db:
            rows = db.execute("SELECT * FROM quota_windows ORDER BY account, window").fetchall()
        return [
            QuotaWindowRow(
                account=r["account"],
                window=r["window"],
                utilization=r["utilization"],
                resets_at=datetime.fromisoformat(r["resets_at"]) if r["resets_at"] else None,
                seen_at=datetime.fromisoformat(r["seen_at"]),
            )
            for r in rows
        ]

    # ------------------------------------------------------------------------------ wait reasons

    def replace_wait_reasons(
        self,
        reasons: Mapping[int, tuple[str, Mapping[str, Any], str]],
        at: datetime,
        *,
        forecast: tuple[ForecastPass, Sequence[ForecastRow]] | None = None,
        forecast_old: bool = False,
    ) -> bool:
        """Store ``{ticket id: (code, args, text)}`` of the intake pass at ``at`` in place of
        every stored reason, in one transaction; text and arguments are redacted.

        A ticket keeps its ``since`` while its code and arguments stay the same, else ``since``
        is ``at``. When no row would change, only the pass time is written. Returns whether a
        row changed.

        ``forecast`` replaces the stored forecast in the same transaction; ``forecast_old`` marks
        the stored one as old instead (the pass could not make one). Either way the cloud record
        of the forecast is made again, and kept as it was when no position, reason, host or
        minute of an expected start changed (:meth:`forecast_record`). A forecast that cannot be
        saved is logged and marks the stored one old; the reasons are stored all the same.
        """
        wanted = {
            ticket_id: (code, _args_json(args), redact(text))
            for ticket_id, (code, args, text) in reasons.items()
        }
        stamp = _stamp(at)
        with self.transaction() as db:
            old = {
                r["ticket_id"]: (r["code"], r["args_json"], r["text"], r["since"])
                for r in db.execute("SELECT * FROM wait_reasons")
            }
            changed = old.keys() != wanted.keys() or any(
                old[i][:3] != row for i, row in wanted.items()
            )
            if changed:
                rows = [
                    (
                        ticket_id,
                        code,
                        args,
                        text,
                        old[ticket_id][3]
                        if ticket_id in old and old[ticket_id][:2] == (code, args)
                        else stamp,
                    )
                    for ticket_id, (code, args, text) in wanted.items()
                ]
                db.execute("DELETE FROM wait_reasons")
                db.executemany(
                    "INSERT INTO wait_reasons (ticket_id, code, args_json, text, since)"
                    " VALUES (?, ?, ?, ?, ?)",
                    rows,
                )
            db.execute(
                "INSERT INTO wait_pass (id, at) VALUES (1, ?)"
                " ON CONFLICT (id) DO UPDATE SET at = excluded.at",
                (stamp,),
            )
            if forecast is not None or forecast_old:
                # A forecast that cannot be saved must not take the pass's reasons with it.
                db.execute("SAVEPOINT forecast")
                try:
                    self._write_forecast(db, wanted, forecast)
                except Exception:
                    _log.exception("could not save the forecast; the stored one is old")
                    db.execute("ROLLBACK TO forecast")
                    db.execute("UPDATE forecast_pass SET old = 1 WHERE id = 1")
                db.execute("RELEASE forecast")
        return changed

    @staticmethod
    def _write_forecast(
        db: sqlite3.Connection,
        reasons: Mapping[int, tuple[str, str, str]],
        forecast: tuple[ForecastPass, Sequence[ForecastRow]] | None,
    ) -> None:
        if forecast is not None:
            facts, rows = forecast
            db.execute("DELETE FROM forecast_slots")
            db.executemany(
                "INSERT INTO forecast_slots (ticket_id, position, likely_host, wave, eta_s)"
                " VALUES (?, ?, ?, ?, ?)",
                [(r.ticket_id, r.position, r.likely_host, r.wave, r.eta_s) for r in rows],
            )
            db.execute(
                "INSERT INTO forecast_pass (id, at, horizon_s, lookahead, placed, cut, old)"
                " VALUES (1, ?, ?, ?, ?, ?, 0) ON CONFLICT (id) DO UPDATE SET at = excluded.at,"
                " horizon_s = excluded.horizon_s, lookahead = excluded.lookahead,"
                " placed = excluded.placed, cut = excluded.cut, old = 0",
                (_stamp(facts.at), facts.horizon_s, facts.lookahead, facts.placed, int(facts.cut)),
            )
            _write_top(db, facts.at, rows)
        else:
            db.execute("UPDATE forecast_pass SET old = 1 WHERE id = 1")
        found = db.execute("SELECT * FROM forecast_pass WHERE id = 1").fetchone()
        if found is None:
            return
        at = datetime.fromisoformat(found["at"])
        slots = {
            r["ticket_id"]: r for r in db.execute("SELECT * FROM forecast_slots ORDER BY position")
        }
        ids = sorted(slots.keys() | reasons.keys())
        projects = {
            r["id"]: r["project"]
            for r in db.execute(
                "SELECT id, project FROM tickets WHERE id IN (SELECT value FROM json_each(?))",
                (json.dumps(ids),),
            )
        }
        tickets: list[dict[str, Any]] = []
        for ticket_id in sorted(
            ids, key=lambda i: (i not in slots, slots[i]["position"] if i in slots else 0, i)
        ):
            slot = slots.get(ticket_id)
            code, args, text = reasons.get(ticket_id, ("", "{}", ""))
            eta = None if slot is None else slot["eta_s"]
            tickets.append(
                {
                    "ticket_id": ticket_id,
                    "project": projects.get(ticket_id, ""),
                    "position": None if slot is None else slot["position"],
                    "likely_host": None if slot is None else slot["likely_host"],
                    "wave": None if slot is None else slot["wave"],
                    "eta_s": None if eta is None else round(eta / 60) * 60,
                    "starts_at": None if eta is None else _minute(at, eta),
                    "code": code or None,
                    "args": json.loads(args),
                    "reason": text or None,
                }
            )
        record = {
            "at": found["at"],
            "horizon_s": found["horizon_s"],
            "lookahead": found["lookahead"],
            "placed": found["placed"],
            "cut": bool(found["cut"]),
            "old": bool(found["old"]),
            "tickets": tickets,
        }

        def picture(data: Mapping[str, Any]) -> object:
            # What a change is: a position, reason, host or minute of an expected start (and
            # whether the forecast is old or cut), not the pass time or the seconds.
            keep = ("ticket_id", "position", "likely_host", "starts_at", "code", "reason")
            return (
                data.get("old"),
                data.get("cut"),
                [{k: t.get(k) for k in keep} for t in data.get("tickets", ())],
            )

        before = found["cloud_json"]
        if before is not None and picture(json.loads(before)) == picture(record):
            return
        db.execute(
            "UPDATE forecast_pass SET cloud_json = ? WHERE id = 1",
            (json.dumps(record, sort_keys=True, separators=(",", ":")),),
        )

    def forecast(self) -> tuple[ForecastPass | None, list[ForecastRow]]:
        """The stored forecast: the facts of its pass (``None`` before the first) and the placed
        tickets in order."""
        with self.read() as db:
            found = db.execute("SELECT * FROM forecast_pass WHERE id = 1").fetchone()
            rows = db.execute("SELECT * FROM forecast_slots ORDER BY position").fetchall()
        facts = (
            None
            if found is None
            else ForecastPass(
                at=datetime.fromisoformat(found["at"]),
                horizon_s=found["horizon_s"],
                lookahead=found["lookahead"],
                placed=found["placed"],
                cut=bool(found["cut"]),
                old=bool(found["old"]),
            )
        )
        return facts, [
            ForecastRow(
                ticket_id=r["ticket_id"],
                position=r["position"],
                likely_host=r["likely_host"],
                wave=r["wave"],
                eta_s=r["eta_s"],
            )
            for r in rows
        ]

    def swap_queue_idle_pass(self, at: datetime) -> datetime | None:
        """Record ``at`` as the time of the last ``queue_idle`` pass; return the one before (or
        ``None`` if there was none). One row, rewritten in place."""
        with self.transaction() as db:
            found = db.execute("SELECT at FROM queue_idle_pass WHERE id = 1").fetchone()
            db.execute(
                "INSERT INTO queue_idle_pass (id, at) VALUES (1, ?)"
                " ON CONFLICT (id) DO UPDATE SET at = excluded.at",
                (_stamp(at),),
            )
        return None if found is None else datetime.fromisoformat(found["at"])

    def forecast_tops(self, since: datetime) -> list[ForecastTop]:
        """The first places of the forecasts kept since ``since``, oldest first."""
        with self.read() as db:
            rows = db.execute(
                "SELECT * FROM forecast_tops WHERE at >= ? ORDER BY id", (_stamp(since),)
            ).fetchall()
        return [
            ForecastTop(
                at=datetime.fromisoformat(r["at"]),
                tickets=tuple(r[c] for c in ("first", "second", "third") if r[c] is not None),
            )
            for r in rows
        ]

    def submits(
        self, ticket_ids: Collection[int], since: datetime
    ) -> list[tuple[int, int, datetime]]:
        """The ``job.submitted`` events of ``ticket_ids`` at or after ``since`` as (ticket id,
        event id, time), oldest first (one read)."""
        ids = sorted(set(ticket_ids))
        if not ids:
            return []
        with self.read() as db:
            rows = db.execute(
                "SELECT ticket_id, id, ts FROM events WHERE type = 'job.submitted'"
                " AND ticket_id IN (SELECT value FROM json_each(?)) AND ts >= ? ORDER BY id",
                (json.dumps(ids), _stamp(since)),
            ).fetchall()
        return [(int(r["ticket_id"]), int(r["id"]), datetime.fromisoformat(r["ts"])) for r in rows]

    def ticket_states(self, ticket_ids: Collection[int]) -> dict[int, ItemState]:
        """The present state of each of ``ticket_ids`` that exists (one read)."""
        ids = sorted(set(ticket_ids))
        if not ids:
            return {}
        with self.read() as db:
            rows = db.execute(
                "SELECT id, state FROM tickets WHERE id IN (SELECT value FROM json_each(?))",
                (json.dumps(ids),),
            ).fetchall()
        return {int(r["id"]): ItemState(r["state"]) for r in rows}

    def forecast_record(self) -> dict[str, Any] | None:
        """The data of the cloud ``plan`` record, as of the last pass whose picture changed."""
        with self.read() as db:
            found = db.execute("SELECT cloud_json, old FROM forecast_pass WHERE id = 1").fetchone()
        if found is None or found["cloud_json"] is None:
            return None
        data: dict[str, Any] = json.loads(found["cloud_json"])
        # The column also covers a pass whose forecast could not be saved, record included.
        return {**data, "old": bool(found["old"])}

    def finished_run_times(self, per_project: int) -> tuple[dict[str, list[float]], list[float]]:
        """The run times in seconds of each project's last ``per_project`` finished runs and of
        the pool's, oldest first, from the ``job.finished`` events that carry ``started_at``."""
        with self.read() as db:
            rows = db.execute(
                "SELECT id, ts, data_json FROM ("
                " SELECT id, ts, data_json, ROW_NUMBER() OVER ("
                "  PARTITION BY json_extract(data_json, '$.project') ORDER BY id DESC) AS n,"
                "  ROW_NUMBER() OVER (ORDER BY id DESC) AS m"
                " FROM events WHERE type = 'job.finished'"
                " AND json_extract(data_json, '$.started_at') IS NOT NULL)"
                " WHERE n <= ?1 OR m <= ?1 ORDER BY id",
                (per_project,),
            ).fetchall()
        by_project: dict[str, list[float]] = {}
        pool: list[float] = []
        for r in rows:
            data = json.loads(r["data_json"])
            try:
                started = datetime.fromisoformat(str(data["started_at"]))
                ended = datetime.fromisoformat(str(data.get("decided_at") or r["ts"]))
                seconds = (ended - started).total_seconds()
            except (TypeError, ValueError):
                continue
            if seconds < 0 or started.tzinfo is None:
                continue
            by_project.setdefault(str(data.get("project") or ""), []).append(seconds)
            pool.append(seconds)
        return (
            {p: times[-per_project:] for p, times in by_project.items()},
            pool[-per_project:],
        )

    def wait_reasons(self, ticket_id: int | None = None) -> dict[int, WaitReasonRow]:
        """The stored reasons by ticket id: of every ticket, or of ``ticket_id`` only."""
        where, params = ("WHERE ticket_id = ?", (ticket_id,)) if ticket_id is not None else ("", ())
        with self.read() as db:
            rows = db.execute(f"SELECT * FROM wait_reasons {where}", params).fetchall()  # noqa: S608
        return {
            r["ticket_id"]: WaitReasonRow(
                ticket_id=r["ticket_id"],
                code=r["code"],
                args=json.loads(r["args_json"]),
                text=r["text"],
                since=datetime.fromisoformat(r["since"]),
            )
            for r in rows
        }

    def wait_pass_at(self) -> datetime | None:
        """When the stored reasons were worked out; ``None`` before the first pass."""
        with self.read() as db:
            row = db.execute("SELECT at FROM wait_pass WHERE id = 1").fetchone()
        return None if row is None else datetime.fromisoformat(row["at"])

    def unfinished_prerequisites(self) -> dict[int, list[int]]:
        """``ready`` tickets with a prerequisite that is not met, each with those prerequisites in
        the order of ``after`` (a prerequisite with no row counts). One is met when ``done``, and
        for one in ``after_pass`` when it also has the verdict ``pass``."""
        return {
            ticket_id: [u.prerequisite for u in unmet]
            for ticket_id, unmet in self.unmet_prerequisites().items()
        }

    def unmet_prerequisites(self) -> dict[int, list[Unmet]]:
        """What :meth:`unfinished_prerequisites` finds, with what each prerequisite is now. For a
        review in ``after_pass`` that is done, it is the review that counts for it."""
        with self.read() as db:
            rows = db.execute(
                "SELECT t.id AS id, a.value AS prereq, p.state AS state, p.verdict AS verdict,"  # noqa: S608
                " EXISTS (SELECT 1 FROM json_each(t.after_pass_json) w WHERE w.value = a.value)"
                " AS must_pass, n.id AS counts, n.state AS counts_state,"
                " n.verdict AS counts_verdict"
                " FROM tickets t, json_each(t.after_json) a"
                " LEFT JOIN tickets p ON p.id = a.value"
                " LEFT JOIN tickets n ON n.id = CASE WHEN p.state IS 'done' AND EXISTS"
                " (SELECT 1 FROM json_each(t.after_pass_json) w WHERE w.value = a.value)"
                " THEN " + _COUNTING.format(start="a.value") + " END"
                " WHERE t.state = ? AND " + _UNMET + " ORDER BY t.id, a.key",
                (ItemState.READY.value,),
            ).fetchall()
        found: dict[int, list[Unmet]] = {}
        for r in rows:
            other = r["counts"] is not None and r["counts"] != r["prereq"]
            found.setdefault(r["id"], []).append(
                Unmet(
                    int(r["prereq"]),
                    bool(r["must_pass"]),
                    r["counts_state"] if other else r["state"],
                    r["counts_verdict"] if other else r["verdict"],
                    int(r["counts"]) if other else None,
                )
            )
        return found

    # ----------------------------------------------------------------------------- notifications

    def should_notify(self, key: str, cooldown: timedelta, now: datetime) -> bool:
        """True if ``key`` was never sent, or its last send is at least ``cooldown`` before ``now``.

        Writes nothing: call :meth:`mark_notified` once the notice was delivered.
        """
        with self.read() as db:
            row = db.execute(
                "SELECT last_sent_at FROM notifications WHERE dedup_key = ?", (key,)
            ).fetchone()
        return row is None or now - datetime.fromisoformat(row["last_sent_at"]) >= cooldown

    def mark_notified(self, key: str, now: datetime) -> None:
        """Record that the notice ``key`` was sent at ``now``."""
        with self.transaction() as db:
            db.execute(
                "INSERT INTO notifications (dedup_key, last_sent_at, count) VALUES (?, ?, 1)"
                " ON CONFLICT (dedup_key) DO UPDATE"
                " SET last_sent_at = excluded.last_sent_at, count = count + 1",
                (key, _stamp(now)),
            )

    # ------------------------------------------------------------------------------- host tokens

    def add_host_token(self, host: str, prefix: str, hash: str, created_by: str) -> HostToken:
        """Store a new token of ``host``.

        Raises :class:`sqlite3.IntegrityError` if ``prefix`` is taken.
        """
        with self.transaction() as db:
            cursor = db.execute(
                "INSERT INTO host_tokens (host, prefix, hash, created_at, created_by)"
                " VALUES (?, ?, ?, ?, ?)",
                (host, prefix, hash, _stamp(self.clock()), created_by),
            )
            row = db.execute("SELECT * FROM host_tokens WHERE id = ?", (cursor.lastrowid,))
            return _host_token(row.fetchone())

    def find_host_token(self, prefix: str) -> HostToken | None:
        """The token with this prefix, revoked or not."""
        with self.read() as db:
            row = db.execute("SELECT * FROM host_tokens WHERE prefix = ?", (prefix,)).fetchone()
        return None if row is None else _host_token(row)

    def list_host_tokens(self) -> list[HostToken]:
        """Every token, revoked ones included, by host and creation."""
        with self.read() as db:
            rows = db.execute("SELECT * FROM host_tokens ORDER BY host, id").fetchall()
        return [_host_token(r) for r in rows]

    def revoke_host_tokens(
        self, *, host: str | None = None, prefix: str | None = None
    ) -> list[HostToken]:
        """Revoke the tokens of ``host``, or the one with ``prefix``, that are not revoked yet.

        Returns the tokens it revoked (none if nothing matched).
        """
        if (host is None) == (prefix is None):
            raise ValueError("give exactly one of host and prefix")
        select = (
            "SELECT id FROM host_tokens WHERE host = ? AND revoked_at IS NULL ORDER BY id"
            if host is not None
            else "SELECT id FROM host_tokens WHERE prefix = ? AND revoked_at IS NULL ORDER BY id"
        )
        now = _stamp(self.clock())
        with self.transaction() as db:
            ids = [r["id"] for r in db.execute(select, (host if host is not None else prefix,))]
            db.executemany(
                "UPDATE host_tokens SET revoked_at = ? WHERE id = ?", [(now, i) for i in ids]
            )
            rows = [
                db.execute("SELECT * FROM host_tokens WHERE id = ?", (i,)).fetchone() for i in ids
            ]
        return [_host_token(r) for r in rows]

    # ------------------------------------------------------------------------------ agent tokens

    def add_agent_token(
        self, name: str, prefix: str, hash: str, repos: Sequence[str], created_by: str
    ) -> AgentToken:
        """Store a new agent token. Raises :class:`sqlite3.IntegrityError` if ``prefix`` is taken,
        and :class:`StoreError` if a token with ``name`` is still valid."""
        with self.transaction() as db:
            taken = db.execute(
                "SELECT 1 FROM agent_tokens WHERE name = ? AND revoked_at IS NULL", (name,)
            ).fetchone()
            if taken is not None:
                raise StoreError(
                    f'an agent token named "{name}" is still valid; revoke it first with '
                    f"`torca mcp token revoke {name}`, or choose another name"
                )
            cursor = db.execute(
                "INSERT INTO agent_tokens (name, prefix, hash, repos_json, created_at, created_by)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (name, prefix, hash, json.dumps(list(repos)), _stamp(self.clock()), created_by),
            )
            row = db.execute("SELECT * FROM agent_tokens WHERE id = ?", (cursor.lastrowid,))
            return _agent_token(row.fetchone())

    def find_agent_token(self, prefix: str) -> AgentToken | None:
        """The agent token with this prefix, revoked or not."""
        with self.read() as db:
            row = db.execute("SELECT * FROM agent_tokens WHERE prefix = ?", (prefix,)).fetchone()
        return None if row is None else _agent_token(row)

    def list_agent_tokens(self) -> list[AgentToken]:
        """Every agent token, revoked ones included, by creation."""
        with self.read() as db:
            rows = db.execute("SELECT * FROM agent_tokens ORDER BY id").fetchall()
        return [_agent_token(r) for r in rows]

    def revoke_agent_tokens(
        self, *, name: str | None = None, prefix: str | None = None
    ) -> list[AgentToken]:
        """Revoke the valid agent token named ``name``, or the one with ``prefix``.

        Returns the tokens it revoked (none if nothing matched).
        """
        if (name is None) == (prefix is None):
            raise ValueError("give exactly one of name and prefix")
        select = (
            "SELECT id FROM agent_tokens WHERE name = ? AND revoked_at IS NULL ORDER BY id"
            if name is not None
            else "SELECT id FROM agent_tokens WHERE prefix = ? AND revoked_at IS NULL ORDER BY id"
        )
        now = _stamp(self.clock())
        with self.transaction() as db:
            ids = [r["id"] for r in db.execute(select, (name if name is not None else prefix,))]
            db.executemany(
                "UPDATE agent_tokens SET revoked_at = ? WHERE id = ?", [(now, i) for i in ids]
            )
            rows = [
                db.execute("SELECT * FROM agent_tokens WHERE id = ?", (i,)).fetchone() for i in ids
            ]
        return [_agent_token(r) for r in rows]

    # -------------------------------------------------------------------------------- run claims

    def claim_run(self, flow_run_id: str, host: str, keep: timedelta = RUN_CLAIM_KEEP) -> str:
        """Record that ``host`` took the flow run ``flow_run_id``, unless a host already did.

        Returns the host that holds the run: the first one recorded, never replaced. Claims older
        than ``keep`` are dropped on the way.
        """
        now = self.clock()
        with self.transaction() as db:
            db.execute("DELETE FROM run_claims WHERE claimed_at < ?", (_stamp(now - keep),))
            db.execute(
                "INSERT INTO run_claims (flow_run_id, host, claimed_at) VALUES (?, ?, ?)"
                " ON CONFLICT (flow_run_id) DO NOTHING",
                (flow_run_id, host, _stamp(now)),
            )
            row = db.execute(
                "SELECT host FROM run_claims WHERE flow_run_id = ?", (flow_run_id,)
            ).fetchone()
        return str(row["host"])

    def run_claim(self, flow_run_id: str) -> str | None:
        """The host that took the flow run ``flow_run_id``, as the gateway saw it."""
        with self.read() as db:
            row = db.execute(
                "SELECT host FROM run_claims WHERE flow_run_id = ?", (flow_run_id,)
            ).fetchone()
        return None if row is None else str(row["host"])

    def job_project(self, job_key: str) -> str | None:
        """The project the Bridge recorded when it claimed the item for ``job_key``."""
        with self.read() as db:
            rows = db.execute(
                "SELECT data_json FROM events WHERE job_key = ? AND type = 'item.claimed'"
                " ORDER BY id DESC",
                (job_key,),
            ).fetchall()
        for row in rows:
            with contextlib.suppress(ValueError, TypeError):
                project = json.loads(row["data_json"]).get("project")
                if isinstance(project, str) and project:
                    return project
        return None

    def job_finished(self, job_key: str) -> bool:
        """True once the Bridge recorded the report of ``job_key`` (``job.finished``)."""
        with self.read() as db:
            row = db.execute(
                "SELECT 1 FROM events WHERE job_key = ? AND type = 'job.finished' LIMIT 1",
                (job_key,),
            ).fetchone()
        return row is not None

    def touch_host_token(self, token_id: int, now: datetime, interval: timedelta) -> bool:
        """Set ``last_used_at`` to ``now`` unless it is already later than ``now - interval``.

        Returns True if it wrote.
        """
        return self._touch_token("host_tokens", token_id, now, interval)

    def touch_agent_token(self, token_id: int, now: datetime, interval: timedelta) -> bool:
        """:meth:`touch_host_token` for an agent token."""
        return self._touch_token("agent_tokens", token_id, now, interval)

    def _touch_token(self, table: str, token_id: int, now: datetime, interval: timedelta) -> bool:
        with self.transaction() as db:
            cursor = db.execute(
                f"UPDATE {table} SET last_used_at = ?"  # noqa: S608 - a fixed table name
                " WHERE id = ? AND (last_used_at IS NULL OR last_used_at <= ?)",
                (_stamp(now), token_id, _stamp(now - interval)),
            )
            return cursor.rowcount > 0
