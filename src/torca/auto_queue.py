"""A queue with a generated name for tickets that asked for one, or that name none (QUEUE-NAME).

* ``queue: new`` (:data:`torca.queue_spec.NEW`) asks for a new queue; all the tickets of one call
  that say it share one queue (:class:`NewQueue`).
* A story file whose new tickets name no queue gets one new queue for them, as if they had said
  ``new`` (:func:`implicit`): two or more of them, and not for a repository that a person gave a
  queue. When tickets of the file exist already and all sit in one queue that a hand-over made,
  the new ones join that queue instead.

The queue is made by :func:`torca.queue_store.hand_over_in` in the transaction of the tickets, so a
refused file leaves none. Nothing is written here and :mod:`torca.queue_store` is not changed.
"""

import random
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from torca import queue_store
from torca import queues as rules
from torca.config.schema import TorcaConfig
from torca.queue_spec import QueueSpec
from torca.store import Ticket

__all__ = ["Entry", "NewQueue", "Placement", "implicit", "specs_problem"]

#: Tickets a file needs without a queue before they get a new one together.
MIN_TICKETS = 2


def specs_problem(specs: Sequence[QueueSpec]) -> str | None:
    """Why the ``new`` specs of one call cannot share a queue (they give different details), or
    ``None``. The details of the first spec that gives any count."""
    first: dict[str, str | int | list[str] | None] | None = None
    for spec in specs:
        if not spec.is_new or not (details := spec.details()):
            continue
        if first is None:
            first = details
        elif details != first:
            return (
                "queue new: the tickets of one call share one new queue, but give different "
                "details for it; give them once, or the same each time"
            )
    return None


class NewQueue:
    """The one new queue of a call: its name is drawn when the first ticket needs it.

    ``specs`` are all the ``new`` specs the call is known to hold (a story file); lines that
    arrive one by one pass none. :meth:`confirm` is called once the transaction that used the
    drawn name has committed: a rolled-back line forgets the name, a committed one keeps it for the
    next ticket.
    """

    def __init__(self, rng: random.Random | None = None, specs: Sequence[QueueSpec] = ()) -> None:
        self._rng = rng or random.SystemRandom()
        self._model: QueueSpec | None = None
        self._name: str | None = None
        self._pending: str | None = None
        self._before: tuple[QueueSpec | None] | None = None  # the model before an open attempt
        for spec in specs:
            if spec.is_new:
                self._offer(spec)

    def _offer(self, spec: QueueSpec) -> None:
        """Remember the spec whose details count: the first one that gives any."""
        if self._model is None or (
            not self._model.details() and spec.details() and self._name is None
        ):
            self._model = spec

    @property
    def name(self) -> str | None:
        """The name of the queue, once a ticket was put in it and committed."""
        return self._name

    def resolve(self, db: sqlite3.Connection, spec: QueueSpec, now: datetime) -> QueueSpec:
        """``spec`` (``new``) as a spec with a name no queue holds, for
        :func:`torca.queue_store.hand_over_in`. Raises :class:`~torca.queue_store.QueueConflict`
        when its details differ from those of the first ticket that gave any."""
        if self._before is None:
            self._before = (self._model,)
        self._offer(spec)
        assert self._model is not None  # noqa: S101 - just offered
        if (why := specs_problem([self._model, spec])) is not None:
            raise queue_store.QueueConflict(why)
        if self._name is not None and (given := spec.details()) != self._model.details() and given:
            # The queue of the call is made already: details given now cannot be applied.
            raise queue_store.QueueConflict(
                "queue new: the tickets of one call share one new queue, but give different "
                "details for it; give them once, or the same each time"
            )
        name = self._name or self._pending
        if name is None:
            name = self._pending = rules.generate_name(queue_store._taken(db, now), self._rng)
        return self._model.model_copy(update={"name": name})

    def confirm(self) -> None:
        """The transaction that used the drawn name committed."""
        if self._pending is not None:
            self._name, self._pending = self._pending, None
        self._before = None

    def forget(self) -> None:
        """The transaction that used the drawn name rolled back: forget the name (the next ticket
        draws again, and checks the new name against the queues that exist then) and the details
        that came from the failed ticket."""
        self._pending = None
        if self._before is not None and self._name is None:
            (self._model,) = self._before
        self._before = None


@dataclass(frozen=True, slots=True)
class Entry:
    """A ticket of a story file as :func:`implicit` needs it."""

    ref: str
    project: str
    #: The ticket or the file named a queue (``new`` too).
    named: bool
    #: The ticket of the store when its ``external_ref`` exists: it is not added.
    existing: Ticket | None = None


@dataclass(frozen=True, slots=True)
class Placement:
    """Where the tickets that name no queue go.

    ``refs`` are those tickets; ``queue`` is the name of the queue they join, or ``None`` for a new
    queue with a generated name.
    """

    refs: tuple[str, ...] = ()
    queue: str | None = None

    @property
    def makes_queue(self) -> bool:
        return bool(self.refs) and self.queue is None


def implicit(
    db: sqlite3.Connection, config: TorcaConfig, entries: Sequence[Entry], now: datetime
) -> Placement:
    """The tickets of a story file without a queue that go to a queue of the file, and which.
    Reads only."""
    unnamed = [e for e in entries if e.existing is None and not e.named]
    # A repository a person gave a queue goes there as before: that is their choice.
    free = tuple(
        e.ref for e in unnamed if queue_store.stored_project_queue_in(db, e.project) is None
    )
    if not free:
        return Placement()
    joined = _handover_queue(db, config, [e.existing for e in entries if e.existing], now)
    if joined is not None:
        return Placement(free, joined)
    if len(unnamed) >= MIN_TICKETS:
        return Placement(free)
    return Placement()


def _handover_queue(
    db: sqlite3.Connection, config: TorcaConfig, tickets: Sequence[Ticket], now: datetime
) -> str | None:
    """The name of the queue that holds all of ``tickets``, when one hand-over made it."""
    names = {queue_store.queue_name_of_in(db, ticket, config) for ticket in tickets}
    if len(names) != 1 or None in names:
        return None
    (name,) = names
    assert name is not None  # noqa: S101 - checked above
    try:
        queue, _ = queue_store._find(db, name, now)
    except queue_store.QueueNotFound:
        return None
    return queue.name if queue.origin == queue_store.HANDOVER else None
