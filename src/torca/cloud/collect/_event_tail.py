"""Reading the ``events`` of the store from where the last pass stopped (PERF-CONNECTOR-EVENTS).

A collector lives as long as the connector, so it can keep what it needs from the events and read
only the new ones. Event ids are given in commit order (writers use ``BEGIN IMMEDIATE``): nothing
appears later below a seen id. The tail starts again from zero, like the connector does for its
own marks (``ConnectorLoop._store_has_marks``), when the store is another one (another epoch or
path) or was restored from a backup: the event with the last seen id is gone or is no longer the
same event (time and type).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from torca.store import Event, Store

__all__ = ["PAGE", "EventTail"]

PAGE = 500
"""Events read per call."""


@dataclass(frozen=True, slots=True)
class _Mark:
    id: int
    ts: datetime
    type: str


class EventTail:
    """Where a collector stopped reading ``events``, and the check that it may go on from there."""

    def __init__(self, *, page: int | None = None) -> None:
        self._page = page
        self._source: tuple[str, str] | None = None
        self._mark: _Mark | None = None

    @property
    def page(self) -> int:
        return self._page or PAGE

    def forget(self) -> None:
        """Read from zero next time."""
        self._source = None
        self._mark = None

    def read(
        self,
        store: Store,
        epoch: str,
        *,
        take: Callable[[Event], None],
        reset: Callable[[], None],
    ) -> None:
        """Pass every event not yet taken to ``take``, oldest first.

        ``reset`` is called first when what was taken before no longer holds (another or a
        restored store): the caller drops its kept state and every event is taken again. The mark
        moves only after a whole page was taken; a pass that fails part way (reading or taking)
        starts again from zero next time, so no event is lost or taken twice.
        """
        source = (epoch, str(store.path.resolve()))
        if source != self._source:
            self.forget()
        try:
            self._read(store, source, take, reset)
        except BaseException:
            self.forget()  # what the caller kept may hold part of a page
            raise

    def _read(
        self,
        store: Store,
        source: tuple[str, str],
        take: Callable[[Event], None],
        reset: Callable[[], None],
    ) -> None:
        mark = self._mark
        if mark is None:
            reset()
            self._source = source
            rows = store.events_after(0, self.page)
            got = len(rows)
        else:
            # one call both checks the last seen event and reads what came after it
            rows = store.events_after(mark.id - 1, self.page)
            first = rows[0] if rows else None
            if first is None or (first.id, first.ts, first.type) != (mark.id, mark.ts, mark.type):
                self.forget()
                return self._read(store, source, take, reset)
            got, rows = len(rows), rows[1:]
        while True:
            for event in rows:
                take(event)
            if rows:
                last = rows[-1]
                self._mark = _Mark(last.id, last.ts, last.type)
            if got < self.page or self._mark is None:
                return None
            rows = store.events_after(self._mark.id, self.page)
            got = len(rows)
