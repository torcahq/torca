"""Events: rows of ``events`` and ``ticket_events`` reduced to what may leave (SPEC-R3-UI §4.3).

Events are not a record kind, so there is no collector here. The connector reads event rows from
the store in pages (R3-ONE-RUN) and passes them through :func:`event_rows` before sending.
A known type keeps its allow-listed ``data`` fields; an unknown type is reduced to type, time and
ids. Ids are the event's own id, ``ticket_id`` and ``job_key``.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable

from torca.cloud.allowlist import reduce_event_row
from torca.cloud.collect._projects import shown_actor
from torca.contracts.cloud.base import EventRow
from torca.merger_model import EVENT_PREFIX
from torca.merger_store import BY_PERSON
from torca.store import Event, TicketEvent

__all__ = ["event_row", "event_rows"]


def event_row(event: Event | TicketEvent, shared: Collection[str]) -> EventRow:
    """One stored event as the row to send."""
    if isinstance(event, TicketEvent):
        row = EventRow(
            table="ticket_events",
            id=event.id,
            time=event.ts,
            type=event.kind,
            ticket_id=event.ticket_id,
            data={**event.data, "body": event.body} if event.body else dict(event.data),
        )
    else:
        row = EventRow(
            table="events",
            id=event.id,
            time=event.ts,
            type=event.type,
            ticket_id=event.ticket_id,
            job_key=event.job_key,
            data=_merger_by(event.type, dict(event.data)),
        )
    return reduce_event_row(row, shared)


def _merger_by(type_: str, data: dict[str, object]) -> dict[str, object]:
    """A merger event's ``by`` as the service may see it: ``cloud:<member>``, ``person`` (merged
    on the forge) or ``cli``; the local user and host name of a change made at the Bridge stay."""
    by = data.get("by")
    if type_.startswith(EVENT_PREFIX) and isinstance(by, str) and by != BY_PERSON:
        data["by"] = shown_actor(by)
    return data


def event_rows(events: Iterable[Event | TicketEvent], shared: Collection[str]) -> list[EventRow]:
    """Several stored events as rows to send, in the order given."""
    return [event_row(e, shared) for e in events]
