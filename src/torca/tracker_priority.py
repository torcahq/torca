"""The tracker's priority word and torca's priority (QUEUES-TRACKER-PRIORITY).

See docs/ticket-queues.md.

A tracker's priority says how much the work matters; torca's says when it gets a machine. A ticket
keeps the tracker's word as given in ``tracker_priority``; while nobody set its torca priority by
hand (``follows_tracker``), that priority is what the project's ``tracker_priorities`` gives.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from torca.model import ItemState

if TYPE_CHECKING:
    from torca.config.schema import TorcaConfig
    from torca.store import Store, Ticket

__all__ = ["TRACKER_DEFAULT", "follow_map", "tracker_value"]


#: What a tracker priority word gives when the project's ``tracker_priorities`` lacks it.
TRACKER_DEFAULT = 50


def tracker_value(config: TorcaConfig, project: str, word: str) -> int:
    """torca's priority for the tracker's ``word`` in ``project``: its ``tracker_priorities``
    value (the word matched ignoring case and surrounding spaces), else :data:`TRACKER_DEFAULT`.

    Never Urgent: the value is cut to one below ``[intake] urgent_priority`` (0 at the least),
    so only a person makes a ticket urgent.
    """
    proj = config.projects.get(project)
    table = proj.tracker_priorities if proj is not None else {}
    wanted = word.strip().casefold()
    value = next((v for k, v in table.items() if k.strip().casefold() == wanted), TRACKER_DEFAULT)
    return min(value, max(0, config.intake.urgent_priority - 1))


def follow_map(store: Store, config: TorcaConfig) -> list[int]:
    """Give every ``held`` or ``ready`` ticket that follows its tracker the priority the
    configuration gives now, so a changed ``tracker_priorities`` or a lowered ``[intake]
    urgent_priority`` never leaves one at Urgent. Returns the ids changed; each gets one event.

    Called by the intake pass. Tickets that do not follow a tracker are never read, and the
    store's write lock is taken only when some ticket's priority is to change: the tickets are
    first read without it, then each one that differs is read again inside the transaction.
    """
    with store.read() as db:
        stale = [t.id for t in store.following(db) if _differs(config, t)]
    if not stale:
        return []
    changed: list[int] = []
    with store.transaction() as db:
        for ticket_id in stale:
            ticket = store.find_ticket(db, ticket_id)
            if ticket is None or not _following(ticket) or not _differs(config, ticket):
                continue
            assert ticket.tracker_priority is not None  # noqa: S101 - stored with it
            number = tracker_value(config, ticket.project, ticket.tracker_priority)
            store.set_tracker_priority(db, ticket.id, ticket.tracker_priority, number)
            body = (
                f"priority {ticket.priority} -> {number}: the configuration now gives "
                f"{number} for the tracker's {ticket.tracker_priority!r}"
            )
            data = {
                "change": "tracker_map",
                "by": "config",
                "tracker_priority": ticket.tracker_priority,
                "old_priority": ticket.priority,
                "new_priority": number,
            }
            store.record(db, ticket.id, "comment", body=body, data=data)
            changed.append(ticket.id)
    return changed


def _following(ticket: Ticket) -> bool:
    """Still ``held`` or ``ready`` and following its tracker (as :meth:`Store.following`)."""
    return ticket.follows_tracker and ticket.state in (ItemState.HELD, ItemState.READY)


def _differs(config: TorcaConfig, ticket: Ticket) -> bool:
    if ticket.tracker_priority is None:
        return False
    return tracker_value(config, ticket.project, ticket.tracker_priority) != ticket.priority
