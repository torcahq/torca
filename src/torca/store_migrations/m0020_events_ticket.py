"""An index for the lifecycle events of one ticket (PERF-TICKET-EVENTS).

``Store.list_events(ticket_id)`` reads ``WHERE ticket_id = ? ORDER BY id``; without the index
SQLite scans every event. The ``id`` in the index gives the order without a sort.
"""

STATEMENTS: tuple[str, ...] = ("CREATE INDEX events_ticket ON events (ticket_id, id)",)
