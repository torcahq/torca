"""A ``ready`` ticket gets a first row in ``events`` when it is added (MCP-CHANGES).

A ``held`` ticket always had a ``state`` row in ``ticket_events`` with no ``from``; a ``ready`` one
had none, so ``changes_since`` could not tell that it was added. The trigger writes a
``ticket.added`` row in ``events`` for a ``ready`` ticket as it is inserted, stamped with its
``created_at``. No code that adds tickets changes and no clock is read; a ticket's own history
(``ticket_events``) stays as it was. Tickets added before this migration get no row.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TRIGGER tickets_added_event AFTER INSERT ON tickets WHEN NEW.state = 'ready'"
    " BEGIN"
    " INSERT INTO events (ts, type, job_key, ticket_id, dedup_key, data_json)"
    " VALUES (NEW.created_at, 'ticket.added', NULL, NEW.id, NULL, '{\"to\": \"ready\"}');"
    " END",
)
