"""Indexes for listing tickets and reading their history."""

STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX tickets_state ON tickets (state, priority)",
    "CREATE INDEX tickets_updated_at ON tickets (updated_at)",
    "CREATE INDEX ticket_events_ticket ON ticket_events (ticket_id, kind)",
)
