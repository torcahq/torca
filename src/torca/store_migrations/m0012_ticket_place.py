"""Who set a ticket's priority and when, and its place among tickets of the same priority.

``torca ticket set`` and ``torca ticket move`` write them (``docs/queues.md``). A ticket from
before has neither ``priority_set_by`` nor ``priority_set_at``, and ``place`` 0 for all keeps the
order it had: priority, then age, then id.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN priority_set_by TEXT",
    "ALTER TABLE tickets ADD COLUMN priority_set_at TEXT",
    "ALTER TABLE tickets ADD COLUMN place INTEGER NOT NULL DEFAULT 0",
)
