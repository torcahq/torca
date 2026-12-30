"""A queue remembers how it was made and when it was closed (LEAN-QUEUE-CLOSE,
``docs/ticket-queues.md``).

``queues.origin`` is ``person`` (``torca queue add``, the web request, a configured route, and every
queue that exists at this migration) or ``handover`` (a queue a new ticket named and made). Only a
queue made by a hand-over closes by itself. ``queues.closed_at`` is ``NULL`` for an open queue and
the time it was closed otherwise; a closed queue keeps its row, settings, history and name.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE queues ADD COLUMN origin TEXT NOT NULL DEFAULT 'person'",
    "ALTER TABLE queues ADD COLUMN closed_at TEXT",
)
