"""One rule chooses what starts: ticket queues, without a project level (LEAN-ONE-RULE,
``docs/ticket-queues.md``).

``queue_upgrade`` has one row. ``in_use`` says whether the fair share over projects (the rule before
queues) was still in use at this migration: ``1`` when no person had made a queue or changed a
queue's priority, weight or limit (a ``queue_events`` row of another actor than ``torca:config``
that is an ``add``, or a ``set`` that has one of those settings), else ``0``. A new store (no
queue and no ticket yet) has nothing to keep in order: ``0``. It is worked out here, in SQL,
because later changes would hide it. ``done_at`` is ``NULL`` until
:func:`torca.queue_store.fold_projects` has made one queue per project (``in_use`` ``1``) or only
marked the step done (``0``): it needs the configuration, which a migration cannot read.

A project's stored ``weight`` and ``max_running`` stay in ``project_settings``, unused.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE queue_upgrade ("
    " id INTEGER PRIMARY KEY CHECK (id = 1),"
    " in_use INTEGER NOT NULL CHECK (in_use IN (0, 1)),"
    " done_at TEXT)",
    "INSERT INTO queue_upgrade (id, in_use) SELECT 1, (EXISTS (SELECT 1 FROM queues)"
    " OR EXISTS (SELECT 1 FROM tickets)) AND NOT EXISTS ("
    " SELECT 1 FROM queue_events WHERE actor != 'torca:config' AND ("
    "  what = 'add' OR (what = 'set' AND EXISTS ("
    "   SELECT 1 FROM json_each(queue_events.new_json)"
    "   WHERE key IN ('priority', 'weight', 'max_running')))))",
)
