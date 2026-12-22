"""Ticket queues that people make, name and change (``docs/ticket-queues.md``, QUEUES-STORE).

A queue row is never removed: a deleted queue keeps its row (``deleted_at``), so an id is never
used twice. Live names are unique; the rules about old and deleted names are in
:mod:`torca.queue_store`. At most one row is the default queue.

The queues made from the configured routes are added by
:func:`torca.queue_store.ensure_route_queues` when the Bridge reads its config: a migration
cannot read it.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE queues ("
    " id TEXT PRIMARY KEY,"
    " name TEXT NOT NULL,"
    " priority TEXT NOT NULL DEFAULT 'normal' CHECK (priority IN ('high', 'normal', 'low')),"
    " weight INTEGER NOT NULL DEFAULT 1 CHECK (weight >= 1),"
    " max_running INTEGER CHECK (max_running IS NULL OR max_running >= 0),"
    " route TEXT,"
    " is_default INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),"
    " created_at TEXT NOT NULL,"
    " created_by TEXT NOT NULL,"
    " changed_at TEXT NOT NULL,"
    " changed_by TEXT NOT NULL,"
    " deleted_at TEXT,"
    " deleted_by TEXT)",
    "CREATE UNIQUE INDEX queues_live_name ON queues (name) WHERE deleted_at IS NULL",
    "CREATE UNIQUE INDEX queues_one_default ON queues (is_default) WHERE is_default = 1",
    "CREATE INDEX queues_route ON queues (route)",
    "CREATE TABLE queue_aliases ("
    " name TEXT PRIMARY KEY,"
    " queue_id TEXT NOT NULL REFERENCES queues (id),"
    " until TEXT NOT NULL)",
    "CREATE TABLE project_queues ("
    " project TEXT PRIMARY KEY,"
    " queue_id TEXT NOT NULL REFERENCES queues (id))",
    "CREATE TABLE ticket_queues ("
    " ticket_id INTEGER PRIMARY KEY REFERENCES tickets (id),"
    " queue_id TEXT NOT NULL REFERENCES queues (id))",
    "CREATE TABLE queue_events ("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " queue_id TEXT NOT NULL REFERENCES queues (id),"
    " ts TEXT NOT NULL,"
    " actor TEXT NOT NULL,"
    " what TEXT NOT NULL,"
    " old_json TEXT NOT NULL,"
    " new_json TEXT NOT NULL)",
    "CREATE INDEX queue_events_queue ON queue_events (queue_id, id)",
)
