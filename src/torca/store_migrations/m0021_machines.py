"""Which machines a ticket queue may use, and the labels of hosts (QUEUES-MACHINES,
``docs/ticket-queues.md``).

``queues.machines`` is ``NULL`` (any machine, as before) or the JSON list of selectors
``host:<name>`` / ``label:<label>``. ``host_labels`` has one row per label a person set on a host;
a label of a host that is offline or was forgotten is kept. ``host_events`` has one row per change
of a host's labels, with the old and the new list.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE queues ADD COLUMN machines TEXT",
    "CREATE TABLE host_labels ("
    " host TEXT NOT NULL,"
    " label TEXT NOT NULL,"
    " set_by TEXT NOT NULL,"
    " set_at TEXT NOT NULL,"
    " PRIMARY KEY (host, label))",
    "CREATE TABLE host_events ("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " host TEXT NOT NULL,"
    " ts TEXT NOT NULL,"
    " actor TEXT NOT NULL,"
    " what TEXT NOT NULL,"
    " old_json TEXT NOT NULL,"
    " new_json TEXT NOT NULL)",
    "CREATE INDEX host_events_host ON host_events (host, id)",
)
