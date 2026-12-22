"""Why each ready ticket waits, as the last real intake pass found it (``docs/queues.md``).

``wait_reasons`` has one row per ticket that waited at the end of that pass: the reason's code,
its arguments (JSON), the text people read, and ``since``, the moment this code with these
arguments began. The intake pass replaces the rows as a whole. ``wait_pass`` has one row: the
time of that pass. A store from before has neither, so no ticket shows a reason until the first
pass after the upgrade.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE wait_reasons ("
    " ticket_id INTEGER PRIMARY KEY,"
    " code TEXT NOT NULL,"
    " args_json TEXT NOT NULL,"
    " text TEXT NOT NULL,"
    " since TEXT NOT NULL)",
    "CREATE TABLE wait_pass (id INTEGER PRIMARY KEY CHECK (id = 1), at TEXT NOT NULL)",
)
