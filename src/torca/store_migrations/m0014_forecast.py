"""What starts next, and where, as the last real intake pass forecast it (``docs/queues.md``).

``forecast_slots`` has one row per ready ticket the forecast placed: its position in the line, the
host it will likely run on, its wave and the seconds from the pass to its expected start (``NULL``
without enough run history). ``forecast_pass`` has one row: the time of the pass, the horizon and
look-ahead it used, how many tickets it placed, whether the list was cut, whether the forecast is
old (it failed at a later pass), and the record the cloud connector sends (``cloud_json``), kept
from the last pass whose picture changed. ``events_type`` lets the pass read the latest finished
runs without scanning every event.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE forecast_slots ("
    " ticket_id INTEGER PRIMARY KEY,"
    " position INTEGER NOT NULL,"
    " likely_host TEXT,"
    " wave INTEGER NOT NULL,"
    " eta_s REAL)",
    "CREATE TABLE forecast_pass ("
    " id INTEGER PRIMARY KEY CHECK (id = 1),"
    " at TEXT NOT NULL,"
    " horizon_s REAL NOT NULL,"
    " lookahead INTEGER NOT NULL,"
    " placed INTEGER NOT NULL,"
    " cut INTEGER NOT NULL,"
    " old INTEGER NOT NULL DEFAULT 0,"
    " cloud_json TEXT)",
    "CREATE INDEX events_type ON events (type, id)",
)
