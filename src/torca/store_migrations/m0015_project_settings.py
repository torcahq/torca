"""A project's share (``weight``) and limit (``max_running``) set by a person
(``docs/ticket-queues.md``, QUEUES-PROJECT-SET).

``project_settings`` has one row per project and setting a person set; no row means the value of
``torca.toml`` is in effect. ``value`` ``NULL`` is "no limit" (``max_running`` only), which wins
over a limit in the file. A row of a project that left the config is kept, unused.
``project_events`` has one row per change, with the old and the new stored values.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE project_settings ("
    " project TEXT NOT NULL,"
    " name TEXT NOT NULL CHECK (name IN ('weight', 'max_running')),"
    " value INTEGER CHECK (value IS NULL OR value >= 1),"
    " set_by TEXT NOT NULL,"
    " set_at TEXT NOT NULL,"
    " CHECK (name = 'max_running' OR value IS NOT NULL),"
    " PRIMARY KEY (project, name))",
    "CREATE TABLE project_events ("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " project TEXT NOT NULL,"
    " ts TEXT NOT NULL,"
    " actor TEXT NOT NULL,"
    " what TEXT NOT NULL,"
    " old_json TEXT NOT NULL,"
    " new_json TEXT NOT NULL)",
    "CREATE INDEX project_events_project ON project_events (project, id)",
)
