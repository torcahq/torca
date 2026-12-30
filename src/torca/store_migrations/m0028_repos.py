"""Repositories in the store (LEAN-REPOS-DB, ``docs/configuration.md``).

``repos`` has one row per repository profile: its name (the key tickets, queues, pauses and runs
already use), the address without credentials, a normalised ``address_key`` to compare addresses,
route, base branch and publisher (``NULL`` route and base mean "not set": the default applies), the
other settings of a profile as JSON, who made it, when, and how (``file``, ``ticket``, ``cli``).
Rows made by a person or a ticket are unique by address; rows copied from the file are not, as
two profiles may name one repository (``torca repo fold``). ``access_checked_at`` is set once the
publisher has reached the repository. ``repo_events`` has one row per change, with the old and new
values; ``repo_import`` is one row once the file's profiles were copied (the import runs once).
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE repos ("
    " name TEXT PRIMARY KEY,"
    " address TEXT NOT NULL,"
    " address_key TEXT NOT NULL,"
    " route TEXT,"
    " base_branch TEXT,"
    " publisher TEXT NOT NULL,"
    " settings_json TEXT NOT NULL DEFAULT '{}',"
    " how TEXT NOT NULL CHECK (how IN ('file', 'ticket', 'cli')),"
    " created_by TEXT NOT NULL,"
    " created_at TEXT NOT NULL,"
    " updated_by TEXT,"
    " updated_at TEXT,"
    " default_branch TEXT,"
    " access_checked_at TEXT)",
    "CREATE INDEX repos_address ON repos (address_key)",
    "CREATE UNIQUE INDEX repos_address_made ON repos (address_key) WHERE how != 'file'",
    "CREATE TABLE repo_events ("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " name TEXT NOT NULL,"
    " ts TEXT NOT NULL,"
    " actor TEXT NOT NULL,"
    " what TEXT NOT NULL,"
    " old_json TEXT NOT NULL,"
    " new_json TEXT NOT NULL)",
    "CREATE INDEX repo_events_name ON repo_events (name, id)",
    "CREATE TABLE repo_import (id INTEGER PRIMARY KEY CHECK (id = 1), done_at TEXT NOT NULL)",
)
