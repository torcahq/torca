"""Pull requests that change held paths wait for a person (``docs/merger.md``, MERGER-HOLD-PATHS).

``merger_entries``: ``detail`` says more about the reason (the held files);
``paths_released_sha``, ``_by`` and ``_at``: the head commit a person let merge despite its held
paths, who and when. ``merger_pull_files``: the changed files of a pull request's head as the
forge listed them, read once per head and base (``paths_json`` NULL: they could not be read).
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE merger_entries ADD COLUMN detail TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE merger_entries ADD COLUMN paths_released_sha TEXT",
    "ALTER TABLE merger_entries ADD COLUMN paths_released_by TEXT",
    "ALTER TABLE merger_entries ADD COLUMN paths_released_at TEXT",
    "CREATE TABLE merger_pull_files ("
    " project TEXT NOT NULL,"
    " pr_number INTEGER NOT NULL,"
    " head_sha TEXT NOT NULL,"
    " base TEXT NOT NULL,"
    " paths_json TEXT,"
    " complete INTEGER NOT NULL DEFAULT 0,"
    " read_at TEXT NOT NULL,"
    " PRIMARY KEY (project, pr_number))",
)
