"""What a ticket delivers (REPORT-STORE): a change, a report or a review.

Every ticket that exists delivers a ``change``, with no verdict and nothing in ``after_pass``.
``after_pass`` lists prerequisites that must also pass; each is in ``after_json`` too, so readers
that only know ``after`` keep waiting for ``done``. ``ticket_reports`` holds what the jobs of a
ticket reported, one row per job. ``ticket_events`` is left alone: its ``kind`` has a CHECK list.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN delivers TEXT NOT NULL DEFAULT 'change'",
    "ALTER TABLE tickets ADD COLUMN from_ref TEXT",
    "ALTER TABLE tickets ADD COLUMN verdict TEXT",
    "ALTER TABLE tickets ADD COLUMN after_pass_json TEXT NOT NULL DEFAULT '[]'",
    """CREATE TABLE ticket_reports (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ticket_id INTEGER NOT NULL REFERENCES tickets (id),
        job_key TEXT NOT NULL UNIQUE,
        run INTEGER NOT NULL,
        at TEXT NOT NULL,
        commit_sha TEXT,
        from_ref TEXT,
        verdict TEXT,
        truncated INTEGER NOT NULL DEFAULT 0,
        text TEXT NOT NULL
    )""",
)
