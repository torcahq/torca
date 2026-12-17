"""Tickets, their history, lifecycle events and notification dedup."""

STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project TEXT NOT NULL,
            repo TEXT,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            labels_json TEXT NOT NULL,
            priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 100),
            state TEXT NOT NULL,
            runs INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            infra_failures INTEGER NOT NULL DEFAULT 0,
            claim_id TEXT,
            external_ref TEXT UNIQUE,
            start_ref TEXT,
            push_to TEXT,
            branch TEXT,
            pr_url TEXT,
            cost_usd REAL,
            created_by TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )""",
    """CREATE TABLE ticket_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticket_id INTEGER NOT NULL REFERENCES tickets (id),
            ts TEXT NOT NULL,
            kind TEXT NOT NULL CHECK (
                kind IN ('comment', 'claim', 'release', 'state', 'link', 'reset', 'flag')
            ),
            body TEXT NOT NULL,
            dedup_key TEXT UNIQUE,
            data_json TEXT NOT NULL
        )""",
    """CREATE TABLE events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            type TEXT NOT NULL,
            job_key TEXT,
            ticket_id INTEGER,
            dedup_key TEXT UNIQUE,
            data_json TEXT NOT NULL
        )""",
    """CREATE TABLE notifications (
            dedup_key TEXT PRIMARY KEY,
            last_sent_at TEXT NOT NULL,
            count INTEGER NOT NULL
        )""",
)
