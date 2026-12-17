"""Last-seen usage of each runner account's quota windows."""

STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE quota_windows (
            account TEXT NOT NULL,
            window TEXT NOT NULL,
            utilization REAL NOT NULL,
            resets_at TEXT,
            seen_at TEXT NOT NULL,
            PRIMARY KEY (account, window)
        )""",
)
