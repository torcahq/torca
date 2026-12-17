"""Per-host gateway tokens (SPEC §10.1, R9): only a prefix and a salted hash are stored."""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE host_tokens ("
    " id INTEGER PRIMARY KEY,"
    " host TEXT NOT NULL,"
    " prefix TEXT NOT NULL UNIQUE,"
    " hash TEXT NOT NULL,"
    " created_at TEXT,"
    " created_by TEXT,"
    " last_used_at TEXT,"
    " revoked_at TEXT)",
    "CREATE INDEX host_tokens_host ON host_tokens (host)",
)
