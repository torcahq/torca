"""Ticket prerequisites and per-ticket overrides."""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN after_json TEXT NOT NULL DEFAULT '[]'",
    "ALTER TABLE tickets ADD COLUMN overrides_json TEXT NOT NULL DEFAULT '{}'",
)
