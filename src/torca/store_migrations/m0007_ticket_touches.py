"""The files a ticket says it will change (``touches``); NULL when it names none."""

STATEMENTS: tuple[str, ...] = ("ALTER TABLE tickets ADD COLUMN touches_json TEXT",)
