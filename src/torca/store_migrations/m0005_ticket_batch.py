"""The batch a ticket was added in (``torca ticket add --from``)."""

STATEMENTS: tuple[str, ...] = ("ALTER TABLE tickets ADD COLUMN batch TEXT",)
