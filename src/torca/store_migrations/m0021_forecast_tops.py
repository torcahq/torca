"""The first three places of past forecasts (QUEUES-NOTICE), so ``torca plan --check`` can tell
how often they really started in that order.

``forecast_slots`` holds the newest forecast only. A row here is written by a pass whose first
three places differ from those of the row before; rows older than 7 days, and all but the newest
2000, are deleted as rows are added. The table only grows while the forecast changes.
"""

STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE forecast_tops (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            at TEXT NOT NULL,
            first INTEGER NOT NULL,
            second INTEGER,
            third INTEGER
        )""",
    "CREATE INDEX forecast_tops_at ON forecast_tops (at)",
)
