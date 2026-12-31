"""Tags of a queue (QUEUE-TAGS): a JSON list of at most 10 sorted labels in ``queues.tags``.

Every queue that exists has no tags (``'[]'``). Tags say what a queue is about and decide nothing:
the planner, the forecast, budgets and closing do not read them.
"""

STATEMENTS: tuple[str, ...] = ("ALTER TABLE queues ADD COLUMN tags TEXT NOT NULL DEFAULT '[]'",)
