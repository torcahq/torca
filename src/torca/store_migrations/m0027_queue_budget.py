"""Budget windows per queue (LEAN-QUEUE-CONTROLS, ``docs/ticket-queues.md``, ``docs/budgets.md``).

A queue holds at most ``budget_day_jobs`` / ``budget_month_jobs`` finished jobs and
``budget_day_usd`` / ``budget_month_usd`` dollars per window; ``NULL`` is no cap, so every queue
that exists keeps running as it did. ``queue_upgrade.budget_done_at`` marks the one-time step that
copies a project's configured windows to the queue made for it
(:func:`torca.queue_store.fold_budgets`): it needs the configuration, which a migration cannot
read; it is ``NULL`` until that step has run.

``tickets.place`` is not converted here. The line of a queue is ordered by the key of
LEAN-ONE-RULE (priority, ``place``, age, id) across all of its projects, the same key the planner
used the pass before, so the stored places already give every queue the order it had; the move of
a ticket renumbers the places of one queue's line only.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE queues ADD COLUMN budget_day_usd REAL",
    "ALTER TABLE queues ADD COLUMN budget_day_jobs INTEGER",
    "ALTER TABLE queues ADD COLUMN budget_month_usd REAL",
    "ALTER TABLE queues ADD COLUMN budget_month_jobs INTEGER",
    "ALTER TABLE queue_upgrade ADD COLUMN budget_done_at TEXT",
)
