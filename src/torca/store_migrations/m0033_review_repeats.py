"""A review that repeats an older review (REVIEW-REPEATS).

``repeats`` is the id of the review a review repeats; ``NULL`` for every ticket that exists, so
nothing waits for anything new. The index keeps the walk from a review to the reviews that repeat
it short on a store with many thousands of tickets.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN repeats INTEGER REFERENCES tickets (id)",
    "CREATE INDEX tickets_repeats ON tickets (repeats) WHERE repeats IS NOT NULL",
)
