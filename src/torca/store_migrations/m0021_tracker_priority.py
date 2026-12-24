"""The tracker's own priority word and whether torca's priority follows it.

QUEUES-TRACKER-PRIORITY, docs/ticket-queues.md.

``tracker_priority`` is the word as the tracker gave it (such as ``P1``), never changed by torca.
``follows_tracker`` is 1 while nobody chose torca's ``priority``: it comes from the project's
``tracker_priorities`` map once the tracker gives a word. A person who sets the priority by hand
sets it to 0. A ticket from before has neither, so it is added, ordered and started exactly as it
was.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN tracker_priority TEXT",
    "ALTER TABLE tickets ADD COLUMN follows_tracker INTEGER NOT NULL DEFAULT 0",
    # The intake pass reads the tickets with a word to follow each time; most have none.
    "CREATE INDEX tickets_follows ON tickets (id)"
    " WHERE follows_tracker = 1 AND tracker_priority IS NOT NULL",
)
