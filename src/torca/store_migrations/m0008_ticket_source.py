"""Where a ticket came from (``source``); every column is NULL for a ticket that names nothing.

Older tickets get what their ``external_ref`` says: ``gh:<owner>/<name>#<number>`` is an issue
(its link is in the history entry of the import), and ``<system>:<key>:a<n>``, attempt ``n`` at
the item ``key`` of another tracker, gives the system and the key, with the parent from a
``story:<key>`` label. Other refs are left alone, and so are labels and ``updated_at``.
"""

# The three parts of `<system>:<key>:a<n>`; the key itself has no colon.
_REST = "substr(external_ref, instr(external_ref, ':') + 1)"
_TAIL = f"substr({_REST}, instr({_REST}, ':') + 1)"

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN source_system TEXT",
    "ALTER TABLE tickets ADD COLUMN source_id TEXT",
    "ALTER TABLE tickets ADD COLUMN source_key TEXT",
    "ALTER TABLE tickets ADD COLUMN source_type TEXT",
    "ALTER TABLE tickets ADD COLUMN source_parent TEXT",
    "ALTER TABLE tickets ADD COLUMN source_url TEXT",
    "ALTER TABLE tickets ADD COLUMN source_rev TEXT",
    "UPDATE tickets SET source_system = 'github',"
    " source_id = substr(external_ref, 4),"
    " source_key = substr(external_ref, instr(external_ref, '#')),"
    " source_type = 'issue',"
    " source_url = (SELECT json_extract(e.data_json, '$.url') FROM ticket_events e"
    " WHERE e.dedup_key = 'github.import:' || tickets.external_ref)"
    " WHERE external_ref GLOB 'gh:?*/?*#[0-9]*'"
    " AND substr(external_ref, instr(external_ref, '#') + 1) NOT GLOB '*[^0-9]*'",
    "UPDATE tickets SET"  # noqa: S608 - constants of this module
    " source_system = substr(external_ref, 1, instr(external_ref, ':') - 1),"
    f" source_key = substr({_REST}, 1, instr({_REST}, ':') - 1),"
    " source_parent = (SELECT substr(l.value, 7) FROM json_each(tickets.labels_json) l"
    " WHERE l.value GLOB 'story:?*' ORDER BY l.key LIMIT 1)"
    " WHERE external_ref GLOB '[a-z]*:?*:a[0-9]*'"
    " AND substr(external_ref, 1, instr(external_ref, ':') - 1) NOT GLOB '*[^a-z0-9_-]*'"
    f" AND instr({_REST}, ':') > 1"
    f" AND {_TAIL} GLOB 'a[0-9]*' AND substr({_TAIL}, 2) NOT GLOB '*[^0-9]*'",
)
