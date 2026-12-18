"""The named set (``group``) and the ``release`` a ticket belongs to; NULL for a ticket without.

The column is ``grp`` because ``GROUP`` is an SQL keyword. A ticket that migration 8 gave a parent
from its ``story:<key>`` label gets that key as its group.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN grp TEXT",
    "ALTER TABLE tickets ADD COLUMN release TEXT",
    "UPDATE tickets SET grp = source_parent"
    " WHERE source_parent IS NOT NULL AND external_ref GLOB '[a-z]*:?*:a[0-9]*'"
    " AND EXISTS (SELECT 1 FROM json_each(tickets.labels_json) l"
    " WHERE l.value = 'story:' || tickets.source_parent)",
)
