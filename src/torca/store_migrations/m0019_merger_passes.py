"""Whether the merger of a project still runs (``docs/merger.md``, MERGER-STUCK).

``merger_passes`` has one row per project whose merger ran a pass: when a pass last ended well
(``last_good_at``), and, while passes fail, since when (``failing_since``), how many failed
(``failures``) and why the last one did (``reason``, redacted and cut). ``quiet_until``: a forge
that named when it serves again (a rate limit's reset) is not reported before then.
``stuck_noticed_at``: the ``merger_stuck`` notice of this failure period was sent. A cache of the
passes, not a state of the merger: no event. A store from before has no row, so nothing shows
until the first pass after the upgrade.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE merger_passes ("
    " project TEXT PRIMARY KEY,"
    " last_good_at TEXT,"
    " failing_since TEXT,"
    " failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),"
    " reason TEXT NOT NULL DEFAULT '' CHECK (length(reason) <= 300),"
    " quiet_until TEXT,"
    " stuck_noticed_at TEXT,"
    " updated_at TEXT NOT NULL,"
    " CHECK ((failing_since IS NULL) = (failures = 0)))",
)
