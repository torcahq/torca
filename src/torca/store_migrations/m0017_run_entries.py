"""Which merged pull requests a merger test run covers (``docs/merger.md``, MERGER-HEAD).

``entry_ids_json``: the ids of the ``merger_entries`` whose merge the tested commit contains, as a
JSON list. NULL: a run stored before this column, which covers none.
"""

STATEMENTS: tuple[str, ...] = ("ALTER TABLE merger_runs ADD COLUMN entry_ids_json TEXT",)
