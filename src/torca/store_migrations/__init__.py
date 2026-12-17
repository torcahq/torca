"""The forward migrations of the Bridge store, one module each: ``m<NNNN>_<name>.py``.

A module defines ``STATEMENTS: tuple[str, ...]``; migration ``n`` takes the schema from version
``n - 1`` to ``n``. A released migration is never edited.

Add a new file with the next number. If two tickets pick the same number, the second to merge
renumbers its file (a rename, never an edit of another migration).
"""
