"""A test-only registry that proves the machinery: ``torca/0 → torca/1`` on synthetic files.

The synthetic version 0 called ``[defaults] model`` ``engine``. No real file ever did.
"""

import tomlkit

from torca.config.migrate import Migration


def _rename_engine(doc: tomlkit.TOMLDocument) -> None:
    defaults = doc.get("defaults")
    if defaults is None or "engine" not in defaults:
        return
    # ``del`` and assignment would move the key and lose its trailing comment. tomlkit has no
    # public rename; this keeps the place and the comments.
    body = defaults.value
    body._replace("engine", "model", body.item("engine"))


MIGRATIONS: dict[str, dict[int, Migration]] = {"torca": {0: _rename_engine}, "host": {}}
