"""Root test configuration. Story-specific fixtures belong in a sub-directory ``conftest.py``."""

from pathlib import Path

import pytest

_TESTS_DIR = Path(__file__).parent
_MARKED_DIRS = ("integration", "chaos")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark tests by directory, so that an unmarked one never runs in a plain ``pytest``."""
    for item in items:
        for name in _MARKED_DIRS:
            if item.path.is_relative_to(_TESTS_DIR / name):
                item.add_marker(name)


@pytest.fixture(autouse=True)
def _store_writable_again() -> object:
    """``torca cloud run`` switches the process's stores to read-only; no test leaks that."""
    from torca import store

    yield
    store.set_read_only(False)
