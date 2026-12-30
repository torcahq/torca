"""Root test configuration. Story-specific fixtures belong in a sub-directory ``conftest.py``."""

import logging
import os
from collections.abc import Iterator
from pathlib import Path

import pytest

_TESTS_DIR = Path(__file__).parent
_MARKED_DIRS = ("integration", "chaos")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark tests by directory, so that an unmarked one never runs in a plain ``pytest``, and
    stretch each test's own time limit (``@pytest.mark.timeout``) by ``TORCA_TEST_TIME_SCALE``,
    as its waits are (see :func:`torca_testing.prefect_harness.time_scale`)."""
    from torca_testing.prefect_harness import time_scale

    scale = time_scale()
    for item in items:
        for name in _MARKED_DIRS:
            if item.path.is_relative_to(_TESTS_DIR / name):
                item.add_marker(name)
        limit = item.get_closest_marker("timeout")
        if scale > 1 and limit is not None and limit.args:
            item.add_marker(
                pytest.mark.timeout(limit.args[0] * scale, *limit.args[1:], **limit.kwargs),
                append=False,
            )


@pytest.hookimpl(optionalhook=True)
def pytest_xdist_auto_num_workers() -> int | None:
    """``-n auto`` inside a torca job is 4 processes, not one per CPU: a worker runs several jobs
    at once, and three such test runs took a whole 24-thread machine."""
    return 4 if os.environ.get("TORCA_JOB_ID") else None


@pytest.fixture(autouse=True)
def _never_the_real_bridge(monkeypatch: pytest.MonkeyPatch) -> None:
    """A developer's ``TORCA_BRIDGE`` would send the commands under test to a live Bridge."""
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.delenv("TORCA_REMOTE_CMD", raising=False)


@pytest.fixture(autouse=True)
def _the_default_branch_is_main(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A repository without a ``base_branch`` has ``main``, as if the access check had read it.
    A test of the unknown case has the mark ``unknown_base``."""
    if request.node.get_closest_marker("unknown_base") is None:
        monkeypatch.setattr("torca.bases._UNREAD", "main")


@pytest.fixture(autouse=True)
def _never_the_real_state_folder(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """``prefect_io.configure`` leaves ``TORCA_STATE_DIR`` in the process, and it wins over a
    test's own ``XDG_STATE_HOME``: a later test then marked the login of the machine it ran on as
    failed. No test starts with it, and the default folder is a temporary one."""
    monkeypatch.delenv("TORCA_STATE_DIR", raising=False)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path_factory.getbasetemp() / "xdg-state"))


@pytest.fixture(autouse=True)
def _never_the_real_store(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """No test reads (or migrates) the ``torca.db`` of the machine it runs on."""
    monkeypatch.delenv("TORCA_DATA_DIR", raising=False)
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path_factory.mktemp("xdg-data")))


@pytest.fixture(autouse=True)
def _log_level_again() -> Iterator[None]:
    """The CLI sets the level of the ``torca`` logger; ``-q`` would hide later tests' warnings."""
    logger = logging.getLogger("torca")
    level = logger.level
    yield
    logger.setLevel(level)


@pytest.fixture(autouse=True)
def _store_writable_again() -> object:
    """``torca cloud run`` switches the process's stores to read-only; no test leaks that."""
    from torca import store

    yield
    store.set_read_only(False)


@pytest.fixture(autouse=True)
def _github_limits_forgotten() -> Iterator[None]:
    """The GitHub limits a publisher saw are process-wide; no test sees another's."""
    from torca.publishers import github_snapshot

    github_snapshot.clear_shared()
    yield
    github_snapshot.clear_shared()


@pytest.fixture(autouse=True)
def _no_pause_read_in_unit_tests(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check of a story file reads the Bridge's pauses; a unit test has no Bridge to wait for.
    A test that needs pauses gives its own reader to ``waits.check``."""
    if "unit" in request.node.path.parts:
        from torca.control import waits

        monkeypatch.setattr(waits, "read_pauses", lambda plan: [])
