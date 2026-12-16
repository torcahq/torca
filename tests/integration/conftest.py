"""Fixtures for integration tests: a real Prefect server per test module.

Under ``pytest -n`` every module gets its own server (own port, own temporary home), so modules
never interfere. Logs of a module with a failed test are copied to ``$TORCA_TEST_LOG_DIR``
(default ``./test-logs``), which the CI ``integration`` job uploads.
"""

from __future__ import annotations

import os
import re
from collections.abc import Generator, Iterator
from pathlib import Path

import pytest

from torca.testing.prefect_harness import PrefectServer

_FAILED_KEY = pytest.StashKey[set[str]]()


def _log_root() -> Path:
    return Path(os.environ.get("TORCA_TEST_LOG_DIR", "test-logs")).resolve()


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    report = yield
    if report.failed:
        item.session.stash.setdefault(_FAILED_KEY, set()).add(str(item.path))
    return report


@pytest.fixture(scope="module")
def prefect_server(request: pytest.FixtureRequest) -> Iterator[PrefectServer]:
    server = PrefectServer(name=request.module.__name__.rsplit(".", 1)[-1][:30])
    server.start()
    try:
        yield server
    finally:
        server.stop()
        failed = str(request.path) in request.session.stash.get(_FAILED_KEY, set())
        if failed or os.environ.get("TORCA_TEST_KEEP_LOGS"):
            safe = re.sub(r"[^A-Za-z0-9_.-]", "_", request.module.__name__)
            server.keep_logs(_log_root() / f"{safe}-{server.port}")
        server.close()


@pytest.fixture(autouse=True)
def prefect_api_env(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    """Point this test process at the module's server, never at the user's own."""
    if "prefect_server" not in request.fixturenames:
        yield
        return
    server: PrefectServer = request.getfixturevalue("prefect_server")
    for key in [k for k in os.environ if k.startswith("PREFECT_")]:
        monkeypatch.delenv(key)
    for key, value in server.env.items():
        if key.startswith("PREFECT_"):
            monkeypatch.setenv(key, value)
    from prefect.settings import PREFECT_API_URL, PREFECT_HOME, temporary_settings

    with temporary_settings(updates={PREFECT_API_URL: server.api_url, PREFECT_HOME: server.home}):
        yield
