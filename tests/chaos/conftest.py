"""Fixtures for the chaos tests (SPEC §12.2): the end-to-end stack with a fault, one per test.

Every test gets its own Prefect server (own port, own temporary home) and its own
:class:`ChaosStack`: the stack of the end-to-end tests (``tests/integration/torca_e2e_stack.py``)
with the reconcile timings shortened through ``torca.toml`` (``lease_timeout_s = 10``), a
``command`` notice channel that writes each notice kind to a file, and helpers that kill and
restart a worker. Logs of a test that failed are copied to ``$TORCA_TEST_LOG_DIR`` (default
``./test-logs``), as for the integration tests.

The lease needs a live worker to look alive within ``lease_timeout_s``. A worker's host report
comes every 30 s, so the Prefect worker heartbeat (30 s by default) is set to 2 s through the
profile file of the worker's own Prefect home (the Watchkeeper drops every inherited ``PREFECT_*``
variable, a profile is what its worker child still reads).
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import sqlite3
import tomllib
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.integration.torca_e2e_stack import Stack
from torca import prefect_io
from torca.testing.prefect_harness import ManagedProcess, PrefectServer, wait_until

LEASE_TIMEOUT_S = 10
"""SPEC §12.2 C1: ``lease_timeout_s`` is 10 s in the test."""

HEARTBEAT_S = 2
"""Prefect worker heartbeat of the test workers, well inside :data:`LEASE_TIMEOUT_S`."""

QUOTA_PAUSE_S = 5
"""``[quota] default_pause``, as long as the reset of the C4 script (``quota(resets_in=5)``)."""

RECONCILE = {
    "interval_s": 3,
    "lease_timeout_s": LEASE_TIMEOUT_S,
    "report_grace_s": 3,
    "claim_grace_s": 5,
}

_FAILED_KEY = pytest.StashKey[set[str]]()


def _log_root() -> Path:
    return Path(os.environ.get("TORCA_TEST_LOG_DIR", "test-logs")).resolve()


@contextlib.contextmanager
def _env(values: dict[str, str]) -> Iterator[None]:
    """``values`` in ``os.environ`` while a process is started (``build_env`` copies it)."""
    saved = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


class ChaosStack(Stack):
    """:class:`Stack` with short reconcile timings, a notice log and kill/restart helpers."""

    def __init__(self, server: PrefectServer, root: Path) -> None:
        super().__init__(server, root)
        self.notices_path = root / "notices.log"
        self.process_env: dict[str, dict[str, str]] = {}
        """Extra environment per process name (for example ``TORCA_FAULTS`` for the bridge)."""

    # ------------------------------------------------------------------------------ set-up

    def write_config(self) -> None:
        super().write_config()
        data: dict[str, Any] = tomllib.loads(self.config.read_text(encoding="utf-8"))
        data["reconcile"] = dict(RECONCILE)
        # The reconciler reads the workers of the default pool, whatever `[prefect].pool` says
        # (`flows/reconcile.py` builds its deps without the configured pool), so the lease needs
        # the default name here.
        data["prefect"]["pool"] = prefect_io.POOL
        # C4: a pause lasts until the runner's reset time, or `default_pause` when that time has
        # passed by the time the report runs (the report can start more than 5 s after the job).
        data["quota"] = {"default_pause": QUOTA_PAUSE_S}
        data["notify"] = {
            "channels": {
                "log": {
                    "type": "command",
                    "argv": [
                        "/bin/sh",
                        "-c",
                        f'printf "%s\\n" "$TORCA_NOTIFY_KIND" >> "{self.notices_path}"',
                    ],
                }
            }
        }
        self.config.write_text(tomli_w.dumps(data), encoding="utf-8")

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        if host is not None:
            # `worker run` uses <TORCA_DATA_DIR>/prefect as the Prefect home of its worker child.
            profile = home / "data" / "prefect" / "profiles.toml"
            profile.parent.mkdir(parents=True, exist_ok=True)
            profile.write_text(
                tomli_w.dumps(
                    {
                        "active": "chaos",
                        "profiles": {
                            "chaos": {"PREFECT_WORKER_HEARTBEAT_SECONDS": str(HEARTBEAT_S)}
                        },
                    }
                ),
                encoding="utf-8",
            )
        with _env(self.process_env.get(name, {})):
            super()._spawn(name, args, home, host)

    # ------------------------------------------------------------------------------- faults

    def kill_watchkeeper(self, name: str) -> None:
        """SIGKILL the process group of ``name``'s Watchkeeper (``torca worker run``) only.

        Its Prefect worker child, the job flow run and the agent are in groups of their own and
        live on, as when only the worker service dies.
        """
        proc = self.processes[name]
        proc.snapshot()
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)

    def kill_host(self, name: str) -> None:
        """SIGKILL every process group of ``name``'s tree, like a power cut of the machine."""
        proc = self.processes[name]
        groups: set[int] = set()
        for pid in proc.snapshot():
            with contextlib.suppress(OSError):
                groups.add(os.getpgid(pid))
        groups.discard(os.getpgid(0))
        for pgid in groups:
            with contextlib.suppress(OSError):
                os.killpg(pgid, signal.SIGKILL)
        proc.wait(timeout=10)
        wait_until(
            lambda: not proc.alive_pids(), 10, interval=0.2, what=f"every process of {name} gone"
        )

    def restart(self, name: str) -> ManagedProcess:
        """Start ``name`` again with its old home (and host.toml for a worker)."""
        home = self.root / name
        host = home / "host.toml"
        args = ["bridge", "run"] if name == "bridge" else ["worker", "run"]
        self._spawn(name, args, home, host if host.exists() else None)
        return self.processes[name]

    # ------------------------------------------------------------------------------- reading

    def notices(self) -> list[str]:
        """The kinds of the notices sent so far, in order."""
        if not self.notices_path.exists():
            return []
        return [ln for ln in self.notices_path.read_text().splitlines() if ln]

    def events(self, event_type: str) -> list[dict[str, Any]]:
        """Rows of the Bridge's ``events`` table of one type."""
        db = self.root / "bridge" / "data" / "torca.db"
        with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM events WHERE type = ? ORDER BY id", (event_type,))
            return [dict(r) for r in rows]

    def set_body(self, ticket_id: int, body: str) -> None:
        """Change a ticket's body in the Bridge's store (Release 1 has no ``ticket edit``).

        Intake builds a run's prompt when it claims the run, so this changes later runs only.
        """
        db = self.root / "bridge" / "data" / "torca.db"
        with contextlib.closing(sqlite3.connect(db, timeout=10)) as conn, conn:
            conn.execute("UPDATE tickets SET body = ? WHERE id = ?", (body, ticket_id))

    def pause_scopes(self) -> list[str]:
        """The scopes of the pauses that are in force now."""
        done = self.cli("--json", "status")
        return [p["scope"] for p in json.loads(done.stdout)["pauses"] if p["active"]]


# ---------------------------------------------------------------------------------- fixtures


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    report = yield
    if report.failed:
        item.session.stash.setdefault(_FAILED_KEY, set()).add(item.nodeid)
    return report


@pytest.fixture
def prefect_server(request: pytest.FixtureRequest) -> Iterator[PrefectServer]:
    """A Prefect server for this test alone."""
    server = PrefectServer(name=request.node.name[:30])
    server.start()
    try:
        yield server
    finally:
        server.stop()
        failed = request.node.nodeid in request.session.stash.get(_FAILED_KEY, set())
        if failed or os.environ.get("TORCA_TEST_KEEP_LOGS"):
            safe = re.sub(r"[^A-Za-z0-9_.-]", "_", request.node.nodeid)
            server.keep_logs(_log_root() / f"{safe}-{server.port}")
        server.close()


@pytest.fixture
def prefect_api_env(
    prefect_server: PrefectServer, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    """Point this test process at the test's server, never at the user's own."""
    for key in [k for k in os.environ if k.startswith("PREFECT_")]:
        monkeypatch.delenv(key)
    for key, value in prefect_server.env.items():
        if key.startswith("PREFECT_"):
            monkeypatch.setenv(key, value)
    from prefect.settings import PREFECT_API_URL, PREFECT_HOME, temporary_settings

    with temporary_settings(
        updates={PREFECT_API_URL: prefect_server.api_url, PREFECT_HOME: prefect_server.home}
    ):
        yield


@pytest.fixture
def chaos_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[ChaosStack]:
    """A :class:`ChaosStack`, not started: a test sets faults first, then calls ``start()``."""
    stack = ChaosStack(prefect_server, tmp_path)
    prefect_io.configure(
        prefect_server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
    )
    try:
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()
