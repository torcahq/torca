"""``torca worker run`` against a real Prefect server: report, start-up clean-up, the child."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_testing.prefect_harness import PrefectServer, pid_alive, scaled, wait_until

from torca import paths, prefect_io
from torca.contracts.hostreport import HOSTREPORT_MAX_BYTES, HostReport, host_variable_name
from torca.prefect_io import StateType

HOST = "host-it"


@pytest.fixture(scope="module")
def configured(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[PrefectServer]:
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
    )
    try:
        yield prefect_server
    finally:
        prefect_io.reset()


def _torca() -> list[str]:
    exe = Path(sys.executable).with_name("torca")
    return [str(exe)] if exe.exists() else [sys.executable, "-m", "torca.cli.main"]


def _setup(tmp_path: Path, server: PrefectServer, *, routes: str = '"auto"') -> dict[str, str]:
    """``host.toml`` and ``torca.toml`` in a private config folder; the environment to use."""
    config = tmp_path / "config"
    config.mkdir()
    (config / "host.toml").write_text(
        f'name = "{HOST}"\n'
        f'scratch = "{tmp_path / "scratch"}"\n'
        "limit = 1\n"
        'slots = "fixed"\n'
        f"routes = {routes}\n"
        "[bridge]\n"
        f'api_url = "{server.api_url}"\n'
        "[guards]\n"
        "min_free_disk_gb = 0\n"
        "min_free_ram_gb = 0\n"
        'max_load_per_cpu = "off"\n'
        'busy_above_pct = "off"\n'
    )
    (config / "torca.toml").write_text('[runners.fake]\ntype = "fake"\n')
    # Not this process's Prefect settings, nor the state folder `prefect_io.configure` exported.
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("PREFECT_") and k != paths.STATE_DIR_VAR
    }
    # A planted setting must never reach the Watchkeeper's Prefect calls or its child.
    env["PREFECT_API_URL"] = "http://127.0.0.1:9/api"
    env.update(
        {
            "TORCA_CONFIG_DIR": str(config),
            "TORCA_DATA_DIR": str(tmp_path / "data"),
            "XDG_STATE_HOME": str(tmp_path / "xdg-state"),
            "HOME": str(tmp_path / "home"),
        }
    )
    (tmp_path / "home").mkdir()
    return env


def _once(env: dict[str, str]) -> dict[str, Any]:
    done = subprocess.run(  # noqa: S603 - our own CLI
        [*_torca(), "--json", "worker", "run", "--once"],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    data: dict[str, Any] = json.loads(done.stdout)
    return data


def _report() -> HostReport:
    value = prefect_io.read_variable(host_variable_name(HOST))
    assert value is not None, "no host report"
    size = len(json.dumps(value, separators=(",", ":")).encode())
    assert size <= HOSTREPORT_MAX_BYTES
    return HostReport.model_validate(value)


def test_once_publishes_report(configured: PrefectServer, tmp_path: Path) -> None:
    env = _setup(tmp_path, configured)
    before = datetime.now(UTC)
    printed = _once(env)
    report = _report()
    assert report.host == HOST
    assert report.ts >= before.replace(microsecond=0)
    assert (datetime.now(UTC) - report.ts).total_seconds() < 60
    assert report.compact_size() <= HOSTREPORT_MAX_BYTES
    assert printed["host"] == HOST
    assert {"fake", "claude"} <= report.runners.keys()
    assert any(g.name == "prefect" and g.ok for g in report.guards)
    assert report.accepting is False  # --once starts no worker


def _flow_run(tags: list[str], state: StateType) -> str:
    from prefect import flow
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.client.schemas.objects import State
    from prefect.states import Pending, Running

    @flow(name="torca-it-orphan")
    def orphan() -> None:
        pass

    initial: State[Any] = Running() if state is StateType.RUNNING else Pending()

    def create(client: SyncPrefectClient) -> str:
        return str(client.create_flow_run(orphan, tags=tags, state=initial).id)

    return prefect_io._call("create orphan run", create)


def test_start_kills_pgid_and_sweeps_orphans(configured: PrefectServer, tmp_path: Path) -> None:
    env = _setup(tmp_path, configured)
    # A stand-in for an agent that survived its Watchkeeper.
    agent = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(300)"], start_new_session=True
    )
    try:
        job = tmp_path / "scratch" / "jobs" / "job-1"
        (job / "repo").mkdir(parents=True)
        now = datetime.now(UTC).isoformat()
        (job / "meta.json").write_text(
            json.dumps(
                {
                    "job_key": "torca:it01:job-1",
                    "phase": "agent_running",
                    "pgid": agent.pid,
                    "outcome": None,
                    "created_at": now,
                    "updated_at": now,
                }
            )
        )
        mine = f"torca-host:{HOST}"
        running = _flow_run(["torca", mine], StateType.RUNNING)
        pending = _flow_run(["torca", mine], StateType.PENDING)
        other = _flow_run(["torca", "torca-host:host-other"], StateType.RUNNING)

        _once(env)

        assert agent.wait(timeout=30) is not None
        assert not pid_alive(agent.pid)
        assert json.loads((job / "meta.json").read_text())["phase"] == "lost"
        for run_id in (running, pending):
            state = prefect_io.get_run_state(run_id)
            assert state is not None
            assert state.type is StateType.CRASHED
        state = prefect_io.get_run_state(other)
        assert state is not None
        assert state.type is StateType.RUNNING
    finally:
        if agent.poll() is None:
            agent.kill()
            agent.wait()


async def _route_queues(server: PrefectServer) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.exceptions import ObjectAlreadyExists

    async with server.client() as client:
        with contextlib.suppress(ObjectAlreadyExists):
            await client.create_work_pool(WorkPoolCreate(name=prefect_io.POOL, type="process"))
        for name, requires in (("general", []), ("special", ["special"])):
            with contextlib.suppress(ObjectAlreadyExists):
                await client.create_work_queue(
                    name=name,
                    work_pool_name=prefect_io.POOL,
                    description=prefect_io.route_description(requires),
                )


def test_run_starts_worker_child_and_stops_on_sigterm(
    configured: PrefectServer, tmp_path: Path
) -> None:
    import asyncio

    asyncio.run(_route_queues(configured))
    env = _setup(tmp_path, configured)
    log = (tmp_path / "watchkeeper.log").open("wb")
    keeper = subprocess.Popen(  # noqa: S603 - our own CLI
        [*_torca(), "--verbose", "worker", "run"],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    try:

        def online() -> prefect_io.WorkerInfo | None:
            workers = {w.name: w for w in prefect_io.list_workers(prefect_io.POOL)}
            worker = workers.get(HOST)
            return worker if worker and worker.last_heartbeat_time else None

        wait_until(online, timeout=90, interval=1)

        def accepting() -> HostReport | None:
            report = _report()
            return report if report.accepting else None

        report = wait_until(accepting, timeout=60, interval=1)
        assert report is not None
        assert report.routes == ["general"]
        child_state = tmp_path / "xdg-state" / "torca" / "worker-child.json"
        child_pid = json.loads(child_state.read_text())["pgid"]
        assert pid_alive(child_pid)
        environ = Path(f"/proc/{child_pid}/environ").read_bytes().split(b"\0")
        prefect_vars = sorted(e.split(b"=", 1)[0] for e in environ if e.startswith(b"PREFECT_"))
        assert prefect_vars == [b"PREFECT_API_URL", b"PREFECT_HOME", b"PREFECT_PROFILES_PATH"]
        assert f"PREFECT_API_URL={configured.api_url}".encode() in environ

        keeper.send_signal(signal.SIGTERM)
        assert keeper.wait(timeout=60) == 0
        deadline = time.monotonic() + scaled(30)
        while pid_alive(child_pid) and time.monotonic() < deadline:
            time.sleep(0.2)
        assert not pid_alive(child_pid)
        assert _report().accepting is False
    finally:
        if keeper.poll() is None:
            os.killpg(keeper.pid, signal.SIGKILL)
            keeper.wait()
        log.close()
