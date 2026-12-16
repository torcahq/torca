"""The Prefect harness itself: flow via worker, parallel servers, environment isolation."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
import uuid
from pathlib import Path

import pytest

from torca.testing.prefect_harness import PrefectServer, pid_alive, wait_until

HERE = Path(__file__).resolve().parent
FLOW_MODULE = "torca_it_flows"


async def _deploy_and_run(server: PrefectServer, pool: str, flow: str, params: dict) -> uuid.UUID:
    """Create a process pool, deploy ``torca_it_flows:<flow>`` by module path, start a run."""
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=pool, type="process"))
        flow_name = {"hello": "torca-it-hello", "hang": "torca-it-hang"}[flow]
        flow_id = await client.create_flow_from_name(flow_name)
        dep_id = await client.create_deployment(
            flow_id=flow_id,
            name=f"{flow}-dep",
            entrypoint=f"{FLOW_MODULE}:{flow}",
            work_pool_name=pool,
            pull_steps=[],
        )
        run = await client.create_flow_run_from_deployment(dep_id, parameters=params)
        return run.id


async def _state_type(server: PrefectServer, run_id: uuid.UUID) -> str:
    async with server.client() as client:
        run = await client.read_flow_run(run_id)
        return str(run.state.type.value) if run.state else "NONE"


def _run_state(server: PrefectServer, run_id: uuid.UUID) -> str:
    return asyncio.run(_state_type(server, run_id))


def test_harness_runs_flow_via_worker(prefect_server: PrefectServer) -> None:
    pool = "harness-pool"
    worker = prefect_server.start_worker(
        pool, name="w1", host_name="host-one", extra_env={"PYTHONPATH": str(HERE)}
    )
    scratch = prefect_server.home / "scratch" / "w1"

    run_id = asyncio.run(_deploy_and_run(prefect_server, pool, "hello", {"who": "torca"}))
    wait_until(
        lambda: _run_state(prefect_server, run_id) == "COMPLETED",
        timeout=90,
        what="hello run to complete",
    )
    text = (scratch / "hello.txt").read_text()
    assert text.startswith("hello torca from host-one pid=")

    # A flow-run process lives in its own process group: teardown must still kill it.
    hang_id = asyncio.run(_deploy_and_run_second(prefect_server, pool))
    pid_file = scratch / "hang.pid"
    wait_until(pid_file.exists, timeout=90, what="hang flow to start")
    wait_until(lambda: pid_file.read_text().strip(), timeout=5, what="hang pid")
    flow_pid = int(pid_file.read_text())
    assert pid_alive(flow_pid)
    assert _run_state(prefect_server, hang_id) in {"RUNNING", "PENDING"}
    worker.snapshot()

    worker.stop()
    assert not pid_alive(worker.pid)
    assert not pid_alive(flow_pid)
    assert worker.alive_pids() == []


async def _deploy_and_run_second(server: PrefectServer, pool: str) -> uuid.UUID:
    async with server.client() as client:
        flow_id = await client.create_flow_from_name("torca-it-hang")
        dep_id = await client.create_deployment(
            flow_id=flow_id,
            name="hang-dep",
            entrypoint=f"{FLOW_MODULE}:hang",
            work_pool_name=pool,
            pull_steps=[],
        )
        return (await client.create_flow_run_from_deployment(dep_id)).id


async def _pools(server: PrefectServer) -> set[str]:
    async with server.client() as client:
        return {p.name for p in await client.read_work_pools()}


async def _make_pool(server: PrefectServer, name: str) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=name, type="process"))


def test_two_servers_in_parallel(prefect_server: PrefectServer) -> None:
    """The module's server and two more, started at the same time, share nothing."""
    others = [PrefectServer(name="par-a"), PrefectServer(name="par-b")]
    try:
        for server in others:  # launch from this thread, then wait for both together
            server.start(wait=False)
        errors: list[BaseException] = []

        def ready(server: PrefectServer) -> None:
            try:
                server.wait_ready()
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=ready, args=(s,)) for s in others]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, errors
        servers = [prefect_server, *others]
        assert len({s.port for s in servers}) == 3
        assert len({s.home for s in servers}) == 3
        for i, server in enumerate(servers):
            asyncio.run(_make_pool(server, f"only-on-{i}"))
        for i, server in enumerate(servers):
            pools = asyncio.run(_pools(server))
            assert f"only-on-{i}" in pools
            assert not {f"only-on-{j}" for j in range(3) if j != i} & pools
    finally:
        for server in others:
            server.stop()
        try:
            leaked = [p for s in others for p in s.alive_pids()]
            assert leaked == []
        finally:
            for server in others:
                server.close()


def test_harness_env_isolated(
    prefect_server: PrefectServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PREFECT_API_URL", "http://127.0.0.1:1/planted/api")
    monkeypatch.setenv("PREFECT_PROFILE", "planted-profile")
    monkeypatch.setenv("PREFECT_SOME_OTHER_SETTING", "planted")
    out = prefect_server.home / "env-dump.json"
    proc = prefect_server.start_process(
        [
            sys.executable,
            "-c",
            f"import json, os; json.dump(dict(os.environ), open({str(out)!r}, 'w'))",
        ],
        name="env-dump",
        host_name="host-env",
        scratch_dir=prefect_server.home / "scratch" / "env",
    )
    assert proc.wait(timeout=30) == 0
    env = json.loads(out.read_text())
    assert env["PREFECT_API_URL"] == prefect_server.api_url
    assert env["PREFECT_HOME"] == str(prefect_server.home)
    assert "PREFECT_PROFILE" not in env
    assert "PREFECT_SOME_OTHER_SETTING" not in env
    assert env["TORCA_HOST_NAME"] == "host-env"
    assert env["TORCA_SCRATCH_DIR"] == str(prefect_server.home / "scratch" / "env")


def test_wait_until_reports_last_state() -> None:
    with pytest.raises(TimeoutError, match=r"waiting for the thing; last: returned ''"):
        wait_until(lambda: "", timeout=0.3, interval=0.1, what="the thing")
    with pytest.raises(TimeoutError, match=r"last: raised ValueError"):
        wait_until(lambda: int("x"), timeout=0.3, interval=0.1)
    assert wait_until(lambda: 7, timeout=1) == 7
