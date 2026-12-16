"""``torca bridge apply`` and ``torca bridge run`` against a real Prefect server (SPEC §8.1)."""

from __future__ import annotations

import contextlib
import json
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import tomli_w

from torca import prefect_io
from torca.prefect_io import ChangeAction, StateType
from torca.testing.prefect_harness import ManagedProcess, PrefectServer, build_env, wait_until

HERE = Path(__file__).resolve().parent
POOL = "torca-bridge-cmd"
SERVED = ("intake/bridge", "reconcile/bridge", "report/bridge")


@pytest.fixture(scope="module")
def config_file(prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("bridge-cmd")
    path = root / "torca.toml"
    path.write_text(
        tomli_w.dumps(
            {
                "bridge": {
                    "installation": "it02",
                    "data_dir": str(root / "data"),
                    "state_dir": str(root / "state"),
                },
                "prefect": {"api_url": prefect_server.api_url, "pool": POOL},
                # Far apart, so that only triggered runs happen during a test.
                "intake": {"poll_interval_s": 3600},
                "reconcile": {"interval_s": 3600},
            }
        ),
        encoding="utf-8",
    )
    return path


@pytest.fixture(scope="module", autouse=True)
def client_configured(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[None]:
    """The test process itself talks to the module's server."""
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
        installation="it02",
    )
    try:
        yield
    finally:
        prefect_io.reset()


def _deployment_names() -> set[str]:
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.exceptions import ObjectNotFound

    def read(client: SyncPrefectClient) -> set[str]:
        found = set()
        for name in (*SERVED, prefect_io.JOB_DEPLOYMENT):
            try:
                client.read_deployment_by_name(name)
            except ObjectNotFound:
                continue
            found.add(name)
        return found

    return prefect_io._call("read deployments", read)


def _wipe() -> None:
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.exceptions import ObjectNotFound

    def wipe(client: SyncPrefectClient) -> None:
        for name in (*SERVED, prefect_io.JOB_DEPLOYMENT):
            with contextlib.suppress(ObjectNotFound):
                client.delete_deployment(client.read_deployment_by_name(name).id)
        for pool in client.read_work_pools():
            if pool.name == POOL:
                client.delete_work_pool(pool.name)
        for var in client.read_variables():
            if var.name.startswith("torca_"):
                client.delete_variable_by_name(var.name)

    prefect_io._call("wipe", wipe)


@pytest.fixture
def clean(prefect_server: PrefectServer) -> None:
    _wipe()


def _start(
    server: PrefectServer, args: list[str], name: str, extra_env: dict[str, str] | None = None
) -> ManagedProcess:
    return server.start_process(
        args, name=name, scratch_dir=server.home / "scratch" / name, extra_env=extra_env
    )


def _torca() -> str:
    return str(Path(sys.executable).with_name("torca"))


def _cli(server: PrefectServer, config_file: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Run ``torca --config … <args>`` as the user would, in its own process."""
    return subprocess.run(  # noqa: S603
        [_torca(), "--config", str(config_file), *args],
        env=build_env(server.api_url, server.home),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def test_bridge_apply_dry_run_cli(
    prefect_server: PrefectServer, config_file: Path, clean: None
) -> None:
    first = _cli(prefect_server, config_file, "bridge", "apply", "--dry-run")
    assert first.returncode == 0, first.stderr
    assert "would create" in first.stdout
    assert f"work_pool {POOL}" in first.stdout
    assert prefect_io.JOB_DEPLOYMENT in first.stdout

    # Nothing was made: a second dry run still wants to create everything, and no deployment exists.
    second = _cli(prefect_server, config_file, "bridge", "apply", "--dry-run")
    assert second.stdout == first.stdout
    assert _deployment_names() == set()

    # A real apply then creates it, and JSON output lists the same objects.
    done = _cli(prefect_server, config_file, "--json", "bridge", "apply")
    assert done.returncode == 0, done.stderr
    view = json.loads(done.stdout)
    assert view["dry_run"] is False
    assert {c["action"] for c in view["changes"]} >= {ChangeAction.CREATE.value}
    assert _deployment_names() == {prefect_io.JOB_DEPLOYMENT}


def test_bridge_run_cli_applies_and_serves(
    prefect_server: PrefectServer, config_file: Path, clean: None
) -> None:
    """The real command: applies the pool objects and serves the three control flows."""
    proc = _start(prefect_server, [_torca(), "--config", str(config_file), "bridge", "run"], "run")
    try:
        wait_until(
            lambda: _deployment_names() == {*SERVED, prefect_io.JOB_DEPLOYMENT},
            60,
            what="the job deployment and the three served deployments",
        )
        assert proc.poll() is None
        assert "work_pool" in proc.log()
    finally:
        proc.stop()
    assert proc.poll() is not None


def _serve_helper(server: PrefectServer, config_file: Path, scratch: Path) -> ManagedProcess:
    scratch.mkdir(parents=True, exist_ok=True)
    return _start(
        server,
        [sys.executable, str(HERE / "torca_it_control.py"), str(config_file)],
        "serve",
        extra_env={"TORCA_IT_DIR": str(scratch)},
    )


def _final(run_id: str) -> StateType | None:
    state = prefect_io.get_run_state(run_id)
    return state.type if state is not None and state.type.is_final else None


def test_bridge_run_serves_control_flows(
    prefect_server: PrefectServer, config_file: Path, tmp_path: Path, clean: None
) -> None:
    prefect_io.apply(_cfg(config_file))
    proc = _serve_helper(prefect_server, config_file, tmp_path)
    try:
        wait_until(lambda: set(SERVED) <= _deployment_names(), 60, what="the served deployments")
        run = prefect_io.trigger("intake/bridge", {"hold_s": 0.1})
        assert wait_until(lambda: _final(run.id), 90, what="the intake run") is StateType.COMPLETED
        assert (tmp_path / "intake.log").read_text(encoding="utf-8").count("end") == 1
    finally:
        proc.stop()


def _cfg(config_file: Path):
    from torca.config.load import load_config

    return load_config(config_file)


def test_intake_never_overlaps(
    prefect_server: PrefectServer, config_file: Path, tmp_path: Path, clean: None
) -> None:
    prefect_io.apply(_cfg(config_file))
    proc = _serve_helper(prefect_server, config_file, tmp_path)
    try:
        wait_until(lambda: set(SERVED) <= _deployment_names(), 60, what="the served deployments")
        runs = [prefect_io.trigger("intake/bridge", {"hold_s": 4.0}) for _ in range(2)]
        states = [
            wait_until(lambda run=run: _final(run.id), 120, what="a triggered intake run")  # type: ignore[misc]
            for run in runs
        ]
        assert StateType.COMPLETED in states
        time.sleep(1)
    finally:
        proc.stop()
    events = [
        line.split() for line in (tmp_path / "intake.log").read_text(encoding="utf-8").splitlines()
    ]
    running = 0
    for kind, _pid, _ts in sorted(events, key=lambda e: float(e[2])):
        running += 1 if kind == "start" else -1
        assert running <= 1, f"two intake runs were running at the same time: {events}"
