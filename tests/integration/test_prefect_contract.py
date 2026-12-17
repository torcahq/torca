"""Contract tests: what ``torca.prefect_io`` relies on in Prefect, on a real server (SPEC §8.9).

One test per Release 1 row of ``docs/prefect-notes.md`` (V1, V2, V4, V5, V6, V7, V11, V16), ported
from ``spike/``, plus the story's checks of ``prefect_io`` itself. Each row asserts the confirmed
behaviour or that the chosen fallback works, so a Prefect upgrade that changes one of them fails
here.

The job and report flows below are the deployments' entrypoints (module path, no pull steps), so a
process worker imports this module in the flow-run process. They act on ``spec["prompt"]``.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from prefect import flow

from torca import prefect_io
from torca.contracts.hostreport import GuardStatus, HostReport, SlotInfo
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.model import Outcome, job_key
from torca.prefect_io import RunInfo, StateType
from torca.testing.prefect_harness import ManagedProcess, PrefectServer, free_port, wait_until

HERE = Path(__file__).resolve().parent
SPEC_FIXTURE = HERE.parent / "contracts" / "v1" / "jobspec.json"
MODULE = Path(__file__).stem
POOL = "torca-contract"
WORKER = "contract-w1"
RUN_TIMEOUT = 90.0


# ------------------------------------------------------------------------- flows (run by a worker)


@flow(name="job", persist_result=False)
def job(spec: dict[str, Any]) -> Any:
    """A stand-in job flow; ``spec["prompt"]`` names what it does."""
    from prefect.context import get_run_context
    from prefect.exceptions import TerminationSignal
    from prefect.states import AwaitingRetry, Cancelled, Failed

    mode = spec["prompt"]
    ctx = get_run_context()
    run_id = str(ctx.flow_run.id)  # type: ignore[union-attr]
    scratch = Path(os.environ["TORCA_SCRATCH_DIR"])
    if mode == "complete":
        return "done"
    if mode == "fail":
        return Failed(message="contract: failed on purpose")
    if mode == "decline":
        return Cancelled(name="Declined", message="contract: guard failed")
    if mode == "set_own_state":
        from prefect import get_client

        later = datetime.now(UTC) + timedelta(seconds=20)
        with get_client(sync_client=True) as client:
            client.set_flow_run_state(run_id, AwaitingRetry(scheduled_time=later))
        return "returned"
    if mode == "tag":
        prefect_io.add_tags_self([f"torca-host:{os.environ['TORCA_HOST_NAME']}"])
        return "tagged"
    if mode == "hang":
        (scratch / f"{run_id}.pid").write_text(str(os.getpid()))
        time.sleep(600)
        return "woke up"
    if mode == "cancel":
        cancelled = False
        (scratch / f"{run_id}.pid").write_text(str(os.getpid()))
        try:
            time.sleep(600)
        except TerminationSignal:
            cancelled = True
        finally:
            outcome = Outcome.CANCELLED if cancelled else Outcome.INFRA_FAILURE
            prefect_io.submit_report(
                JobResult(job_key=spec["job_key"], run_ref=run_id, outcome=outcome)
            )
        if cancelled:
            return Cancelled(message="cancelled")
        return "not cancelled"
    raise ValueError(f"unknown mode {mode!r}")


@flow(name="report", persist_result=False)
def report(result: dict[str, Any]) -> str:
    """A stand-in report flow: it only records that it ran."""
    scratch = Path(os.environ["TORCA_SCRATCH_DIR"])
    with (scratch / "reports.jsonl").open("a") as fh:
        fh.write(json.dumps(result) + "\n")
    return result["outcome"]


# ---------------------------------------------------------------------------------- fixtures


async def _deploy(server: PrefectServer) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        for full_name, entry in (
            (prefect_io.JOB_DEPLOYMENT, "job"),
            (prefect_io.REPORT_DEPLOYMENT, "report"),
        ):
            flow_name, dep_name = full_name.split("/")
            flow_id = await client.create_flow_from_name(flow_name)
            await client.create_deployment(
                flow_id=flow_id,
                name=dep_name,
                entrypoint=f"{MODULE}:{entry}",
                work_pool_name=POOL,
                pull_steps=[],
            )


@pytest.fixture(scope="module")
def contract(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[PrefectServer, ManagedProcess]]:
    """``prefect_io`` configured for the module's server, both deployments and one worker."""
    client_home = tmp_path_factory.mktemp("prefect-client")
    prefect_io.configure(
        prefect_server.api_url,
        client_home,
        state_dir=tmp_path_factory.mktemp("state"),
        installation="ct01",
    )
    try:
        asyncio.run(_deploy(prefect_server))
        worker = prefect_server.start_worker(
            POOL,
            name=WORKER,
            extra_env={
                "PYTHONPATH": str(HERE),
                prefect_io.API_URL_VAR: prefect_server.api_url,
                prefect_io.HOME_VAR: str(prefect_server.home / "client"),
            },
        )
        yield prefect_server, worker
    finally:
        prefect_io.reset()


def _spec(mode: str, item: str) -> JobSpec:
    data = json.loads(SPEC_FIXTURE.read_text())
    data["installation"] = "ct01"
    data["item"]["id"] = item
    data["run"] = 1
    data["job_key"] = job_key("ct01", data["item"]["tracker"], item, 1)
    data["prompt"] = mode
    return JobSpec.model_validate(data)


def _final(run_id: str, timeout: float = RUN_TIMEOUT) -> prefect_io.StateInfo:
    def done() -> prefect_io.StateInfo | None:
        state = prefect_io.get_run_state(run_id)
        return state if state is not None and state.type.is_final else None

    state = wait_until(done, timeout, what=f"run {run_id} to end")
    assert state is not None
    return state


def _scratch(server: PrefectServer) -> Path:
    return server.home / "scratch" / WORKER


def _pid(server: PrefectServer, run: RunInfo) -> int:
    path = _scratch(server) / f"{run.id}.pid"
    text = wait_until(lambda: path.exists() and path.read_text().strip(), RUN_TIMEOUT, what="pid")
    return int(text)


# ------------------------------------------------------------------------------- V rows


def test_v1_module_entrypoint_without_pull_steps(contract: tuple[PrefectServer, Any]) -> None:
    """V1: a deployment with entrypoint ``module:flow`` and no pull steps runs on a process pool."""
    run = prefect_io.submit_job(_spec("complete", "v1"))
    state = _final(run.id)
    assert (state.type, state.name) == (StateType.COMPLETED, "Completed")
    assert prefect_io.outcome_for_run(state) is Outcome.SUCCESS


def test_v2_repeated_key_returns_finished_run(contract: tuple[PrefectServer, Any]) -> None:
    """V2: a repeated idempotency key returns the existing run, also once it is Completed or
    Failed; a replayed report is a no-op."""
    server, _ = contract
    for mode, final in (("complete", StateType.COMPLETED), ("fail", StateType.FAILED)):
        spec = _spec(mode, f"v2-{mode}")
        run = prefect_io.submit_job(spec)
        assert _final(run.id).type is final
        again = prefect_io.submit_job(spec)
        assert again.id == run.id
        assert again.state is not None
        assert again.state.type is final

    spec = _spec("complete", "v2-report")
    result = JobResult(job_key=spec.job_key, outcome=Outcome.SUCCESS)
    first = prefect_io.submit_report(result)
    assert first.idempotency_key == f"report:{spec.job_key}"
    assert _final(first.id).type is StateType.COMPLETED
    replay = prefect_io.submit_report(result.model_copy(update={"outcome": Outcome.TASK_FAILED}))
    assert replay.id == first.id
    assert prefect_io.get_run_history(first.id)[-1].type is StateType.COMPLETED
    assert len(prefect_io.find_runs([f"torca-report:{spec.job_key}"])) == 1
    lines = (_scratch(server) / "reports.jsonl").read_text().splitlines()
    assert sum(json.loads(line)["job_key"] == spec.job_key for line in lines) == 1


def test_v4_decline_by_returning_the_state(contract: tuple[PrefectServer, Any]) -> None:
    """V4: setting the own run's state is overwritten when the flow returns; returning
    ``Cancelled(name="Declined")`` works (the Release 1 fallback)."""
    with pytest.raises(prefect_io.DeclineUnsupported):
        prefect_io.reschedule_self(20)

    declined = prefect_io.submit_job(_spec("decline", "v4-decline"))
    state = _final(declined.id)
    assert (state.type, state.name) == (StateType.CANCELLED, "Declined")
    assert prefect_io.outcome_for_run(state) is Outcome.DECLINED
    assert prefect_io.OUTCOME_PREFECT_STATE[Outcome.DECLINED] == (state.type, state.name)

    own = prefect_io.submit_job(_spec("set_own_state", "v4-own"))
    state = _final(own.id)
    assert (state.type, state.name) == (StateType.COMPLETED, "Completed")


def test_v5_add_tags_self_keeps_existing_tags(contract: tuple[PrefectServer, Any]) -> None:
    """V5: a running flow adds a tag to its own run; ``update_flow_run`` replaces the list, so
    ``add_tags_self`` sends the union."""
    spec = _spec("tag", "v5")
    run = prefect_io.submit_job(spec)
    assert _final(run.id).type is StateType.COMPLETED
    tagged = prefect_io.find_runs([f"torca-host:{WORKER}"])
    assert [r.id for r in tagged] == [run.id]
    assert set(prefect_io.job_tags(spec)) <= set(tagged[0].tags)


def test_v6_variable_size_limit(contract: tuple[PrefectServer, Any]) -> None:
    """V6: variables hold at most 5000 bytes of compact JSON; names are ``[a-z0-9_-]``."""
    server, _ = contract
    four_kb = {"pad": "x" * (4096 - len('{"pad":""}'))}
    prefect_io.write_variable("torca_v6_4kb", four_kb)
    assert prefect_io.read_variable("torca_v6_4kb") == four_kb
    prefect_io.write_variable("torca_v6_4kb", {"pad": "y"})  # overwrite
    assert prefect_io.read_variable("torca_v6_4kb") == {"pad": "y"}
    assert prefect_io.delete_variable("torca_v6_4kb")
    assert not prefect_io.delete_variable("torca_v6_4kb")  # already gone
    with pytest.raises(prefect_io.VariableTooLarge):
        prefect_io.write_variable("torca_v6_16kb", {"pad": "x" * 16 * 1024})
    with pytest.raises(ValueError, match="may only hold"):
        prefect_io.write_variable("torca_V6", 1)

    # The server's own limit, bypassing every client-side check.
    limit = prefect_io.VARIABLE_MAX_BYTES
    for size, ok in ((limit, True), (limit + 1, False)):
        value = "x" * (size - 2)
        resp = httpx.post(
            f"{server.api_url}/variables/", json={"name": f"torca_v6_raw_{size}", "value": value}
        )
        assert (resp.status_code == 201) is ok, (size, resp.status_code, resp.text[:200])

    big = HostReport(
        host="Host V6",
        ts=datetime.now(UTC),
        accepting=True,
        slots=SlotInfo(limit=2, used=0),
        guards=[GuardStatus(name="disk_free", ok=True, detail="d" * 10_000)],
    )
    written = prefect_io.publish_host_report(big)
    assert written.compact_size() <= limit
    assert prefect_io.read_host_reports()["Host V6"] == written


def test_v7_worker_heartbeat(contract: tuple[PrefectServer, Any]) -> None:
    """V7: the worker list exposes ``last_heartbeat_time`` (what the reconciler reads)."""

    def seen() -> prefect_io.WorkerInfo | None:
        return next((w for w in prefect_io.list_workers(POOL) if w.name == WORKER), None)

    worker = wait_until(seen, RUN_TIMEOUT, what="worker in the pool")
    assert worker is not None
    assert worker.last_heartbeat_time is not None
    assert datetime.now(UTC) - worker.last_heartbeat_time < timedelta(minutes=2)
    assert worker.status == "ONLINE"
    assert worker.heartbeat_interval_seconds
    with pytest.raises(prefect_io.PrefectError):
        prefect_io.list_workers("no-such-pool")


def test_v11_killed_flow_process_is_crashed(contract: tuple[PrefectServer, Any]) -> None:
    """V11: SIGKILL of the flow-run process ends the run Crashed (read as ``infra_failure``)."""
    server, _ = contract
    run = prefect_io.submit_job(_spec("hang", "v11"))
    pid = _pid(server, run)
    os.kill(pid, signal.SIGKILL)
    state = _final(run.id, timeout=60)
    assert state.type is StateType.CRASHED
    history = prefect_io.get_run_history(run.id)
    assert prefect_io.outcome_for_run(state, history) is Outcome.INFRA_FAILURE


def test_v16_cancel_running_run(contract: tuple[PrefectServer, Any]) -> None:
    """V16: cancelling a running run sends SIGTERM; the flow's ``finally`` submits the report and
    the run ends Cancelled (or Crashed after Cancelling, which reads as ``cancelled``)."""
    server, _ = contract
    spec = _spec("cancel", "v16")
    run = prefect_io.submit_job(spec)
    _pid(server, run)
    wait_until(
        lambda: (s := prefect_io.get_run_state(run.id)) is not None and s.type is StateType.RUNNING,
        RUN_TIMEOUT,
        what="run to be Running",
    )
    started = time.monotonic()
    assert prefect_io.cancel_run(run.id)
    state = _final(run.id, timeout=60)
    assert time.monotonic() - started < 25, "SIGTERM should arrive well before the SIGKILL"
    history = prefect_io.get_run_history(run.id)
    assert StateType.CANCELLING in [s.type for s in history]
    assert prefect_io.outcome_for_run(state, history) is Outcome.CANCELLED
    reports = wait_until(
        lambda: prefect_io.find_runs([f"torca-report:{spec.job_key}"]),
        30,
        what="report run",
    )
    assert reports[0].parameters["result"]["outcome"] == "cancelled"


# ---------------------------------------------------------------------- prefect_io checks


def test_submit_job_idempotent(contract: tuple[PrefectServer, Any]) -> None:
    """Same key twice → same run id, on the real server (the double: unit tests)."""
    spec = _spec("complete", "idem")
    later = datetime.now(UTC) + timedelta(hours=1)
    first = prefect_io.submit_job(spec, scheduled_time=later)
    second = prefect_io.submit_job(_spec("fail", "idem"))
    assert second.id == first.id
    assert second.parameters["spec"]["prompt"] == "complete"
    assert first.idempotency_key == spec.job_key
    assert first.work_queue_name == "default@claude"
    assert first.name == f"{spec.project}:idem:r1"
    assert set(prefect_io.job_tags(spec)) <= set(first.tags)
    assert [r.id for r in prefect_io.find_runs([f"torca-key:{spec.job_key}"])] == [first.id]
    scheduled = prefect_io.find_runs(["torca-ticket:tickets/idem"], [StateType.SCHEDULED])
    assert [r.id for r in scheduled] == [first.id]
    queued = prefect_io.find_runs([], [StateType.SCHEDULED], queues=["default@claude"])
    assert first.id in [r.id for r in queued]
    assert prefect_io.find_runs([], [StateType.SCHEDULED], queues=["no-such-queue"]) == []

    # A run that has not started is cancelled at once.
    assert prefect_io.cancel_run(first.id)
    state = prefect_io.get_run_state(first.id)
    assert state is not None
    assert state.type is StateType.CANCELLED
    assert not prefect_io.cancel_run(first.id)
    assert prefect_io.find_runs(["torca-ticket:tickets/idem"], [StateType.SCHEDULED]) == []


def test_read_run_logs_and_newest_first(contract: tuple[PrefectServer, Any]) -> None:
    """What ``torca jobs`` reads: every log record in time order, and the newest runs first."""
    from prefect import get_client
    from prefect.client.schemas.actions import LogCreate

    later = datetime.now(UTC) + timedelta(hours=1)
    first = prefect_io.submit_job(_spec("complete", "logs-a"), scheduled_time=later)
    second = prefect_io.submit_job(
        _spec("complete", "logs-b"), scheduled_time=later + timedelta(hours=1)
    )
    # More than one page of the server's log endpoint, written newest first.
    records = [
        LogCreate(
            name="t",
            level=20,
            message=f"line {n}",
            timestamp=later + timedelta(seconds=n),
            flow_run_id=first.id,
        )
        for n in reversed(range(250))
    ]
    with get_client(sync_client=True) as client:
        client._client.post("/logs/", json=[r.model_dump(mode="json") for r in records])

    lines = prefect_io.read_run_logs(first.id)
    assert [line.message for line in lines] == [f"line {n}" for n in range(250)]
    assert prefect_io.read_run_logs(second.id) == []
    both = {first.id, second.id}
    newest = prefect_io.find_runs(["torca"], [StateType.SCHEDULED], newest_first=True)
    assert [r.id for r in newest if r.id in both] == [second.id, first.id]
    for run in (first, second):
        prefect_io.cancel_run(run.id)


def test_set_run_state_of_another_run(contract: tuple[PrefectServer, Any]) -> None:
    run = prefect_io.submit_job(
        _spec("complete", "set-state"), scheduled_time=datetime.now(UTC) + timedelta(hours=1)
    )
    crashed = prefect_io.TerminalState(StateType.CRASHED, "Crashed")
    assert prefect_io.set_run_state(run.id, crashed, force=True, message="orphan sweep")
    state = prefect_io.get_run_state(run.id)
    assert state is not None
    assert (state.type, state.message) == (StateType.CRASHED, "orphan sweep")
    with pytest.raises(prefect_io.RunNotFound):
        prefect_io.get_run_state("00000000-0000-4000-8000-000000000000")


def test_trigger_unknown_deployment(contract: tuple[PrefectServer, Any]) -> None:
    with pytest.raises(prefect_io.PrefectError, match="does not exist"):
        prefect_io.trigger("nope/nope")


_PAUSE_SCRIPT = textwrap.dedent(
    """
    import sys, time
    from datetime import UTC, datetime
    from torca import prefect_io
    from torca.model import Pause, PauseReason, PauseScope

    api_url, home, state_dir, index = sys.argv[1:5]
    prefect_io.configure(api_url, home, state_dir=state_dir, installation="ct01")

    def add(env):
        time.sleep(0.2)  # widen the read-modify-write window
        pause = Pause(scope=PauseScope.parse(f"project:p{index}"), reason=PauseReason.MANUAL,
                      since=datetime.now(UTC), set_by="test")
        return env.model_copy(update={"pauses": [*env.pauses, pause]})

    prefect_io.update_pauses(add)
    """
)


def test_update_pauses_concurrent(contract: tuple[PrefectServer, Any], tmp_path: Path) -> None:
    """8 processes each add one pause under the file lock → 8 pauses."""
    server, _ = contract
    state_dir = prefect_io._target().state_dir
    assert state_dir is not None
    script = tmp_path / "add_pause.py"
    script.write_text(_PAUSE_SCRIPT)
    env = prefect_io.isolated_env(server.api_url, tmp_path / "home")
    procs = [
        subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                str(script),
                server.api_url,
                str(tmp_path / "home"),
                str(state_dir),
                str(i),
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        for i in range(8)
    ]
    for proc in procs:
        out, _ = proc.communicate(timeout=120)
        assert proc.returncode == 0, out.decode(errors="replace")[-2000:]
    pauses = prefect_io.read_pauses().pauses
    assert sorted(str(p.scope) for p in pauses) == sorted(f"project:p{i}" for i in range(8))


@pytest.fixture
def unconfigured() -> Iterator[None]:
    """Restore the module's configuration after a test that points ``prefect_io`` elsewhere."""
    saved = prefect_io._target_cache
    try:
        yield
    finally:
        prefect_io._target_cache = saved


def test_unreachable_api_raises_prefect_unavailable(
    contract: tuple[PrefectServer, Any], tmp_path: Path, unconfigured: None
) -> None:
    """No server (connection refused) and a server that never answers both raise
    ``PrefectUnavailable`` within the configured timeout."""
    closed = free_port()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as silent:
        silent.bind(("127.0.0.1", 0))
        silent.listen(16)  # accepts connections in the backlog, never answers
        silent_port = silent.getsockname()[1]
        for port in (closed, silent_port):
            prefect_io._target_cache = prefect_io._Target(
                api_url=f"http://127.0.0.1:{port}/api",
                home=tmp_path,
                timeout_s=3.0,
                state_dir=tmp_path,
                installation=None,
            )
            started = time.monotonic()
            with pytest.raises(prefect_io.PrefectUnavailable, match="not reachable within 3 s"):
                prefect_io.read_variable("torca_pauses")
            assert time.monotonic() - started < 3.0 + 1.5, port
        started = time.monotonic()
        with pytest.raises(prefect_io.PrefectUnavailable):
            prefect_io.get_run_state("00000000-0000-4000-8000-000000000000", timeout_s=2.0)
        assert time.monotonic() - started < 2.0 + 1.5


_ISOLATION_SCRIPT = textwrap.dedent(
    """
    import json, os, sys
    from torca import prefect_io

    api_url, home = sys.argv[1:3]
    before = {k: v for k, v in os.environ.items() if k.startswith("PREFECT_")}
    prefect_io.configure(api_url, home, timeout_s=10)
    prefect_io.write_variable("torca_isolation", {"ok": True})
    value = prefect_io.read_variable("torca_isolation")

    from prefect.settings import get_current_settings
    settings = get_current_settings()
    print(json.dumps({
        "before": sorted(before),
        "after": {k: v for k, v in os.environ.items() if k.startswith("PREFECT_")},
        "value": value,
        "settings_api_url": settings.api.url,
        "settings_home": str(settings.home),
    }))
    """
)


def test_isolation_ignores_user_profile(
    contract: tuple[PrefectServer, Any], tmp_path: Path
) -> None:
    """A planted ``~/.prefect/profiles.toml``, ``PREFECT_API_URL`` and ``PREFECT_SERVER_API_PORT``
    are never used: no connection reaches the planted address."""
    server, _ = contract
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as trap:
        trap.bind(("127.0.0.1", 0))
        trap.listen(16)
        trap.setblocking(False)
        trap_port = trap.getsockname()[1]
        trap_url = f"http://127.0.0.1:{trap_port}/api"

        user_home = tmp_path / "user-home"
        (user_home / ".prefect").mkdir(parents=True)
        (user_home / ".prefect" / "profiles.toml").write_text(
            textwrap.dedent(
                f"""
                active = "planted"

                [profiles.planted]
                PREFECT_API_URL = "{trap_url}"
                PREFECT_API_KEY = "pnu_FAKE_planted_key"
                """
            )
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith(("PREFECT_", "TORCA_"))}
        env.update(
            {
                "HOME": str(user_home),
                "PREFECT_API_URL": trap_url,
                "PREFECT_SERVER_API_PORT": str(trap_port),
                "PREFECT_PROFILE": "planted",
            }
        )
        script = tmp_path / "isolation.py"
        script.write_text(_ISOLATION_SCRIPT)
        torca_home = tmp_path / "torca-prefect"
        out = subprocess.run(  # noqa: S603
            [sys.executable, str(script), server.api_url, str(torca_home)],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert out.returncode == 0, out.stderr[-3000:]
        seen = json.loads(out.stdout.strip().splitlines()[-1])

        with pytest.raises(BlockingIOError):
            trap.accept()  # nothing ever connected to the planted address

    assert {"PREFECT_API_URL", "PREFECT_SERVER_API_PORT", "PREFECT_PROFILE"} <= set(seen["before"])
    assert seen["after"] == {
        "PREFECT_API_URL": server.api_url,
        "PREFECT_HOME": str(torca_home),
        "PREFECT_PROFILES_PATH": str(torca_home / "profiles.toml"),
    }
    assert seen["value"] == {"ok": True}
    assert seen["settings_api_url"] == server.api_url
    assert seen["settings_home"] == str(torca_home)
    assert not (user_home / ".prefect" / "storage").exists()


def test_delete_worker_and_server_date(contract: tuple[PrefectServer, Any]) -> None:
    """``hosts forget`` deletes a worker record; the clock guard needs a ``Date`` header."""
    server, _ = contract
    url = f"{server.api_url}/work_pools/{POOL}/workers/heartbeat"
    httpx.post(url, json={"name": "gone"}, timeout=10).raise_for_status()
    assert prefect_io.delete_worker(POOL, "gone")
    assert not prefect_io.delete_worker(POOL, "gone")
    assert "gone" not in {w.name for w in prefect_io.list_workers(POOL)}
    assert httpx.head(server.api_url, timeout=5).headers.get("date")
