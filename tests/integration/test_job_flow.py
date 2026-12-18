"""The ``job`` flow on a real Prefect server and process worker (SPEC §8.5, §8.7, §9.2).

The job deployment runs the real entrypoint ``torca.flows.job:job`` with the fake runner and the
fake publisher; the report deployment runs a stand-in flow from this module that only records the
results it gets.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from prefect import flow

from torca import prefect_io
from torca.contracts.jobspec import JobSpec
from torca.flows.job import FAKE_PUBLISHER_ROOT_VAR, host_tag
from torca.host.workspace import job_dir_name
from torca.model import Outcome
from torca.prefect_io import RunInfo, StateInfo, StateType
from torca.testing.fake_publisher import FakePublisher
from torca.testing.prefect_harness import PrefectServer, pid_alive, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

HERE = Path(__file__).resolve().parent
MODULE = Path(__file__).stem
POOL = "torca-jobflow"
WORKER = "jobflow-w1"
HOST = "it-host"
INSTALLATION = "jf01"
SLUG = "example-org/web"
RUN_TIMEOUT = 120.0
GIT = shutil.which("git") or "git"


# ------------------------------------------------------------------------------ stand-in report


@flow(name="report", persist_result=False)
def report(result: dict[str, Any]) -> str:
    """Records the result it got, nothing else."""
    scratch = Path(os.environ["TORCA_SCRATCH_DIR"])
    scratch.mkdir(parents=True, exist_ok=True)
    with (scratch / "reports.jsonl").open("a") as fh:
        fh.write(json.dumps(result) + "\n")
    return str(result["outcome"])


# ---------------------------------------------------------------------------------- fixtures


async def _deploy(server: PrefectServer) -> None:
    from prefect.client.schemas.actions import WorkPoolCreate

    async with server.client() as client:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        for full_name, entrypoint in (
            (prefect_io.JOB_DEPLOYMENT, prefect_io.JOB_ENTRYPOINT),
            (prefect_io.REPORT_DEPLOYMENT, f"{MODULE}:report"),
        ):
            flow_name, dep_name = full_name.split("/")
            flow_id = await client.create_flow_from_name(flow_name)
            await client.create_deployment(
                flow_id=flow_id,
                name=dep_name,
                entrypoint=entrypoint,
                work_pool_name=POOL,
                pull_steps=[],
            )


def _git(cwd: Path, *args: str) -> str:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(cwd),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


class Env:
    def __init__(self, server: PrefectServer, root: Path) -> None:
        self.server = server
        self.root = root
        self.forge = FakePublisher(root / "forge")
        self.scratch = root / "scratch"
        self.reports_dir = server.home / "scratch" / WORKER

    def reports(self) -> list[dict[str, Any]]:
        path = self.reports_dir / "reports.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]

    def report_for(self, job_key: str) -> dict[str, Any]:
        def find() -> dict[str, Any] | None:
            return next((r for r in self.reports() if r["job_key"] == job_key), None)

        found = wait_until(find, RUN_TIMEOUT, what=f"report of {job_key}")
        assert found is not None
        return found


def _seed(forge: FakePublisher, root: Path) -> None:
    forge.create_repo(SLUG)
    seed = root / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "push", "-q", forge.remote_url(SLUG), "main")


@pytest.fixture(scope="module")
def jobflow(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Env]:
    """``prefect_io`` configured, both deployments, a seeded fake forge and one worker."""
    root = tmp_path_factory.mktemp("jobflow")
    env = Env(prefect_server, root)
    _seed(env.forge, root)
    config = root / "config"
    config.mkdir()
    host_toml = f"""
name = "{HOST}"
scratch = "{env.scratch}"
limit = 2
slots = "fixed"
allowed_repos = ["{env.forge.remote_url(SLUG)}"]

[guards]
min_free_disk_gb = 0
min_free_ram_gb = 0
max_load_per_cpu = "off"
busy_above_pct = "off"
"""
    (config / "host.toml").write_text(host_toml)
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
        installation=INSTALLATION,
    )
    try:
        asyncio.run(_deploy(prefect_server))
        prefect_server.start_worker(
            POOL,
            name=WORKER,
            extra_env={
                "PYTHONPATH": str(HERE),
                prefect_io.API_URL_VAR: prefect_server.api_url,
                prefect_io.HOME_VAR: str(prefect_server.home / "client"),
                "TORCA_CONFIG_DIR": str(config),
                "XDG_STATE_HOME": str(root / "xdg-state"),
                "TORCA_DATA_DIR": str(root / "data"),
                FAKE_PUBLISHER_ROOT_VAR: str(env.forge.root),
            },
        )
        yield env
    finally:
        prefect_io.reset()


def _spec(env: Env, item: str, script: str, **over: Any) -> JobSpec:
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": INSTALLATION,
        "job_key": f"torca:{INSTALLATION}:tickets:{item}:r1",
        "item": {"tracker": "tickets", "id": item, "title": f"Ticket {item}"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": env.forge.remote_url(SLUG), "base_branch": "main", "slug": SLUG},
        "branch": f"torca/{item}-ticket/r1",
        "prompt": f"Do it.\n\ntorca-fake: {script}\n",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 120}},
        "publish": {"publisher": "fake"},
    }
    data.update(over)
    return JobSpec.model_validate(data)


def _final(run: RunInfo, timeout: float = RUN_TIMEOUT) -> StateInfo:
    def done() -> StateInfo | None:
        state = prefect_io.get_run_state(run.id)
        return state if state is not None and state.type.is_final else None

    state = wait_until(done, timeout, what=f"run {run.id} to end")
    assert state is not None
    return state


def _report_run(job_key: str) -> RunInfo:
    def find() -> RunInfo | None:
        runs = prefect_io.find_runs([f"torca-report:{job_key}"])
        return runs[0] if runs else None

    run = wait_until(find, RUN_TIMEOUT, what=f"report run of {job_key}")
    assert run is not None
    return run


# ------------------------------------------------------------------------------------- tests


def test_job_flow_success_publishes(jobflow: Env) -> None:
    """Walking skeleton step 6: success → pushed branch, pull request, Completed, host tag."""
    spec = _spec(jobflow, "s1", "success")
    run = prefect_io.submit_job(spec)
    state = _final(run)
    assert (state.type, state.name) == (StateType.COMPLETED, "Completed"), state.message

    got = jobflow.report_for(spec.job_key)
    assert got["outcome"] == Outcome.SUCCESS.value
    assert got["branch"] == spec.branch
    assert got["run_ref"] == run.id
    assert got["host"] == HOST
    prs = jobflow.forge.pull_requests()
    assert [p["head"] for p in prs] == [spec.branch]
    assert got["pr_url"] == prs[0]["url"]
    tagged = prefect_io.find_runs([host_tag(HOST)])
    assert run.id in [r.id for r in tagged]


def test_job_flow_terminal_states(jobflow: Env) -> None:
    """``task_failed`` → Failed with a report run keyed ``report:<job_key>``; quota → Cancelled
    named ``Deferred``."""
    failed = _spec(jobflow, "t1", "task_failed")
    quota = _spec(jobflow, "t2", "quota(resets_in=600)")
    failed_run = prefect_io.submit_job(failed)
    quota_run = prefect_io.submit_job(quota)

    state = _final(failed_run)
    assert (state.type, state.name) == (StateType.FAILED, "Failed")
    report_run = _report_run(failed.job_key)
    assert report_run.idempotency_key == prefect_io.report_key(failed.job_key)
    assert _final(report_run).type is StateType.COMPLETED
    assert jobflow.report_for(failed.job_key)["outcome"] == Outcome.TASK_FAILED.value

    state = _final(quota_run)
    assert (state.type, state.name) == (StateType.CANCELLED, "Deferred")
    assert prefect_io.outcome_for_run(state) is Outcome.QUOTA_EXHAUSTED
    got = jobflow.report_for(quota.job_key)
    assert got["outcome"] == Outcome.QUOTA_EXHAUSTED.value
    assert got["quota"]["resets_at"]
    heads = {p["head"] for p in jobflow.forge.pull_requests()}
    assert failed.branch not in heads
    assert quota.branch not in heads


def test_decline_per_v4(jobflow: Env) -> None:
    """V4 failed, so a decline ends the run Cancelled/``Declined`` and reports ``declined``
    (``docs/prefect-notes.md``): here the repository is not in ``allowed_repos``."""
    other = jobflow.root / "other.git"
    _git(jobflow.root, "init", "-q", "--bare", str(other))
    spec = _spec(
        jobflow,
        "d1",
        "success",
        repo={"url": other.as_uri(), "base_branch": "main", "slug": "example-org/other"},
    )
    run = prefect_io.submit_job(spec)
    state = _final(run)
    assert (state.type, state.name) == (StateType.CANCELLED, "Declined")
    assert prefect_io.outcome_for_run(state) is Outcome.DECLINED
    got = jobflow.report_for(spec.job_key)
    assert got["outcome"] == Outcome.DECLINED.value
    assert "allowed_repos" in got["detail"]
    assert not (jobflow.scratch / "jobs" / job_dir_name(spec.job_key)).exists()


def test_cancel_kills_agent_and_reports_cancelled(jobflow: Env) -> None:
    """V16: a Prefect cancel ends the run Cancelled, reports ``cancelled`` and kills the agent."""
    spec = _spec(jobflow, "c1", "hang(300)")
    run = prefect_io.submit_job(spec)
    meta = jobflow.scratch / "jobs" / job_dir_name(spec.job_key) / "meta.json"

    def agent_pgid() -> int | None:
        try:
            pgid = json.loads(meta.read_text()).get("pgid")
        except (OSError, ValueError):
            return None
        return pgid if isinstance(pgid, int) else None

    pgid = wait_until(agent_pgid, RUN_TIMEOUT, what="the agent to start")
    assert pgid is not None
    assert pid_alive(pgid)
    assert prefect_io.cancel_run(run.id)

    state = _final(run)
    assert state.type is StateType.CANCELLED, state
    assert jobflow.report_for(spec.job_key)["outcome"] == Outcome.CANCELLED.value
    assert wait_until(lambda: not pid_alive(pgid), 30, what="the agent group to die")
