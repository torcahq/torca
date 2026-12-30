"""``torca worker drain --wait`` next to a real Watchkeeper and Prefect server."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from torca_testing.prefect_harness import PrefectServer, pid_alive, wait_until

from tests.integration.test_watchkeeper import (
    _report,
    _route_queues,
    _setup,
    _torca,
    configured,
)
from torca.contracts.hostreport import HostReport

__all__ = ["configured"]  # fixture shared with test_watchkeeper


def _write_job(job: Path, phase: str) -> None:
    now = datetime.now(UTC).isoformat()
    job.mkdir(parents=True, exist_ok=True)
    meta = {"job_key": "torca:it01:job-1", "phase": phase, "created_at": now, "updated_at": now}
    (job / "meta.json").write_text(json.dumps(meta))


def test_drain_wait_returns_after_running_jobs(configured: PrefectServer, tmp_path: Path) -> None:
    asyncio.run(_route_queues(configured))
    env = _setup(tmp_path, configured)
    child_state = tmp_path / "xdg-state" / "torca" / "worker-child.json"
    job = tmp_path / "scratch" / "jobs" / "job-1"
    log = (tmp_path / "watchkeeper.log").open("wb")
    keeper = subprocess.Popen(  # noqa: S603 - our own CLI
        [*_torca(), "--verbose", "worker", "run"],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    waiter: subprocess.Popen[bytes] | None = None
    try:

        def report_where(accepting: bool, draining: bool) -> HostReport | None:
            report = _report()
            same = report.accepting is accepting and report.draining is draining
            return report if same else None

        wait_until(child_state.exists, timeout=90, interval=1)
        wait_until(lambda: report_where(True, False), timeout=60, interval=1)
        child_pid = json.loads(child_state.read_text())["pgid"]
        _write_job(job, "agent_running")  # after start-up, which would mark it lost

        waiter = subprocess.Popen(  # noqa: S603 - our own CLI
            [*_torca(), "worker", "drain", "--wait", "--timeout", "2m"], env=env
        )
        report = wait_until(lambda: report_where(False, True), timeout=30, interval=1)
        assert report is not None
        assert report.slots.used == report.slots.limit
        assert waiter.poll() is None
        assert pid_alive(child_pid)

        _write_job(job, "reported")
        assert waiter.wait(timeout=60) == 0
        wait_until(lambda: not pid_alive(child_pid), timeout=60, interval=0.5)

        subprocess.run(  # noqa: S603 - our own CLI
            [*_torca(), "worker", "drain", "--undrain"], env=env, check=True, timeout=60
        )
        wait_until(lambda: report_where(True, False), timeout=90, interval=1)
    finally:
        if waiter is not None and waiter.poll() is None:
            waiter.kill()
            waiter.wait()
        if keeper.poll() is None:
            keeper.send_signal(signal.SIGTERM)
            try:
                keeper.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(keeper.pid, signal.SIGKILL)
                keeper.wait()
        log.close()
