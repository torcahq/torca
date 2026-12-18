"""Chaos C12 (SPEC §12.2, §9.1 ``declined`` row): a worker that always declines.

One worker; its job pre-flight always refuses the job: its ``allowed_repos`` names another
repository than the project's. The Watchkeeper checks no job, so the host stays accepting, intake
keeps offering it the ticket, and every run is declined with a counted reason.

A decline because of a pause is not used here: since Release 2 it counts nowhere and parks the
ticket in ``ready`` until the pause is lifted (``policy.decide``; unit tests in ``test_policy.py``
and ``test_report.py``), so it can never reach ``max_declines``.

Expected (``[retry] max_declines = 3``, ``decline_delay_s = 6``): exactly three declined runs, each
next run scheduled ``decline_delay_s`` ± 30 % after the previous decline (no busy loop). The third
decline is an ``infra_failure`` for :func:`torca.policy.decide` ("``declined`` up to
``max_declines``, then it is an ``infra_failure``"); with ``infra_backoff = []`` that leaves no
infra retry, so the ticket ends ``blocked`` (T8 "infra retries exhausted") and no fourth run is
created.
"""

from __future__ import annotations

import itertools
import json
import sys
import time
import tomllib
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.chaos.conftest import ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.model import job_key
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

MAX_DECLINES = 3
DECLINE_DELAY_S = 6
OTHER_REPO = "/nonexistent/c12-other-repo"
"""The only repository the worker allows: not the project's, so its pre-flight declines."""
WORKER = WORKERS[0]


class OneWorkerStack(ChaosStack):
    """:class:`ChaosStack` with a single worker and the C12 retry settings."""

    def write_config(self) -> None:
        super().write_config()
        data: dict[str, Any] = tomllib.loads(self.config.read_text(encoding="utf-8"))
        data["retry"] = {
            "max_declines": MAX_DECLINES,
            "decline_delay_s": DECLINE_DELAY_S,
            "infra_backoff": [],
        }
        self.config.write_text(tomli_w.dumps(data), encoding="utf-8")

    def write_host(self, name: str) -> Path:
        path = super().write_host(name)
        data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
        data["allowed_repos"] = [OTHER_REPO]
        path.write_text(tomli_w.dumps(data), encoding="utf-8")
        return path

    def start(self) -> None:
        self.seed_repo_if_needed()
        self.write_config()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self._spawn(WORKER, ["worker", "run"], self.root / WORKER, self.write_host(WORKER))
        wait_until(self._worker_reported, 90, what=f"{WORKER} to report")

    def _worker_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        return any(h["host"] == WORKER and h["accepting"] and not h["stale"] for h in hosts)


def _runs(ticket: int, run: int) -> list[prefect_io.RunInfo]:
    return prefect_io.find_runs([prefect_io.key_tag(job_key("e2e", "tickets", str(ticket), run))])


@pytest.fixture
def one_worker_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[OneWorkerStack]:
    """As ``chaos_stack``, with one worker that allows no repository of the projects."""
    stack = OneWorkerStack(prefect_server, tmp_path)
    prefect_io.configure(
        prefect_server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
    )
    try:
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()


def test_c12_max_declines_released_no_busy_loop(one_worker_stack: OneWorkerStack) -> None:
    stack = one_worker_stack
    stack.start()
    ticket = stack.add("declined on every run")
    stack.wait_state([ticket], "blocked", timeout=240)
    blocked_at = time.monotonic()
    shown = stack.show(ticket)
    assert shown["runs"] == MAX_DECLINES, shown
    assert shown["attempts"] == 0, shown
    assert shown["infra_failures"] == 1, shown

    # Exactly `max_declines` runs, each ended Cancelled/Declined by the job's pre-flight.
    declined_at: list[datetime] = []
    for run in range(1, MAX_DECLINES + 1):
        found = _runs(ticket, run)
        assert [r.state.name if r.state else None for r in found] == ["Declined"], (run, found)
        state = found[0].state
        assert state is not None
        assert state.timestamp is not None
        declined_at.append(state.timestamp)

    # No busy loop: the next run waits `decline_delay_s` - 30 % at least after a decline.
    gaps = [(b - a).total_seconds() for a, b in itertools.pairwise(declined_at)]
    assert all(g >= DECLINE_DELAY_S * 0.7 for g in gaps), gaps

    # What `policy.decide` says today: declines 1 and 2 requeue (`declined`), the third is an
    # `infra_failure`; with no infra backoff left the ticket is blocked.
    finished = [e for e in stack.events("job.finished") if e["ticket_id"] == ticket]
    data = [json.loads(e["data_json"]) for e in finished]
    assert [d["outcome"] for d in data] == ["declined"] * MAX_DECLINES, data
    assert not [d for d in data if d.get("decline_reason")], data  # counted, not a pause
    assert [d["decided"] for d in data] == ["declined", "declined", "infra_failure"], data
    assert [d["target"] for d in data][-1] == "blocked", data

    # Released: no further run for 3 x decline_delay_s.
    time.sleep(max(0.0, 3 * DECLINE_DELAY_S - (time.monotonic() - blocked_at)))
    assert _runs(ticket, MAX_DECLINES + 1) == []
    assert stack.show(ticket)["runs"] == MAX_DECLINES
    assert stack.tickets()[ticket]["state"] == "blocked"
    assert "blocked" in stack.notices()
