"""Chaos C9 (SPEC §12.2, §9.3): the Bridge is down while jobs finish; an outage only delays work.

Two tickets run on the workers. ``TORCA_FAULTS`` holds each job for :data:`HOLD_S` right after its
push (``job.after_push``), so the test can stop ``torca bridge run`` (intake, report and reconcile
are served there) while both jobs are still running. The workers keep going: each job opens its
pull request, submits its report run (key ``report:<job_key>``) and ends Completed; the report
runs wait, Scheduled, with nobody to run them. When the Bridge is started again, every report is
processed exactly once (the reconciler's own report for a run with no processed report, J11, is
the same idempotency key): one result comment per ticket, one ``job.finished`` event per job, no
second run, and both tickets ``in_review``.

The stop is a SIGTERM to the Bridge's process tree. A control run cut off by it may keep its
deployment concurrency slot until Prefect's lease on it ends (see C7), so the wait after the
restart allows for that.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import sys
from collections import Counter

import pytest

from tests.chaos.conftest import ChaosStack
from torca import prefect_io
from torca.core.reconcile import RepairKind
from torca.core.report import FINISHED_EVENT
from torca.model import job_key
from torca.prefect_io import StateType
from torca.testing import faults
from torca.testing.prefect_harness import wait_until

HOLD_S = 20
"""How long each job waits after its push: time enough to stop the Bridge before it reports."""

RECOVERY_S = 480.0
"""Lease of a control run cut off by the stop (300 s) plus a report pass (as in C7)."""

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(900),
]

_DONE = [StateType.COMPLETED, StateType.FAILED, StateType.CANCELLED, StateType.CRASHED]


def _key(ticket: int, run: int = 1) -> str:
    return job_key("e2e", "tickets", str(ticket), run)


def _comments(stack: ChaosStack) -> Counter[int]:
    """Number of comments per ticket in the Bridge's store."""
    db = stack.root / "bridge" / "data" / "torca.db"
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        rows = conn.execute("SELECT ticket_id FROM ticket_events WHERE kind = 'comment'")
        return Counter(int(r[0]) for r in rows)


def test_c9_reports_processed_after_restart(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    hold = {faults.ENV_VAR: json.dumps({"job.after_push": f"sleep:{HOLD_S}"})}
    for name in ("worker-1", "worker-2"):
        stack.process_env[name] = hold
    stack.start()

    tickets = [stack.add("first during the outage"), stack.add("second during the outage")]
    keys = [_key(t) for t in tickets]

    # Both jobs pushed and are held: stop the Bridge before either can report.
    wait_until(lambda: len(stack.branches()) == 3, 120, interval=0.5, what="both pushes")
    stack.processes["bridge"].stop()
    assert stack.processes["bridge"].poll() is not None

    def jobs_done() -> bool:
        return all(prefect_io.find_runs([prefect_io.key_tag(k)], _DONE) for k in keys)

    wait_until(jobs_done, HOLD_S + 120, interval=1.0, what="both job runs to end")
    for key in keys:
        (run,) = prefect_io.find_runs([prefect_io.key_tag(key)])
        assert run.state is not None
        assert run.state.type == StateType.COMPLETED, (key, run.state)
        reports = prefect_io.find_runs([prefect_io.report_tag(key)])
        assert len(reports) == 1, [(r.name, r.state) for r in reports]
        assert reports[0].state is not None
        assert reports[0].state.type not in _DONE, reports[0].state  # nobody ran it
    # Nothing was written back while the Bridge was down.
    assert stack.events(FINISHED_EVENT) == []
    assert not _comments(stack)
    assert len(stack.forge.pull_requests()) == 2  # the workers did their part

    stack.restart("bridge")
    stack.wait_state(tickets, "in_review", timeout=RECOVERY_S)

    # Every report processed once.
    finished = [e["job_key"] for e in stack.events(FINISHED_EVENT)]
    assert sorted(finished) == sorted(keys), finished
    assert _comments(stack) == Counter(dict.fromkeys(tickets, 1)), _comments(stack)
    for ticket, key in zip(tickets, keys, strict=True):
        shown = stack.show(ticket)
        assert (shown["runs"], shown["attempts"], shown["infra_failures"]) == (1, 1, 0), shown
        assert len(prefect_io.find_runs([prefect_io.key_tag(key)])) == 1
        reports = prefect_io.find_runs([prefect_io.report_tag(key)])
        assert len(reports) == 1, [(r.name, r.state) for r in reports]
        assert reports[0].state is not None
        assert reports[0].state.type == StateType.COMPLETED, reports[0].state
        assert prefect_io.find_runs([prefect_io.key_tag(_key(ticket, 2))]) == []
    branches = sorted(stack.show(t)["branch"] for t in tickets)
    assert sorted(p["head"] for p in stack.forge.pull_requests()) == branches
    # The outage was not taken for a lost host or a lost run.
    assert stack.events(f"reconcile.{RepairKind.LEASE}") == []
