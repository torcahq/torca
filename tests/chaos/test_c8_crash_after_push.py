"""Chaos C8 (SPEC §12.2, §9.2): a worker dies right after it pushed the result branch.

Worker 2 runs with ``TORCA_FAULTS={"job.after_push": "kill"}``: the job flow pushes the run's
branch and then SIGKILLs its own process group (the flow run and nothing else; the Watchkeeper and
its Prefect worker live on), before the pull request and before the report. Prefect marks the run
Crashed (V11) and the reconciler's missing-report repair (c) creates its report run.

The ticket is in project ``rare`` (route ``special``), which only Worker 2 serves, so the job is
sure to hit the fault. Once the branch is pushed and the run has crashed, Worker 2 is started again
without the fault, as its service unit would after a crash, so that a second run (if any) ends
cleanly instead of being killed again.

What SPEC §12.2 wants: the synthesised report finds the pushed branch, the ticket is ``in_review``
with that branch recorded once, and the work is not done a second time.

Release 1 does not do that: :meth:`torca.core.reconcile._Pass._missing_report` builds its result
with :meth:`~torca.core.reconcile._Pass._report`, which is always ``infra_failure`` with no
``branch``, so the report flow queues the ticket for another run. The test is ``xfail`` strictly
until that is fixed.
"""

from __future__ import annotations

import json
import sys

import pytest

from tests.chaos.conftest import ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.core.job import AFTER_PUSH_FAULT
from torca.core.reconcile import RepairKind
from torca.model import job_key
from torca.prefect_io import StateType
from torca.testing import faults
from torca.testing.prefect_harness import wait_until

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

VICTIM = WORKERS[1]
"""Worker 2, the only worker on route ``special`` (project ``rare``)."""

RECOVERY_S = 240.0
"""Crash detection, ``report_grace_s``, a reconcile pass and the report (plus a retry, today)."""


def _key(ticket: int, run: int) -> str:
    return job_key("e2e", "tickets", str(ticket), run)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "GAP: reconcile repair (c) (core/reconcile.py, _Pass._missing_report via _Pass._report) "
        "synthesises an infra_failure result without looking for the run's pushed branch, so the "
        "ticket is retried instead of going to in_review with that branch"
    ),
)
def test_c8_synthesised_report_links_branch(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    stack.process_env[VICTIM] = {faults.ENV_VAR: json.dumps({AFTER_PUSH_FAULT: "kill"})}
    stack.start()

    ticket = stack.add("pushed, then the worker died", "rare", script="success")
    key = _key(ticket, 1)

    def pushed() -> list[str]:
        return [b for b in stack.branches() if b != "main"]

    branches = wait_until(pushed, 150, interval=1.0, what="the run's branch to be pushed")
    assert len(branches) == 1, branches
    pushed_branch = branches[0]

    def crashed() -> bool:
        runs = prefect_io.find_runs([prefect_io.key_tag(key)])
        return any(r.state is not None and r.state.type == StateType.CRASHED for r in runs)

    wait_until(crashed, 120, interval=1.0, what=f"the job run of {key} to end Crashed")
    # The kill came before the pull request.
    assert stack.forge.pull_requests() == []

    # The worker comes back without the fault.
    stack.kill_host(VICTIM)
    stack.process_env[VICTIM] = {}
    stack.restart(VICTIM)

    stack.wait_state([ticket], "in_review", timeout=RECOVERY_S)
    done = stack.show(ticket)

    # The reconciler created the missing report, once.
    repairs = stack.events(f"reconcile.{RepairKind.REPORT_MISSING}")
    assert [e["job_key"] for e in repairs] == [key], repairs

    # The work was not done again: one run, its branch recorded, no other branch pushed.
    assert done["runs"] == 1, done
    assert done["branch"] == pushed_branch, done
    assert done["infra_failures"] == 0, done
    assert [b for b in stack.branches() if b != "main"] == [pushed_branch]
    assert prefect_io.find_runs([prefect_io.key_tag(_key(ticket, 2))]) == []
