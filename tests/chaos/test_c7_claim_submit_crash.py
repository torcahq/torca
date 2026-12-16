"""Chaos C7 (SPEC §12.2, §9.3): intake dies between the claim and the submit.

The Bridge runs with ``TORCA_FAULTS={"intake.after_claim": "kill"}``: the intake pass claims the
ticket and then SIGKILLs its own process group before it submits the job run. The ticket is left
``claimed`` with no job run. The reconciler finds the orphan claim after ``claim_grace_s`` and
submits the job with the same key, once; the ticket then completes.

The fault kills the whole ``torca bridge run`` (served flow runs share its process group), so the
test starts it again, as its service unit would. A control run that was going on at the kill keeps
its deployment concurrency slot until Prefect's lease on it ends (the flow engine renews it for
300 s), so the restarted Bridge may wait that long before its next intake or reconcile pass: the
waits below allow for it.
"""

from __future__ import annotations

import json
import sys

import pytest

from tests.chaos.conftest import ChaosStack
from torca import prefect_io
from torca.core.intake import AFTER_CLAIM
from torca.core.reconcile import RepairKind
from torca.model import job_key
from torca.testing import faults

RECOVERY_S = 480.0
"""Lease of a killed control run (300 s) plus the claim grace, a reconcile pass and the job."""

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(900),
]


def test_c7_orphan_claim_submitted_once(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    stack.process_env["bridge"] = {faults.ENV_VAR: json.dumps({AFTER_CLAIM: "kill"})}
    stack.start()

    ticket = stack.add("claimed, never submitted")
    claimed = stack.wait_for(ticket, lambda t: t["state"] == "claimed", "the claim")
    assert claimed["runs"] == 1, claimed

    key = job_key("e2e", "tickets", str(ticket), 1)
    bridge = stack.processes["bridge"]
    bridge.wait(timeout=30)  # the kill took the whole `bridge run` down
    assert prefect_io.find_runs([prefect_io.key_tag(key)]) == []
    stack.process_env["bridge"] = {}
    stack.restart("bridge")

    stack.wait_state([ticket], "in_review", timeout=RECOVERY_S)
    done = stack.show(ticket)
    assert done["runs"] == 1, done
    assert done["attempts"] == 1, done
    assert done["infra_failures"] == 0, done

    # One job run for the key, submitted by the reconciler; one pull request.
    runs = prefect_io.find_runs([prefect_io.key_tag(key)])
    assert len(runs) == 1, [(r.id, r.name, r.tags) for r in runs]
    repairs = stack.events(f"reconcile.{RepairKind.ORPHAN_CLAIM}")
    assert [e["job_key"] for e in repairs] == [key]
    assert stack.events("job.submitted") == []  # intake never got to submit it
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]
