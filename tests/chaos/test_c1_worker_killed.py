"""Chaos C1 (SPEC §12.2, §3.4): a worker is killed while its job runs.

A ticket runs ``hang`` on one worker (the victim). Then:

- ``test_c1_lease_requeue``: the victim is killed (every process group of its ``torca worker
  run`` tree: the Watchkeeper, its Prefect worker, the job flow run and the agent) and stays down.
  Its heartbeat and host report age past ``lease_timeout_s`` (10 s), the reconciler sets the run
  Crashed and reports it as ``host lost``; the retry runs on the other worker.
- ``test_c1_orphan_sweep``: only the Watchkeeper's process group is killed, and the Watchkeeper is
  started again at once. At start it kills the process groups its previous instance left (the
  Prefect worker child and the agent) and its orphan sweep sets the run Crashed.

Either way: the ticket ends ``in_review`` after one more run, with exactly one pull request, and
the lost run does not use up an attempt.
"""

from __future__ import annotations

import json
import sys
import time

import pytest

from tests.chaos.conftest import HEARTBEAT_S, LEASE_TIMEOUT_S, ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.core.reconcile import RepairKind
from torca.model import job_key
from torca.prefect_io import StateType
from torca.testing.prefect_harness import wait_until

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]


def _key(ticket: int, run: int) -> str:
    return job_key("e2e", "tickets", str(ticket), run)


def _hang_on_a_worker(stack: ChaosStack) -> tuple[int, str, str]:
    """Start a ``hang`` job and wait until its agent runs; return ticket, victim and survivor."""
    stack.start()
    ticket = stack.add("hangs until killed", script="hang(600)")
    key = _key(ticket, 1)

    def victim() -> str:
        runs = prefect_io.find_runs([prefect_io.key_tag(key)], [StateType.RUNNING])
        hosts = [
            t.removeprefix(prefect_io.HOST_TAG_PREFIX)
            for r in runs
            for t in r.tags
            if t.startswith(prefect_io.HOST_TAG_PREFIX)
        ]
        return hosts[0] if hosts else ""

    host = wait_until(victim, 120, interval=1.0, what="the hang job to run on a worker")

    def agent_started() -> bool:
        for meta in (stack.root / host / "scratch").glob("jobs/*/meta.json"):
            data = json.loads(meta.read_text() or "{}")
            if data.get("pgid") and not data.get("outcome"):
                return True
        return False

    wait_until(agent_started, 60, interval=0.5, what=f"the agent of {key} to start on {host}")
    # The script holds for every run; the run after the loss should succeed.
    stack.set_body(ticket, "torca-fake: success\n")
    survivor = next(w for w in WORKERS if w != host)
    return ticket, host, survivor


def _requeued_and_done(stack: ChaosStack, ticket: int) -> dict[str, object]:
    """Check the in-between state (one infra failure, no attempt) and the end state."""
    held = stack.wait_for(
        ticket, lambda t: t["infra_failures"] == 1 or t["runs"] >= 2, "the lost run to be counted"
    )
    assert held["attempts"] == 0, held
    assert held["state"] not in ("blocked", "in_review"), held

    stack.wait_state([ticket], "in_review")
    done = stack.show(ticket)
    assert done["runs"] == 2, done
    assert done["attempts"] == 1, done  # the success; the lost run used no attempt
    assert done["infra_failures"] == 0, done
    # Exactly one pull request, for the branch of the second run.
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]
    assert len(stack.branches()) == 2, stack.branches()  # main and that branch

    first = prefect_io.find_runs([prefect_io.key_tag(_key(ticket, 1))])
    assert len(first) == 1
    assert first[0].state is not None
    assert first[0].state.type == StateType.CRASHED, first[0].state
    return done


def test_c1_lease_requeue(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    ticket, victim, survivor = _hang_on_a_worker(stack)

    stack.kill_host(victim)
    killed_at = time.monotonic()

    # Not before the lease has run out: the reconciler waits for lease_timeout_s of silence.
    stack.wait_for(ticket, lambda t: t["infra_failures"] == 1 or t["runs"] >= 2, "the lost run")
    assert time.monotonic() - killed_at >= LEASE_TIMEOUT_S - HEARTBEAT_S

    _requeued_and_done(stack, ticket)
    assert stack.hosts_of(ticket) == [victim, survivor]
    leases = stack.events(f"reconcile.{RepairKind.LEASE}")
    assert [e["job_key"] for e in leases] == [_key(ticket, 1)]
    assert stack.notices().count("host_offline") == 1, stack.notices()


def test_c1_orphan_sweep(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    ticket, victim, _survivor = _hang_on_a_worker(stack)

    stack.kill_watchkeeper(victim)
    restarted = stack.restart(victim)

    _requeued_and_done(stack, ticket)
    assert stack.hosts_of(ticket)[0] == victim
    log = restarted.log()
    assert "killed surviving process group" in log, log[-3000:]
    # r1 ends Crashed either way (checked in `_requeued_and_done`): by the restarted Watchkeeper's
    # orphan sweep, or by Prefect's process worker, which can end its run itself on the SIGTERM
    # before the sweep looks; then the sweep finds nothing and logs nothing.
    if "orphan sweep:" in log:
        assert "orphan sweep: 1 run(s) set to Crashed" in log, log[-3000:]
    # The restart path, not the lease: the host never went silent.
    assert stack.events(f"reconcile.{RepairKind.LEASE}") == []
