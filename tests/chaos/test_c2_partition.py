"""Chaos C2 (SPEC §12.2, §9.2): one worker is cut off from Prefect while its job runs.

Each worker reaches Prefect through its own :class:`~torca.testing.net_proxy.TcpProxy`
(``host.toml`` ``[bridge] api_url`` points through it). A ticket runs ``emit_secret``, the fake
runner's one script whose agent is a real process that commits; ``TORCA_FAULTS`` makes that agent
sleep :data:`AGENT_SLEEP_S` first, so the job is still working when the network comes back. Then:

1. the proxy of the worker that runs it (A) is blocked: A's heartbeat and host report stop, and
   A's job cannot reach the API either;
2. after ``lease_timeout_s`` the reconciler sets A's run Crashed and requeues the ticket; the next
   run (plain ``success``) finishes on the other worker (B), whose result branch is pushed;
3. A's proxy is unblocked while A's agent still sleeps; when the agent has committed, the fencing
   check right before the push reads the run's state, finds it Crashed and stops: no push, no
   report, and A's workspace is kept.
"""

from __future__ import annotations

import json
import sys
import time
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.chaos.conftest import HEARTBEAT_S, LEASE_TIMEOUT_S, ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.core.reconcile import RepairKind
from torca.host.workspace import job_dir_name
from torca.model import job_key
from torca.prefect_io import StateType
from torca.testing import faults
from torca.testing.net_proxy import TcpProxy
from torca.testing.prefect_harness import PrefectServer, wait_until

AGENT_SLEEP_S = 90
"""How long A's agent sleeps before it commits: past the lease, the requeue and B's whole run."""

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]


class PartitionStack(ChaosStack):
    """:class:`ChaosStack` whose workers reach Prefect each through a proxy of their own."""

    def __init__(self, server: PrefectServer, root: Path) -> None:
        super().__init__(server, root)
        self.proxies = {name: TcpProxy.for_url(server.api_url) for name in WORKERS}

    def write_host(self, name: str) -> Path:
        path = super().write_host(name)
        data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
        data["bridge"]["api_url"] = self.proxies[name].url_for(self.server.api_url)
        path.write_text(tomli_w.dumps(data), encoding="utf-8")
        return path

    def stop(self) -> None:
        try:
            super().stop()
        finally:
            for proxy in self.proxies.values():
                proxy.close()


@pytest.fixture
def partition_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[PartitionStack]:
    """As ``chaos_stack``, with a proxy in front of each worker."""
    stack = PartitionStack(prefect_server, tmp_path)
    prefect_io.configure(
        prefect_server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
    )
    try:
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()


def _key(ticket: int, run: int) -> str:
    return job_key("e2e", "tickets", str(ticket), run)


def _meta(stack: ChaosStack, host: str, key: str) -> dict[str, Any]:
    path = stack.root / host / "scratch" / "jobs" / job_dir_name(key) / "meta.json"
    if not path.exists():
        return {}
    data: dict[str, Any] = json.loads(path.read_text() or "{}")
    return data


def _running_host(key: str) -> str:
    runs = prefect_io.find_runs([prefect_io.key_tag(key)], [StateType.RUNNING])
    hosts = [
        t.removeprefix(prefect_io.HOST_TAG_PREFIX)
        for r in runs
        for t in r.tags
        if t.startswith(prefect_io.HOST_TAG_PREFIX)
    ]
    return hosts[0] if hosts else ""


def test_c2_fenced_no_push(partition_stack: PartitionStack) -> None:
    stack = partition_stack
    for name in WORKERS:
        stack.process_env[name] = {
            faults.ENV_VAR: json.dumps({"fake_agent.start": f"sleep:{AGENT_SLEEP_S}"})
        }
    stack.start()
    assert all(p.connections for p in stack.proxies.values()), stack.proxies

    ticket = stack.add("partitioned worker", script="emit_secret")
    first = _key(ticket, 1)
    victim = wait_until(
        lambda: _running_host(first), 120, interval=1.0, what="the first run to start on a worker"
    )
    survivor = next(w for w in WORKERS if w != victim)
    wait_until(
        lambda: _meta(stack, victim, first).get("pgid"),
        60,
        interval=0.5,
        what=f"the agent of {first} to start on {victim}",
    )
    agent_started = time.monotonic()
    # Every later run succeeds at once (intake builds a run's prompt when it claims the run).
    stack.set_body(ticket, "torca-fake: success\n")

    # 1. Cut the victim off. 2. The lease runs out, the ticket is requeued and B finishes it.
    stack.proxies[victim].block()
    blocked_at = time.monotonic()
    stack.wait_for(ticket, lambda t: t["infra_failures"] == 1 or t["runs"] >= 2, "the lost run")
    assert time.monotonic() - blocked_at >= LEASE_TIMEOUT_S - HEARTBEAT_S

    stack.wait_state([ticket], "in_review")
    done = stack.show(ticket)
    assert done["runs"] == 2, done
    assert done["attempts"] == 1, done  # the lost run used no attempt
    assert stack.hosts_of(ticket) == [victim, survivor]
    assert done["branch"] in stack.branches(), stack.branches()
    leases = stack.events(f"reconcile.{RepairKind.LEASE}")
    assert [e["job_key"] for e in leases] == [first]

    # 3. The network comes back while A's agent is still working.
    assert time.monotonic() - agent_started < AGENT_SLEEP_S, "B took longer than A's agent"
    assert not _meta(stack, victim, first).get("outcome"), _meta(stack, victim, first)
    stack.proxies[victim].unblock()

    def job_ended() -> dict[str, Any]:
        meta = _meta(stack, victim, first)
        return meta if meta.get("outcome") else {}  # {} is falsy

    ended = wait_until(
        job_ended,
        AGENT_SLEEP_S + 120,
        interval=1.0,
        what=f"the job {first} on {victim} to end",
    )
    assert ended.get("fenced") is True, ended
    assert ended.get("report_delivered") is False, ended
    log = stack.processes[victim].log()
    assert "fenced: the run is CRASHED" in log, log[-3000:]

    # No push from A: main and B's result branch only, one pull request (B's).
    assert sorted(stack.branches()) == sorted(["main", done["branch"]]), stack.branches()
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]
    # A's workspace is kept, with A's commit in it.
    workspace = stack.root / victim / "scratch" / "jobs" / job_dir_name(first) / "repo"
    assert workspace.is_dir(), list(workspace.parent.iterdir())

    # A's run stays Crashed (set by the reconciler) and the ticket is not touched by it.
    runs = prefect_io.find_runs([prefect_io.key_tag(first)])
    assert len(runs) == 1
    assert runs[0].state is not None
    assert runs[0].state.type == StateType.CRASHED, runs[0].state
    after = stack.show(ticket)
    assert (after["state"], after["runs"], after["attempts"]) == ("in_review", 2, 1), after
