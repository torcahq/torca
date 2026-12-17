"""Chaos C10 (SPEC §12.2, §4 rule 4, §8.1): a worker speaks another contract major.

Worker 1 is skewed: a ``sitecustomize`` module on its ``PYTHONPATH`` (set through the harness's
per-process environment, so every Python process of its tree, the job flow run included, loads it)
makes :class:`~torca.host.guards.SchemaGuard` speak contract major ``CONTRACT_MAJOR + 1``. The rest
of the worker is unchanged, so it still reports, looks accepting and takes jobs from the pool; the
Bridge and Worker 2 are normal.

While Worker 2 is down, a ticket is added: Worker 1 takes its runs and declines each one (the
SchemaGuard fails), the report flow counts the declines and queues the next run number after
``decline_delay_s``. Once two declines are in, Worker 2 is started again and completes a run.

Checks: every run before the last is ``Declined`` on Worker 1 with a contract-major reason, the
last ran on Worker 2 and the ticket is ``in_review`` with one attempt and no infra failure; the
declines are recorded as ``declined`` results; and they are spaced by the decline backoff, not a
busy loop.
"""

from __future__ import annotations

import itertools
import json
import sys
import textwrap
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
from torca.contracts.base import CONTRACT_MAJOR
from torca.model import job_key
from torca.prefect_io import StateType
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(900),
]

SKEWED, NORMAL = WORKERS
DECLINE_DELAY_S = 6
"""``[retry] decline_delay_s``: the next run comes 6 s ± 30 % after a decline."""
MAX_DECLINES = 20
"""``[retry] max_declines``: high enough that Worker 1 winning the pool a few times in a row after
Worker 2 is back does not turn the declines into an ``infra_failure``."""
DECLINES_BEFORE_NORMAL = 2

SITECUSTOMIZE = textwrap.dedent(
    f"""\
    # Written by tests/chaos/test_c10_version_skew.py: this worker's SchemaGuard speaks another
    # contract major than the Bridge.
    import re

    import torca.contracts.base as _base
    import torca.host.guards as _guards

    _SKEWED = {CONTRACT_MAJOR + 1}


    def _check_schema(value, name):
        match = re.fullmatch(r"torca\\.([a-z][a-z0-9_]*)/([0-9]+)", str(value))
        if match is None or match.group(1) != name:
            raise ValueError(f"malformed schema {{value!r}}")
        major = int(match.group(2))
        if major != _SKEWED:
            raise _base.ContractVersionError(name, major, _SKEWED)
        return major


    _guards.check_schema = _check_schema
    _guards.CONTRACT_MAJOR = _SKEWED
    """
)


class SkewStack(ChaosStack):
    """:class:`ChaosStack` with a short decline backoff."""

    def write_config(self) -> None:
        super().write_config()
        data: dict[str, Any] = tomllib.loads(self.config.read_text(encoding="utf-8"))
        data["retry"]["decline_delay_s"] = DECLINE_DELAY_S
        data["retry"]["max_declines"] = MAX_DECLINES
        self.config.write_text(tomli_w.dumps(data), encoding="utf-8")


@pytest.fixture
def skew_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[SkewStack]:
    """As ``chaos_stack``, with :class:`SkewStack`."""
    stack = SkewStack(prefect_server, tmp_path)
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


def _declined_results(stack: ChaosStack, ticket: int) -> list[dict[str, Any]]:
    """``job.finished`` events of the ticket with outcome ``declined``, in order."""
    out = []
    for event in stack.events("job.finished"):
        data = json.loads(event["data_json"])
        if event["ticket_id"] == ticket and data.get("outcome") == "declined":
            out.append(event)
    return out


def _flow_logs(run_id: str) -> list[str]:
    from prefect import get_client
    from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId

    flt = LogFilter(flow_run_id=LogFilterFlowRunId(any_=[run_id]))
    with get_client(sync_client=True) as client:
        return [log.message for log in client.read_logs(log_filter=flt, limit=200)]


def test_c10_declined_then_completed_elsewhere(skew_stack: SkewStack, tmp_path: Path) -> None:
    stack = skew_stack
    site = tmp_path / "skew-site"
    site.mkdir()
    (site / "sitecustomize.py").write_text(SITECUSTOMIZE, encoding="utf-8")
    stack.process_env[SKEWED] = {"PYTHONPATH": str(site)}
    stack.start()

    # Worker 2 is down until Worker 1 has declined twice.
    stack.kill_host(NORMAL)
    ticket = stack.add("declined by the skewed worker", script="success")
    started = time.monotonic()
    wait_until(
        lambda: len(_declined_results(stack, ticket)) >= DECLINES_BEFORE_NORMAL,
        180,
        interval=1.0,
        what=f"{DECLINES_BEFORE_NORMAL} declines by {SKEWED}",
    )
    stack.restart(NORMAL)

    stack.wait_state([ticket], "in_review", timeout=300)
    elapsed = time.monotonic() - started
    done = stack.show(ticket)
    runs = int(done["runs"])
    declines = _declined_results(stack, ticket)

    # Declined by the skewed worker, completed by the normal one.
    hosts = stack.hosts_of(ticket)
    assert hosts == [SKEWED] * (runs - 1) + [NORMAL], hosts
    assert len(declines) == runs - 1 >= DECLINES_BEFORE_NORMAL, (declines, done)
    assert {json.loads(e["data_json"])["host"] for e in declines} == {SKEWED}, declines
    assert done["attempts"] == 1, done  # declines use no attempt
    assert done["infra_failures"] == 0, done
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]

    for run in range(1, runs):
        found = prefect_io.find_runs([prefect_io.key_tag(_key(ticket, run))])
        assert len(found) == 1, (run, found)
        state = found[0].state
        assert state is not None, run
        assert state.name == "Declined", (run, state)
        reason = [m for m in _flow_logs(found[0].id) if "declined (" in m]
        assert reason, (run, _flow_logs(found[0].id))
        assert f"speaks major {CONTRACT_MAJOR + 1}" in reason[0], reason
        assert "schema:" in reason[0], reason  # the SchemaGuard
    last = prefect_io.find_runs([prefect_io.key_tag(_key(ticket, runs))])
    assert [r.state.type if r.state else None for r in last] == [StateType.COMPLETED], last

    # No busy loop: each decline waits out the decline backoff (at least 70 % of the delay)
    # before the next run number.
    stamps = [datetime.fromisoformat(e["ts"]) for e in declines]
    gaps = [(b - a).total_seconds() for a, b in itertools.pairwise(stamps)]
    assert all(g >= DECLINE_DELAY_S * 0.7 - 1 for g in gaps), gaps
    assert runs - 1 <= elapsed / (DECLINE_DELAY_S * 0.7) + 1, (runs, elapsed)
