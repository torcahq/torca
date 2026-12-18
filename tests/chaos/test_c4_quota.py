"""Chaos C4 (SPEC §12.2, §3.5): the runner's quota runs out.

The first run of a ticket ends ``quota_exhausted`` (fake runner ``quota(resets_in=5)``). The report
flow pauses the runner's quota account until the reset: ``account:fake/main`` (provider ``fake``,
account ``main``; every runner on the account waits, docs/accounts.md). It puts the ticket back to
``ready`` without using an attempt; the reconciler lifts the pause when it ends and sends
``resumed``; the next run succeeds.

The fake runner plays the same script in every run, so once the first run is claimed (its prompt
is then fixed) the test changes the ticket's body to ``success`` for the later runs: the quota came
back.
"""

from __future__ import annotations

import contextlib
import sqlite3
import sys
import time

import pytest

from tests.chaos.conftest import ChaosStack
from torca import prefect_io
from torca.model import job_key
from torca.testing.prefect_harness import scaled

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

SCOPE = "account:fake/main"
WATCH_S = 150.0


def _ticket_row(stack: ChaosStack, ticket: int) -> tuple[str, int]:
    db = stack.root / "bridge" / "data" / "torca.db"
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        row = conn.execute("SELECT state, runs FROM tickets WHERE id = ?", (ticket,)).fetchone()
    return str(row[0]), int(row[1])


def _state_moves(stack: ChaosStack, ticket: int) -> list[str]:
    """The ticket's state changes, as recorded in its history."""
    db = stack.root / "bridge" / "data" / "torca.db"
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        rows = conn.execute(
            "SELECT data_json FROM ticket_events WHERE ticket_id = ? AND kind = 'state'",
            (ticket,),
        ).fetchall()
    return [str(r[0]) for r in rows]


def test_c4_quota_pause_resume(chaos_stack: ChaosStack) -> None:
    stack = chaos_stack
    stack.start()
    ticket = stack.add("quota on the first run", script="quota(resets_in=5)")

    # Watch the ticket and the pauses closely: the pause lasts a few seconds only.
    states: list[str] = []
    paused = lifted = edited = False
    deadline = time.monotonic() + scaled(WATCH_S)
    while not (edited and paused and lifted):
        assert time.monotonic() < deadline, (states, paused, lifted, stack.diagnose([ticket]))
        state, runs = _ticket_row(stack, ticket)
        if not states or states[-1] != state:
            states.append(state)
        if runs >= 1 and not edited:
            stack.set_body(ticket, "torca-fake: success\n")
            edited = True
        scopes = [str(p.scope) for p in prefect_io.read_pauses().pauses]
        if SCOPE in scopes:
            paused = True
        elif paused:
            lifted = True
        time.sleep(0.2)

    stack.wait_state([ticket], "in_review")
    done = stack.show(ticket)
    assert "blocked" not in states, states
    moves = _state_moves(stack, ticket)
    assert not [m for m in moves if "blocked" in m], moves
    # r1 hit the quota and the last run succeeded. A run in between may have been declined by the
    # host's pause guard if the worker's view of the pauses lags the reconciler's resume. The
    # report writes the pause before the ticket is `ready` (unit test in test_report.py), so
    # intake does not claim into the pause. A decline uses no attempt.
    assert done["runs"] >= 2, done
    for run in range(2, done["runs"]):
        found = prefect_io.find_runs(
            [prefect_io.key_tag(job_key("e2e", "tickets", str(ticket), run))]
        )
        assert [r.state.name if r.state else None for r in found] == ["Declined"], (run, found)
    assert done["attempts"] == 1, done
    assert done["infra_failures"] == 0, done
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]
    assert SCOPE not in stack.pause_scopes()

    notices = stack.notices()
    assert notices.count("quota_pause") == 1, notices
    assert notices.count("resumed") == 1, notices
    assert notices.index("quota_pause") < notices.index("resumed"), notices
