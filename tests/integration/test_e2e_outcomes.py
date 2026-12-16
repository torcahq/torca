"""End to end: what each way a job can end does to its ticket."""

from __future__ import annotations

import sys
from collections.abc import Iterator

import pytest

from tests.integration.torca_e2e_stack import Stack, running_stack
from torca.testing.prefect_harness import PrefectServer

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Stack]:
    with running_stack(prefect_server, tmp_path_factory.mktemp("e2e")) as running:
        yield running


@pytest.mark.parametrize(
    ("script", "state", "runs", "attempts"),
    [
        ("success", "in_review", 1, 1),
        ("no_changes", "blocked", 1, 1),
        ("task_failed", "blocked", 1, 1),
        # The agent process dies in run r1; run r2 succeeds (checked further down).
        ("crash(exit=137, runs=1)", "in_review", 2, 1),
    ],
    ids=["success", "no_changes", "task_failed", "crash_then_success"],
)
def test_outcomes_e2e(stack: Stack, script: str, state: str, runs: int, attempts: int) -> None:
    ticket = stack.add(f"outcome {script}", script=script)
    if script.startswith("crash"):
        # After the crash and before r2 ends, only the infra counter has moved (the backoff
        # between the runs is 6 s). A counted attempt then resets it.
        held = stack.wait_for(ticket, lambda t: t["infra_failures"] == 1, "the infra count to be 1")
        assert held["attempts"] == 0, held
        assert held["state"] not in ("blocked", "in_review"), held
    stack.wait_state([ticket], state)
    shown = stack.show(ticket)
    assert shown["state"] == state, shown
    assert shown["runs"] == runs
    assert shown["attempts"] == attempts
    assert shown["infra_failures"] == 0
    if state == "in_review":
        assert shown["branch"]
        assert shown["pr_url"]
    else:
        assert not shown["pr_url"]
