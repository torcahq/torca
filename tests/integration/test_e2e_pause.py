"""End to end: ``pause`` stops intake, ``intake --dry-run`` says why, ``resume`` restores it;
a fix job pushes onto an existing branch."""

from __future__ import annotations

import sys
import time
from collections.abc import Iterator

import pytest

from tests.integration.torca_e2e_stack import SLUG, Stack, git, running_stack
from torca.testing.prefect_harness import PrefectServer

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]


class PauseStack(Stack):
    """The e2e stack with a long infra backoff: the run after a crash starts late enough for the
    test to set a pause before it, also on a busy CI machine (6 s was not always enough)."""

    INFRA_BACKOFF = (30, 30, 30)


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Stack]:
    root = tmp_path_factory.mktemp("e2e")
    with running_stack(prefect_server, root, PauseStack) as running:
        yield running


def test_pause_resume_and_dry_run_e2e(stack: Stack) -> None:
    stack.cli("pause", "all", "--reason", "e2e test")
    tickets = [stack.add(f"paused {n}") for n in range(2)]
    stack.cli("intake", "--now")
    time.sleep(8)  # several intake passes (poll interval 2 s)
    assert {t["state"] for t in stack.tickets().values()} == {"ready"}
    assert stack.forge.pull_requests() == []

    dry = stack.cli("intake", "--dry-run").stdout
    for ticket in tickets:
        line = next(ln for ln in dry.splitlines() if ln.startswith(f"tickets/{ticket} "))
        assert "would start" not in line
        assert line.split(maxsplit=1)[1].strip(), f"no reason for ticket {ticket}"

    stack.cli("resume")
    stack.wait_state(tickets, "in_review")
    assert len(stack.forge.pull_requests()) == len(tickets)


def test_scheduled_run_of_a_paused_project_waits_e2e(stack: Stack) -> None:
    """A worker declines the run scheduled before the pause; nothing counts against the ticket."""
    # r1 crashes, so r2 is scheduled 30 s later (PauseStack): time to pause the project first.
    ticket = stack.add("scheduled before the pause", script="crash(exit=137, runs=1)")
    stack.wait_for(ticket, lambda t: t["runs"] == 2, "the second run to be scheduled")
    stack.cli("pause", "project:web", "--reason", "e2e test")

    stack.wait_for(ticket, lambda t: t["state"] == "ready", "the decline")
    time.sleep(8)  # several intake passes (poll interval 2 s)
    held = stack.show(ticket)
    assert (held["state"], held["runs"], held["attempts"]) == ("ready", 2, 0), held
    assert held["infra_failures"] == 1, held  # from the crash only
    # The reason is stored at the end of a pass, which takes longer than 8 s on a busy CI machine.
    held = stack.wait_for(ticket, lambda t: t["waiting_code"] == "paused", "the stored reason")
    assert held["waiting"] == "paused: project:web until resumed", held

    stack.cli("resume", "project:web")
    stack.wait_state([ticket], "in_review")


def test_start_ref_push_to_e2e(stack: Stack) -> None:
    # A first ticket makes branch B and its pull request.
    first = stack.add("first change")
    branch = stack.wait_state([first], "in_review")[first]["branch"]
    remote = stack.forge.remote_path(SLUG)
    before = git(remote, "rev-parse", branch)
    pulls = [p for p in stack.forge.pull_requests() if p["head"] == branch]
    assert len(pulls) == 1

    # A fix ticket starts from B and pushes onto B: a fast-forward, and no second pull request.
    fix = stack.add("fix it", "web", "--start-ref", branch, "--push-to", branch)
    stack.wait_for(fix, lambda t: t["state"] != "ready" and t["runs"] >= 1, "the fix job to start")
    done = stack.wait_for(
        fix, lambda t: t["state"] in ("in_review", "done", "blocked"), "the fix job to end"
    )
    assert done["state"] != "blocked", done
    after = git(remote, "rev-parse", branch)
    assert after != before
    assert git(remote, "merge-base", "--is-ancestor", before, after) == ""
    assert git(remote, "rev-list", "--count", f"{before}..{after}") == "1"
    assert [p for p in stack.forge.pull_requests() if p["head"] == branch] == pulls
    assert len(stack.forge.pull_requests()) >= 1
