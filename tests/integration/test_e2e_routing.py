"""End to end: a route that needs a capability runs only on the worker that declares it, and a
ticket for a runner only on a worker that has that runner."""

from __future__ import annotations

import sys
from collections.abc import Iterator

import pytest

from tests.integration.torca_e2e_stack import CAPABILITY, CODEX, WORKERS, Stack, running_stack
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


def test_capability_routing(stack: Stack) -> None:
    # Project "rare" uses route "special", which requires the capability of Worker 2 alone.
    special = [stack.add(f"special {n}", "rare") for n in range(6)]
    stack.wait_state(special, "in_review", timeout=200)
    # Then six for the default route, which either worker can run (two slots each).
    generic = [stack.add(f"generic {n}", "web") for n in range(6)]
    stack.wait_state(generic, "in_review", timeout=200)

    ran_special = {stack.hosts_of(i)[0] for i in special}
    assert ran_special == {WORKERS[1]}, f"route needing {CAPABILITY!r} ran on {ran_special}"
    ran_generic = {stack.hosts_of(i)[0] for i in generic}
    # Which worker wins each claim depends on timing: on a busy CI runner one worker can take all
    # six. Routing is proven by the special route above; here only known workers may run them.
    assert ran_generic <= set(WORKERS), f"the default route ran on {ran_generic}"


def test_codex_ticket_only_on_codex_host(stack: Stack) -> None:
    # Project "coded" uses runner "codex" (route "default"): its queue is `default@codex`, and only
    # Worker 2 has Codex, so only Worker 2 polls that queue. The stub Codex changes no file, so
    # the test waits for the job to be taken, not for a pull request.
    coded = [stack.add(f"coded {n}", "coded") for n in range(4)]
    for ticket in coded:
        stack.wait_for(ticket, lambda shown: stack.hosts_of(shown["id"]), f"#{ticket} taken")

    ran = {host for i in coded for host in stack.hosts_of(i)}
    assert ran == {WORKERS[1]}, f"tickets for runner {CODEX!r} ran on {ran}"
