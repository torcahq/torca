"""End to end: a ticket becomes a pushed branch, a pull request record and ``in_review``."""

from __future__ import annotations

import sys
from collections.abc import Iterator

import pytest

from tests.integration.torca_e2e_stack import SLUG, Stack, git, running_stack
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


def test_e2e_ticket_to_in_review(stack: Stack) -> None:
    ticket = stack.add("Add a greeting")
    done = stack.wait_state([ticket], "in_review")[ticket]
    assert done["branch"], done
    assert done["pr_url"], done

    # The branch is in the bare repository, with the fake agent's commit on top of main.
    assert done["branch"] in stack.branches()
    remote = stack.forge.remote_path(SLUG)
    assert git(remote, "rev-list", "--count", f"main..{done['branch']}") == "1"

    # One pull request record, for that branch, and the ticket points at it.
    records = stack.forge.pull_requests()
    assert [r["head"] for r in records] == [done["branch"]]
    assert records[0]["url"] == done["pr_url"]
    assert records[0]["base"] == "main"
    assert stack.hosts_of(ticket) in (["worker-1"], ["worker-2"])
