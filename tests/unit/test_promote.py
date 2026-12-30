"""What is left of promote: ``last_finished`` (``torca review`` reads it)."""

from __future__ import annotations

from pathlib import Path

import pytest

from torca.core.report import FINISHED_EVENT
from torca.model import ItemState
from torca.promote import last_finished
from torca.store import DB_NAME, Store, Ticket

BRANCH = "torca/1-fix-login/r1"


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME)


def _ticket(store: Store) -> Ticket:
    ticket, _ = store.add_ticket(project="app", title="Fix login", created_by="cli:tester")
    with store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ? WHERE id = ?",
            (ItemState.IN_REVIEW.value, BRANCH, ticket.id),
        )
    found = store.get_ticket(ticket.id)
    assert found is not None
    return found


def _finished(store: Store, ticket_id: int, *, passed: bool, branch: str = BRANCH) -> None:
    store.append_event(
        FINISHED_EVENT,
        dedup_key=f"report:{ticket_id}:{branch}:{passed}",
        ticket_id=ticket_id,
        data={
            "branch": branch,
            "verify_ran": True,
            "verify_passed": passed,
            "summary_md": "Did it.",
        },
    )


def test_last_finished_takes_newest_of_branch(store: Store) -> None:
    ticket = _ticket(store)
    assert last_finished(store, ticket) is None
    _finished(store, 1, passed=False)
    _finished(store, 1, passed=True)
    _finished(store, 1, passed=False, branch="torca/1-fix-login/r2")
    data = last_finished(store, ticket)
    assert data is not None
    assert data["verify_passed"] is True
