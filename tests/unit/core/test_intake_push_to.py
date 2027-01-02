"""Tickets that push onto the same branch run one after another."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.unit.core.test_intake import INSTALLATION, Env
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.core.intake import intake_pass
from torca.model import ItemState


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    e = Env(tmp_path, monkeypatch)
    e.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                "api2": {"repo": "git@example.org:acme/api.git", "publisher": "github"},
                "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
            },
        }
    )
    e.host(limit=5)
    return e


def _set(env: Env, ref: ItemRef, state: ItemState, branch: str | None = None) -> None:
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ? WHERE id = ?", (state.value, branch, ref.id)
        )


def _selected(env: Env) -> list[ItemRef]:
    return [c.item.ref for c in intake_pass(env.deps(), dry_run=True).selected]


def test_two_ready_tickets_one_starts_then_the_other(env: Env) -> None:
    first = env.add("fix 1", push_to="feat")
    second = env.add("fix 2", push_to="feat")

    done = intake_pass(env.deps(), dry_run=True)
    assert [c.item.ref for c in done.selected] == [first]
    assert done.waiting[second] == f"waits for ticket {first.id}, which pushes onto feat"
    assert done.reasons[second].code == "push_to"
    assert done.reasons[second].args == {"ticket": first.id, "branch": "feat"}

    done = intake_pass(env.deps())
    assert [c.item.ref for c in done.selected] == [first]
    # Still held while the first runs, between passes.
    assert _selected(env) == []
    _set(env, first, ItemState.IN_REVIEW)
    assert _selected(env) == [second]


def test_running_owner_of_the_branch_holds_a_fix_in_review_does_not(env: Env) -> None:
    owner = env.add("feature")
    fix = env.add("fix", push_to="refs/heads/torca/feat")
    _set(env, owner, ItemState.RUNNING, branch="torca/feat")
    done = intake_pass(env.deps(), dry_run=True)
    assert done.selected == []
    assert done.waiting[fix] == f"waits for ticket {owner.id}, which pushes onto torca/feat"
    _set(env, owner, ItemState.IN_REVIEW, branch="torca/feat")
    assert _selected(env) == [fix]


@pytest.mark.parametrize("state", [ItemState.CLAIMED, ItemState.RUNNING, ItemState.RETRY])
def test_states_that_hold(env: Env, state: ItemState) -> None:
    holder = env.add("holder", push_to="feat")
    _set(env, holder, state)
    other = env.add("other", push_to="refs/heads/feat")
    done = intake_pass(env.deps(), dry_run=True)
    assert done.selected == []
    assert done.reasons[other].code == "push_to"


@pytest.mark.parametrize(
    "state",
    [
        ItemState.IN_REVIEW,
        ItemState.BLOCKED,
        ItemState.DONE,
        ItemState.CANCELLED,
        ItemState.HELD,
    ],
)
def test_states_that_let_go(env: Env, state: ItemState) -> None:
    holder = env.add("holder", push_to="feat")
    _set(env, holder, state)
    other = env.add("other", push_to="feat")
    assert other in _selected(env)


def test_not_affected(env: Env) -> None:
    a = env.add("a", push_to="feat")
    b = env.add("b", push_to="other-branch")
    c = env.add("c", project="web", push_to="feat")
    d = env.add("d")
    e = env.add("e")
    assert _selected(env) == [a, b, c, d, e]


def test_other_profile_of_one_repository_address_waits(env: Env) -> None:
    first = env.add("a", push_to="feat")
    second = env.add("b", project="api2", push_to="feat")
    done = intake_pass(env.deps(), dry_run=True)
    assert [c.item.ref for c in done.selected] == [first]
    assert done.reasons[second].code == "push_to"


def test_a_review_with_a_push_to_neither_waits_nor_holds(env: Env) -> None:
    """The store may hold such a ticket (an older version, an edit); it pushes nothing."""
    review = env.add("review", push_to="feat")
    with env.store.transaction() as db:
        db.execute("UPDATE tickets SET delivers = 'review' WHERE id = ?", (review.id,))
    fix = env.add("fix", push_to="feat")
    assert _selected(env) == [review, fix]
    _set(env, review, ItemState.RUNNING)
    assert _selected(env) == [fix]
    _set(env, review, ItemState.READY)
    _set(env, fix, ItemState.RUNNING)
    assert _selected(env) == [review]
