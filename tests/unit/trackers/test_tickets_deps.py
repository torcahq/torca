"""Ticket dependencies and per-ticket overrides of torca tickets."""

from pathlib import Path
from typing import Any

import pytest

from torca import store as store_module
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.model import ItemState, TicketOverrides, WorkItem
from torca.store import DB_NAME, DependencyCycle, Store, Ticket, UnknownPrerequisite
from torca.trackers.tickets import TicketsTracker


@pytest.fixture
def tracker(tmp_path: Path) -> TicketsTracker:
    return TicketsTracker(store=Store(tmp_path / DB_NAME))


def add(tracker: TicketsTracker, title: str = "Do it", **kwargs: Any) -> Ticket:
    return tracker.store.add_ticket(
        project="api", title=title, created_by="cli:octo-maintainer", **kwargs
    )[0]


def item(tracker: TicketsTracker, ticket: Ticket) -> WorkItem:
    found = tracker.get(ItemRef(tracker="tickets", id=str(ticket.id)))
    assert found is not None
    return found


def ready(tracker: TicketsTracker, limit: int = 100) -> list[str]:
    return [i.title for i in tracker.list_ready(limit)]


def finish(tracker: TicketsTracker, ticket: Ticket, *states: ItemState) -> None:
    found = item(tracker, ticket)
    assert tracker.claim(found, f"c{ticket.id}", found.next_run).ok
    for state in (ItemState.RUNNING, *states):
        tracker.set_state(found.ref, state)


def test_waits_for_prerequisites(tracker: TicketsTracker) -> None:
    first = add(tracker, "first")
    second = add(tracker, "second")
    add(tracker, "both", after=[first.id, second.id], priority=90)
    assert ready(tracker) == ["first", "second"]
    # The waiting ticket has the highest priority but must not use up the limit.
    assert ready(tracker, 1) == ["first"]

    finish(tracker, first, ItemState.IN_REVIEW)
    finish(tracker, second, ItemState.IN_REVIEW, ItemState.DONE)
    assert ready(tracker) == []  # in_review is not enough
    tracker.set_state(item(tracker, first).ref, ItemState.DONE)
    assert ready(tracker) == ["both"]


@pytest.mark.parametrize("state", [ItemState.CANCELLED, ItemState.BLOCKED])
def test_unfinished_prerequisite_keeps_waiting(tracker: TicketsTracker, state: ItemState) -> None:
    first = add(tracker, "first")
    add(tracker, "next", after=[first.id])
    finish(tracker, first, state)
    assert ready(tracker) == []


def test_cycle_refused(tracker: TicketsTracker) -> None:
    with pytest.raises(DependencyCycle):
        add(tracker, external_ref="ws:a:s1", after=["ws:a:s1"])
    # Two tickets that name each other: neither can be added first.
    with pytest.raises(UnknownPrerequisite):
        add(tracker, external_ref="ws:a:s1", after=["ws:a:s2"])
    with pytest.raises(UnknownPrerequisite):
        add(tracker, external_ref="ws:a:s2", after=["ws:a:s1"])
    with pytest.raises(UnknownPrerequisite):
        add(tracker, after=[1])  # the id this ticket itself would get
    assert tracker.store.list_tickets() == []


def test_adding_an_existing_ref_again_changes_nothing(tracker: TicketsTracker) -> None:
    first = add(tracker, "first", external_ref="ws:a:s1")
    second = add(tracker, "second", external_ref="ws:a:s2", after=["ws:a:s1"])
    again = add(tracker, external_ref="ws:a:s1", after=["ws:a:s2"], overrides={"model": "opus"})
    assert again == first
    assert (first.after, second.after) == ((), (first.id,))


def _config(**project: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {"github": {"type": "github"}},
            "runners": {"claude": {"type": "claude_agent"}, "fake": {"type": "fake"}},
            "routes": {"default": {}, "big": {"requires": ["gpu"]}},
            "projects": {
                "api": {
                    "repo": "https://example.org/example-org/api.git",
                    "publisher": "github",
                    **project,
                },
            },
        }
    )


def test_override_beats_project(tracker: TicketsTracker) -> None:
    ticket = add(tracker, overrides={"model": "sonnet"})
    cfg = _config(model="opus")
    assert resolve_job(item(tracker, ticket), "api", cfg, 1, "abc123").runner.model == "sonnet"
    plain = add(tracker)
    assert resolve_job(item(tracker, plain), "api", cfg, 1, "abc123").runner.model == "opus"


def test_every_override_is_stored(tracker: TicketsTracker) -> None:
    wanted = TicketOverrides(
        model="haiku", timeout_s=60, max_turns=3, budget_usd=1.5, route="big", runner="fake"
    )
    ticket = add(tracker, overrides=wanted)
    assert item(tracker, ticket).overrides == wanted
    assert tracker.list_ready(1)[0].overrides == wanted


@pytest.mark.parametrize(
    "overrides", [{"tier": "high"}, {"timeout_s": 0}, {"max_turns": -1}, {"model": " "}]
)
def test_bad_override_adds_nothing(tracker: TicketsTracker, overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match=next(iter(overrides))):
        add(tracker, overrides=overrides)
    assert tracker.store.list_tickets() == []


def test_after_external_ref_resolves(tracker: TicketsTracker) -> None:
    first = add(tracker, "first", external_ref="ws:a:s1")
    second = add(tracker, "second", after=["ws:a:s1", first.id])
    assert second.after == (first.id,)
    with pytest.raises(UnknownPrerequisite, match="ws:a:nope"):
        add(tracker, "third", after=["ws:a:s1", "ws:a:nope"])
    assert [t.title for t in tracker.store.list_tickets()] == ["first", "second"]

    # The id is what is stored: renaming the ref later has no effect.
    with tracker.store.transaction() as db:
        db.execute("UPDATE tickets SET external_ref = 'ws:b:s1' WHERE id = ?", (first.id,))
    assert item(tracker, second).title == "second"
    finish(tracker, first, ItemState.IN_REVIEW, ItemState.DONE)
    assert ready(tracker) == ["second"]


@pytest.mark.parametrize("after", ["ws:a:s1", [True], [1.0], [None]])
def test_malformed_after_adds_nothing(tracker: TicketsTracker, after: Any) -> None:
    add(tracker, external_ref="ws:a:s1")
    with pytest.raises(ValueError, match="prerequisite"):
        add(tracker, "next", after=after)
    assert len(tracker.store.list_tickets()) == 1


@pytest.mark.parametrize("wanted", [0, -1, 99, 2**64, "1"])
def test_unknown_prerequisite(tracker: TicketsTracker, wanted: int | str) -> None:
    add(tracker)  # id 1: the string "1" is an external ref, not this id
    with pytest.raises(UnknownPrerequisite):
        add(tracker, after=[wanted])


def test_upgrade_keeps_old_tickets_ready(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / DB_NAME
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:2])
        Store(path)
        with Store(path).transaction() as db:
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at) VALUES ('api', 'old', '', '[]', 50, 'ready',"
                " 'cli:octo-maintainer', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')"
            )
    upgraded = TicketsTracker(store=Store(path))
    assert ready(upgraded) == ["old"]
    assert upgraded.list_ready(1)[0].overrides == TicketOverrides()
