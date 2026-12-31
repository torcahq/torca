"""Mirroring ticket progress back to GitHub issues, against the emulator and a temporary store."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from torca_tracker_github_issues.api import GithubIssuesApi
from torca_tracker_github_issues.feeder import (
    BLOCKED_LABEL,
    IN_REVIEW_LABEL,
    QUEUED_LABEL,
    RUNNING_LABEL,
    SYNC_EVENT,
    SyncResult,
    TrackerFeed,
    import_pass,
    sync_pass,
)

from tests.support.github_api import GithubEmulator, github_api
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver
from torca.model import ItemState
from torca.plugins import ItemRef, TrackerNotFound
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

__all__ = ["github_api"]

REPO = "example-org/app"
PR = "https://github.com/example-org/app/pull/9"


class Bridge:
    def __init__(self, gh: GithubEmulator, store: Store) -> None:
        self.gh, self.store = gh, store
        self.tracker = TicketsTracker(store=store)
        self.config = TorcaConfig.model_validate(
            {
                "projects": {"app": {"repo": REPO, "publisher": "fake"}},
                "trackers": {
                    "gh": {"type": "github_issues", "repos": [REPO], "token": "env:GH_TOKEN"}
                },
            }
        )
        resolver = SecretResolver(environ={"GH_TOKEN": "bot-token"})
        self.api = GithubIssuesApi(token="env:GH_TOKEN", resolver=resolver)  # noqa: S106

    def run(self) -> SyncResult:
        """One flow run: import, then sync."""
        import_pass(self.config, self.store, {"gh": TrackerFeed.build(self.api, [])})
        return sync_pass(self.config, self.store, self.api)

    def issue(self) -> int:
        self.gh.add_issue(REPO, "Fix it", labels=["agent"], user="octo-maintainer")
        self.run()
        return self.store.list_tickets()[-1].id

    def move(self, ticket_id: int, *states: ItemState, note: str = "") -> None:
        for state in states:
            ref = ItemRef(tracker="tickets", id=str(ticket_id))
            if state is ItemState.CLAIMED:
                item = self.tracker.get(ref)
                assert item is not None
                assert self.tracker.claim(item, "claim", item.runs + 1).ok
            else:
                self.tracker.set_state(ref, state, note)

    def link_pr(self, ticket_id: int) -> None:
        self.tracker.link_pr(ItemRef(tracker="tickets", id=str(ticket_id)), PR)

    def labels(self, number: int = 1) -> set[str]:
        response = self.api._request("GET", f"/repos/{REPO}/issues/{number}")
        return {label["name"] for label in response.json()["labels"]}

    def comments(self, number: int = 1) -> list[str]:
        """The comments the sync posted (all but the import's)."""
        bodies = [c.body for c in self.api.list_comments(REPO, number)]
        return [b for b in bodies if "dedup=queued:" not in b]

    def cursors(self) -> list[Any]:
        return [e.data for e in self.store.list_events() if e.type == SYNC_EVENT]


@pytest.fixture
def bridge(github_api: GithubEmulator, tmp_path: Path) -> Bridge:
    github_api.add_repo(REPO)
    github_api.add_user("torca-bot", "bot-token")
    github_api.grant(REPO, "torca-bot", "write")
    github_api.grant(REPO, "octo-maintainer", "maintain")
    return Bridge(github_api, Store(tmp_path / "torca.db"))


def test_labels_follow_state(bridge: Bridge) -> None:
    ticket = bridge.issue()
    assert bridge.labels() == {"agent", QUEUED_LABEL}
    for state, label in [
        (ItemState.CLAIMED, RUNNING_LABEL),
        (ItemState.RUNNING, RUNNING_LABEL),
        (ItemState.IN_REVIEW, IN_REVIEW_LABEL),
        (ItemState.BLOCKED, BLOCKED_LABEL),
        (ItemState.READY, QUEUED_LABEL),
    ]:
        bridge.move(ticket, state)
        bridge.run()
        assert bridge.labels() == {"agent", label}, state
    issue = bridge.api.list_issues(REPO, "agent")[0]
    assert (issue.state, issue.body) == ("open", "")
    assert not any(r.method == "PATCH" for r in bridge.gh.requests)


def test_pr_link_comment_once(bridge: Bridge) -> None:
    ticket = bridge.issue()
    bridge.move(ticket, ItemState.CLAIMED, ItemState.RUNNING, ItemState.IN_REVIEW)
    bridge.link_pr(ticket)
    bridge.run()
    bridge.store.add_ticket_event(ticket, "flag", body="changed again")
    assert bridge.run().synced == [f"{REPO}#1"]
    [comment] = bridge.comments()
    assert PR in comment
    assert f"<!-- torca dedup=pr:{ticket}:{PR} -->" in comment


def test_done_removes_labels(bridge: Bridge) -> None:
    ticket = bridge.issue()
    bridge.move(ticket, ItemState.CLAIMED, ItemState.RUNNING, ItemState.DONE)
    for _ in range(2):
        bridge.run()  # the import must not put torca:queued back
        assert bridge.labels() == {"agent"}
    [comment] = bridge.comments()
    assert "is done" in comment
    assert f"<!-- torca dedup=state:{ticket}:done:1 -->" in comment


@pytest.mark.parametrize(
    ("delivers", "verdict", "text"),
    [
        ("review", "pass", "is done; the review says PASS."),
        ("review", "block", "is done; the review says BLOCK."),
        ("change", None, "is done."),
    ],
)
def test_done_comment_says_the_verdict_of_a_review(
    bridge: Bridge, delivers: str, verdict: str | None, text: str
) -> None:
    ticket = bridge.issue()
    with bridge.store.transaction() as db:
        bridge.store.edit_ticket(db, ticket, delivers=delivers)
    bridge.move(ticket, ItemState.CLAIMED, ItemState.RUNNING)
    bridge.tracker.comment(
        ItemRef(tracker="tickets", id=str(ticket)), "Summary:\n\nSECRET-REPORT", "result:1"
    )
    if verdict:
        with bridge.store.transaction() as db:
            bridge.store.set_verdict(db, ticket, verdict)
    bridge.move(ticket, ItemState.DONE)
    bridge.run()
    [comment] = bridge.comments()
    assert f"torca ticket {ticket} {text}" in comment
    assert "SECRET" not in comment


def test_cancelled_removes_labels(bridge: Bridge) -> None:
    ticket = bridge.issue()
    bridge.move(ticket, ItemState.CANCELLED)
    bridge.run()
    bridge.run()
    assert bridge.labels() == {"agent"}
    assert bridge.comments() == []


def test_blocked_comment_has_reason_not_summary(bridge: Bridge) -> None:
    ticket = bridge.issue()
    bridge.move(ticket, ItemState.CLAIMED, ItemState.RUNNING)
    bridge.tracker.comment(
        ItemRef(tracker="tickets", id=str(ticket)), "Summary:\n\nSECRET-SUMMARY", "result:1"
    )
    bridge.move(ticket, ItemState.BLOCKED, note="run r1: verify_failed")
    bridge.store.add_ticket_event(ticket, "flag", body="GAP: SECRET-FLAG")
    bridge.run()
    [comment] = bridge.comments()
    assert "run r1: verify_failed" in comment
    assert "SECRET" not in comment


def test_unavailable_keeps_cursor(bridge: Bridge) -> None:
    first, second = bridge.issue(), bridge.issue()
    bridge.move(first, ItemState.CANCELLED)
    bridge.move(second, ItemState.CANCELLED)
    before = bridge.cursors()
    bridge.gh.fail_next(f"/repos/{REPO}/issues/1/labels/*", 503)
    bridge.gh.requests.clear()
    done = sync_pass(bridge.config, bridge.store, bridge.api)
    assert done.unavailable
    assert done.synced == []
    assert bridge.cursors() == before
    assert not any("/issues/2/" in r.path for r in bridge.gh.requests)
    assert bridge.run().synced == [f"{REPO}#1", f"{REPO}#2"]
    assert bridge.labels(1) == bridge.labels(2) == {"agent"}


def test_refused_issue_retried_without_blocking_others(bridge: Bridge) -> None:
    first, second = bridge.issue(), bridge.issue()
    bridge.move(first, ItemState.CANCELLED)
    bridge.move(second, ItemState.CANCELLED)
    bridge.gh.fail_next(f"/repos/{REPO}/issues/1/labels/*", 422)
    done = sync_pass(bridge.config, bridge.store, bridge.api)
    assert list(done.failed) == [f"{REPO}#1"]
    assert done.synced == [f"{REPO}#2"]
    assert f"{REPO}#1" in bridge.run().synced


def test_missing_issue_logged_once(bridge: Bridge, caplog: pytest.LogCaptureFixture) -> None:
    ticket, _ = bridge.store.add_ticket(
        project="app", title="Gone", created_by="test", external_ref=f"gh:{REPO}#99"
    )
    assert bridge.run().gone == [f"{REPO}#99"]
    bridge.store.add_ticket_event(ticket.id, "flag", body="changed")
    assert bridge.run().gone == [f"{REPO}#99"]
    assert caplog.text.count("is gone") == 1
    assert bridge.run().gone == []


def test_second_pass_no_duplicate_comments(bridge: Bridge) -> None:
    ticket = bridge.issue()
    bridge.move(ticket, ItemState.CLAIMED, ItemState.RUNNING, ItemState.BLOCKED)
    bridge.run()
    bridge.gh.requests.clear()
    assert bridge.run().synced == []  # nothing changed
    assert not any(r.method != "GET" for r in bridge.gh.requests)
    # Even with the cursor lost, the markers keep the comment single.
    with bridge.store.transaction() as db:
        db.execute("DELETE FROM events WHERE type = ?", (SYNC_EVENT,))
    assert bridge.run().synced == [f"{REPO}#1"]
    assert len(bridge.comments()) == 1


def test_deleted_issue_is_gone_whatever_the_wording(
    bridge: Bridge, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The client's type decides, not how its message starts."""
    bridge.store.add_ticket(
        project="app", title="Gone", created_by="test", external_ref=f"gh:{REPO}#99"
    )

    def deleted(*_: object, **__: object) -> None:
        raise TrackerNotFound("the issue went away, in new words")

    monkeypatch.setattr(bridge.api, "add_labels", deleted)
    monkeypatch.setattr(bridge.api, "remove_label", deleted)
    done = sync_pass(bridge.config, bridge.store, bridge.api)
    assert done.gone == [f"{REPO}#99"]
    assert done.failed == {}


@pytest.mark.parametrize("status", [404, 410])
def test_404_and_410_are_gone(bridge: Bridge, status: int) -> None:
    first, second = bridge.issue(), bridge.issue()
    bridge.move(first, ItemState.CLAIMED, ItemState.RUNNING, ItemState.BLOCKED)
    bridge.move(second, ItemState.CANCELLED)
    bridge.gh.fail_next(f"/repos/{REPO}/issues/1/labels", status)  # the label to add
    done = sync_pass(bridge.config, bridge.store, bridge.api)
    assert done.gone == [f"{REPO}#1"]
    assert done.synced == [f"{REPO}#2"]


def test_odd_answer_fails_one_ticket_and_the_pass_goes_on(
    bridge: Bridge, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = bridge.issue(), bridge.issue()
    bridge.move(first, ItemState.CLAIMED, ItemState.RUNNING, ItemState.BLOCKED)
    bridge.move(second, ItemState.CANCELLED)
    real = bridge.api._paginate

    def odd(path: str, params: dict[str, str] | None = None) -> list[object]:
        if path.endswith("/issues/1/comments"):
            return [{"body": "a comment without id or date"}]
        return real(path, params)

    monkeypatch.setattr(bridge.api, "_paginate", odd)
    done = sync_pass(bridge.config, bridge.store, bridge.api)
    assert list(done.failed) == [f"{REPO}#1"]
    assert "GET /repos/example-org/app/issues/1/comments" in done.failed[f"{REPO}#1"]
    assert "created_at" in done.failed[f"{REPO}#1"]
    assert done.synced == [f"{REPO}#2"]
