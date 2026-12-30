"""The base branch of a ticket and of a queue (LEAN-TICKET-BASE, docs/ticket-queues.md)."""

# ruff: noqa: S311 - seeded random numbers make the drawn names repeatable

from __future__ import annotations

import random
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

import torca.store as store_module
from torca import queue_store
from torca.bases import check_base, resolve_base
from torca.config.resolve import ResolveError, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.control import tickets as control
from torca.queue_spec import QueueSpec
from torca.store import DB_NAME, MIGRATIONS, Store
from torca.trackers.tickets import TicketsTracker

ME = "cli:octo@worker-1"
INST = "inst01"


def _config(**project: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {
                    "repo": "https://example.org/acme/api.git",
                    "publisher": "github",
                    "base_branch": "main",
                    **project,
                },
            },
        }
    )


class Env:
    def __init__(self, tmp_path: Path, config: TorcaConfig | None = None) -> None:
        self.config = config or _config()
        self.store = Store(tmp_path / DB_NAME, clock=lambda: datetime.now(UTC))
        queue_store.ensure_route_queues(self.store, self.config, rng=random.Random(1))
        self.tracker = TicketsTracker(store=self.store, torca_config=self.config)

    def add(self, **kw: Any) -> ItemRef:
        ticket, _ = self.store.add_ticket(project="api", title="Fix it", created_by=ME, **kw)
        return ItemRef(tracker="tickets", id=str(ticket.id))

    def queue(self, name: str, **kw: Any) -> None:
        queue_store.add_queue(self.store, name, actor=ME, **kw)

    def put(self, ref: ItemRef, queue: str) -> None:
        queue_store.assign_queue(self.store, queue, tickets=[int(ref.id)], actor=ME)

    def base(self, ref: ItemRef) -> str:
        item = self.tracker.get(ref)
        assert item is not None
        return resolve_job(item, "api", self.config, item.runs + 1, INST).repo.base_branch

    def claim(self, ref: ItemRef) -> None:
        item = self.tracker.get(ref)
        assert item is not None
        assert self.tracker.claim(item, f"claim-{ref.id}", 1).ok


@pytest.fixture
def env(tmp_path: Path) -> Env:
    return Env(tmp_path)


# ------------------------------------------------------------------------------ the one rule


def test_the_ticket_beats_the_queue_beats_the_project() -> None:
    both = resolve_base(own="t", queue_base="q", queue_name="ml", project_base="main")
    assert (both.name, both.source) == ("t", "ticket")
    queue = resolve_base(own=None, queue_base="q", queue_name="ml", project_base="main")
    assert (queue.name, queue.source) == ("q", "queue:ml")
    assert queue.describe() == "q (queue ml)"
    project = resolve_base(own=None, queue_base=None, queue_name="ml", project_base="main")
    assert (project.name, project.source) == ("main", "project")


def test_the_job_spec_takes_the_resolved_base(env: Env) -> None:
    plain = env.add()
    assert env.base(plain) == "main"  # nothing named: as today

    env.queue("ml", base="release/2")
    queued = env.add()
    env.put(queued, "ml")
    assert env.base(queued) == "release/2"

    own = env.add(base="milestone/7")
    env.put(own, "ml")
    assert env.base(own) == "milestone/7"


def test_a_project_queue_gives_its_base_to_its_tickets(env: Env) -> None:
    env.queue("rel", base="release/2", projects=["api"], config=env.config)
    assert env.base(env.add()) == "release/2"


def test_a_ready_ticket_follows_the_queue_but_a_claimed_one_does_not(env: Env) -> None:
    env.queue("ml", base="release/2")
    ready, running = env.add(), env.add()
    for ref in (ready, running):
        env.put(ref, "ml")
    env.claim(running)
    queue_store.set_queue(env.store, "ml", base="release/3", actor=ME)
    assert env.base(ready) == "release/3"
    assert env.base(running) == "release/2"
    item = env.tracker.get(running)
    assert item is not None
    assert (item.base, item.base_source, item.base_kept) == ("release/2", "queue:ml", True)


def test_a_ticket_claimed_with_no_base_stays_on_the_project(env: Env) -> None:
    ref = env.add()
    env.claim(ref)
    env.queue("ml", base="release/2", projects=["api"], config=env.config)
    assert env.base(env.add()) == "release/2"  # a ticket that waits follows
    assert env.base(ref) == "main"


def test_a_fresh_start_takes_the_base_again(env: Env) -> None:
    env.queue("ml", base="release/2")
    ref = env.add()
    env.put(ref, "ml")
    env.claim(ref)
    env.tracker.release(ref, f"claim-{ref.id}", "ready", "", "none")
    queue_store.set_queue(env.store, "ml", base="release/3", actor=ME)
    assert env.base(ref) == "release/2"  # it ran once: it keeps its base
    env.tracker.requeue(ref, reset=False)
    assert env.base(ref) == "release/2"
    env.tracker.requeue(ref, reset=True)
    assert env.base(ref) == "release/3"


def test_a_base_other_than_the_projects_is_refused_for_torca_repos(tmp_path: Path) -> None:
    config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "publishers": {"store": {"type": "repos"}},
            "projects": {"api": {"repo": "https://example.org/acme/api.git", "publisher": "store"}},
        }
    )
    env = Env(tmp_path, config)
    with pytest.raises(ResolveError, match="release/2"):
        env.base(env.add(base="release/2"))


# --------------------------------------------------------------------------------- the input


def test_the_input_checks_the_branch_name() -> None:
    assert control.parse_ticket({"title": "t", "repo": "api", "base": "release/2"}).base == (
        "release/2"
    )
    for bad in ("-x", "a b", ""):
        with pytest.raises(control.TicketError):
            control.parse_ticket({"title": "t", "repo": "api", "base": bad})


def test_the_queue_of_a_hand_over_takes_a_base(env: Env) -> None:
    spec = QueueSpec.model_validate({"name": "ml", "base": "release/2"})
    ticket, _ = env.store.add_ticket(project="api", title="t", created_by=ME)
    with env.store.transaction() as db:
        hand = queue_store.hand_over_in(db, ticket.id, spec, now=env.store.clock(), actor=ME)
    assert hand.created
    assert hand.queue.base == "release/2"
    with pytest.raises(ValueError, match="branch name"):
        QueueSpec.model_validate({"name": "x", "base": "--force"})
    # An existing queue is never changed; a different base is said so.
    again = QueueSpec.model_validate({"name": "ml", "base": "release/3"})
    with env.store.transaction() as db:
        hand = queue_store.hand_over_in(db, ticket.id, again, now=env.store.clock(), actor=ME)
    assert hand.settings_kept
    assert hand.queue.base == "release/2"


# ---------------------------------------------------------------------------------- queue base


def test_a_queue_base_is_one_event_and_the_same_value_writes_nothing(env: Env) -> None:
    env.queue("ml")
    first = queue_store.set_queue(env.store, "ml", base="release/2", actor=ME)
    assert first.changed
    assert first.detail == {"old": {"base": None}, "new": {"base": "release/2"}}
    queue, _ = queue_store.find_queue(env.store, "ml")
    before = len(queue_store.queue_events(env.store, queue.id))
    again = queue_store.set_queue(env.store, "ml", base="release/2", actor=ME)
    assert not again.changed
    assert len(queue_store.queue_events(env.store, queue.id)) == before
    cleared = queue_store.set_queue(env.store, "ml", base=None, actor=ME)
    assert cleared.changed
    assert cleared.queue.base is None
    last = queue_store.queue_events(env.store, queue.id)[-1]
    assert (last.actor, last.what, last.old, last.new) == (
        ME,
        "set",
        {"base": "release/2"},
        {"base": None},
    )
    with pytest.raises(Exception, match="base"):
        queue_store.set_queue(env.store, "ml", base="-bad", actor=ME)


def test_a_base_change_is_one_queue_event_each(env: Env) -> None:
    queue_store.set_queue(env.store, "default", base="release/2", actor=ME)
    queue_store.set_queue(env.store, "default", base="release/3", actor=ME)
    queue_store.set_queue(env.store, "default", base="release/3", actor=ME)  # same: nothing
    default = queue_store.find_queue(env.store, "default")[0]
    sets = [e for e in queue_store.queue_events(env.store, default.id) if e.what == "set"]
    assert len(sets) == 2


# ------------------------------------------------------------------------------------ the store


def test_a_store_of_the_version_before_has_no_base_and_behaves_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.store_migrations import m0024_base

    previous = MIGRATIONS.index(m0024_base.STATEMENTS)
    path = tmp_path / DB_NAME
    now = "2026-06-01T12:00:00.000000Z"
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        Store(path)
        # Old rows, written in SQL: one that ran, one that waits.
        with sqlite3.connect(path) as db:
            for state, runs in (("in_review", 1), ("ready", 0)):
                db.execute(
                    "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                    " runs, created_by, created_at, updated_at, after_json, overrides_json)"
                    " VALUES ('api', 't', '', '[]', 50, ?, ?, ?, ?, ?, '[]', '{}')",
                    (state, runs, ME, now, now),
                )
    new = Store(path)
    ran, waits = new.get_ticket(1), new.get_ticket(2)
    assert ran is not None
    assert waits is not None
    assert (ran.base, ran.base_pin) == (None, "")  # resolved to its project's base, and stays
    assert (waits.base, waits.base_pin) == (None, None)
    tracker = TicketsTracker(store=new, torca_config=_config())
    item = tracker.get(ItemRef(tracker="tickets", id="1"))
    assert item is not None
    assert item.base is None
    assert resolve_job(item, "api", _config(), 1, INST).repo.base_branch == "main"
    with new.read() as db:
        assert db.execute("SELECT count(*) FROM queues WHERE base IS NOT NULL").fetchone()[0] == 0


@pytest.mark.parametrize("name", ["main", "release/1.5", "feature/a-b_c", "user@x", "a+b"])
def test_a_branch_name_git_accepts_is_a_base(name: str) -> None:
    assert check_base(name) == name


@pytest.mark.parametrize(
    "name",
    [
        "",
        "-f",
        "a b",
        "main~5",
        "main^",
        "a:b",
        "+main",
        "a..b",
        "x@{1}",
        "@",
        "a//b",
        "a/.b",
        "/a",
        "a/",
        "a.lock",
        "a.",
        "a*",
        "a?",
        "a[b",
        "a\\b",
        "refs/heads/main",
        "a\nb",
    ],
)
def test_a_name_git_reads_otherwise_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="expected a branch name"):
        check_base(name)


@pytest.mark.parametrize("ref", ["refs/tags/v1", "refs/heads/feat", "main~1", "release/2"])
def test_a_start_ref_may_still_be_a_tag_or_a_revision(ref: str) -> None:
    line = {"title": "t", "repo": "api"}
    assert control.LineInput.model_validate({**line, "start_ref": ref}).start_ref == ref
    if ref != "release/2":
        with pytest.raises(ValueError, match="branch name"):
            control.LineInput.model_validate({**line, "base": ref})
