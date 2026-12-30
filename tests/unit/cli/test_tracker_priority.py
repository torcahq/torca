"""QUEUES-TRACKER-PRIORITY: the tracker's priority word apart from torca's priority."""

import functools
import json
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

import torca.store as store_module
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.control import tickets as control
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import ItemState
from torca.plugins import ItemRef
from torca.store import DB_NAME, Store
from torca.store_migrations import m0021_tracker_priority
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.tracker_priority import follow_map, tracker_value
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
INSTALLATION = "inst"
BODY = "## Why\n\nx\n\n## What to build\n\nx\n\n## Tests\n\nx\n"
CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
tracker_priorities = { P0 = 100, P1 = 80, P2 = 50, P3 = 20 }
"""


@pytest.fixture
def config_file(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = config_folder / "torca.toml"
    path.write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return path


@pytest.fixture
def store(config_file: Path) -> Store:
    return Store.in_data_dir(clock=lambda: NOW)


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, ["ticket", *arguments], input=stdin)


def ok_json(*arguments: str, stdin: str | None = None) -> dict[str, Any]:
    result = CliRunner().invoke(app, ["--json", "ticket", *arguments], input=stdin)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def add(*extra: str, ref: str | None = None) -> int:
    more = ("--external-ref", ref) if ref else ()
    view = ok_json("add", "t", "--repo", "api", *more, *extra)
    return int(view["id"])


def get(store: Store, ticket_id: int) -> Any:
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    return ticket


def tracker_events(store: Store, ticket_id: int) -> list[dict[str, Any]]:
    return [e.data for e in store.ticket_events(ticket_id) if "change" in e.data]


def claim(store: Store, ticket_id: int) -> None:
    tracker = TicketsTracker(store=store)
    item = tracker.get(ItemRef(tracker=tracker.name, id=str(ticket_id)))
    assert item is not None
    assert tracker.claim(item, f"claim-{ticket_id}", 1).ok


# ------------------------------------------------------------------------------------- add


def test_add_with_a_tracker_word_follows_the_map(store: Store) -> None:
    ticket = get(store, add("--tracker-priority", "P1"))
    assert (ticket.priority, ticket.tracker_priority, ticket.follows_tracker) == (80, "P1", True)
    assert ticket.priority_set_by is None


def test_an_explicit_priority_at_add_stands(store: Store) -> None:
    ticket = get(store, add("--tracker-priority", "P1", "--priority", "30"))
    assert (ticket.priority, ticket.tracker_priority, ticket.follows_tracker) == (30, "P1", False)


def test_a_ticket_without_a_tracker_word_is_as_before(store: Store) -> None:
    ticket = get(store, add())
    assert (ticket.priority, ticket.tracker_priority, ticket.follows_tracker) == (50, None, True)
    assert ticket.following is False
    listed = ok_json("list")["tickets"][0]
    assert (listed["tracker_priority"], listed["follows_tracker"]) == (None, False)
    assert listed["tracker_differs"] is None


def test_a_first_word_that_comes_later_is_followed(store: Store) -> None:
    again = add(ref="JIRA:API-7")
    by_id = add()
    chosen = add("--priority", "50", ref="JIRA:API-8")
    assert follow_map(store, load_config(None)) == []
    assert add("--tracker-priority", "P1", ref="JIRA:API-7") == again
    assert run("set", str(by_id), "--tracker-priority", "P1").exit_code == 0
    add("--tracker-priority", "P1", ref="JIRA:API-8")
    assert [get(store, i).priority for i in (again, by_id, chosen)] == [80, 80, 50]


def test_a_person_choosing_50_before_the_first_word_keeps_it(store: Store) -> None:
    ticket_id = add(ref="JIRA:API-7")
    assert ok_json("set", str(ticket_id), "--priority", "50")["changed"] is False
    add("--tracker-priority", "P1", ref="JIRA:API-7")
    assert get(store, ticket_id).priority == 50


@pytest.mark.parametrize(
    "change", [("set", "--priority", "50"), ("move", "--top"), ("move", "--bottom")]
)
def test_without_a_word_the_same_value_writes_nothing(
    store: Store, change: tuple[str, ...]
) -> None:
    ticket_id = add()
    before, events = get(store, ticket_id), len(store.ticket_events(ticket_id))
    view = ok_json(change[0], str(ticket_id), *change[1:])
    assert (view["changed"], view["old_follows_tracker"], view["follows_tracker"]) == (
        False,
        False,
        False,
    )
    after = get(store, ticket_id)
    assert (after.priority_set_by, after.updated_at) == (None, before.updated_at)
    assert len(store.ticket_events(ticket_id)) == events


def test_the_pass_reads_only_tickets_with_a_word(store: Store) -> None:
    add()
    with_word = add("--tracker-priority", "P1")
    with store.read() as db:
        assert [t.id for t in store.following(db)] == [with_word]


def test_add_json_lines_and_story_files_take_it(store: Store, tmp_path: Path) -> None:
    result = run(
        "add",
        "--json",
        "-",
        stdin=json.dumps({"title": "a", "repo": "api", "tracker_priority": "p3"}),
    )
    assert result.exit_code == 0, result.output
    lines = json.loads(result.stdout.splitlines()[0])
    assert get(store, lines["id"]).priority == 20  # matched ignoring case, kept as given
    assert get(store, lines["id"]).tracker_priority == "p3"

    story = tmp_path / "story.json"
    story.write_text(
        json.dumps(
            {
                "schema": "torca.tickets/1",
                "tickets": [
                    {
                        "ref": "s1",
                        "title": "s",
                        "body": BODY,
                        "project": "api",
                        "tracker_priority": "P0",
                    },
                    {
                        "ref": "s2",
                        "body": BODY,
                        "title": "s",
                        "project": "api",
                        "tracker_priority": "P0",
                        "priority": 10,
                    },
                ],
            }
        )
    )
    result = run("add", "--from", str(story))
    assert result.exit_code == 0, result.output
    by_title = sorted(store.list_tickets(), key=lambda t: t.id)[-2:]
    assert [(t.priority, t.follows_tracker) for t in by_title] == [(99, True), (10, False)]


# ------------------------------------------------------------------------------- the words


def test_the_highest_word_stays_below_urgent(config_file: Path, store: Store) -> None:
    config = load_config(config_file)
    assert tracker_value(config, "api", "P0") == 99
    assert control.band(99, config.intake.urgent_priority) != "urgent"


def test_lowering_urgent_later_moves_following_tickets_below_it(
    config_file: Path, store: Store
) -> None:
    following = add("--tracker-priority", "P0")
    by_hand = add("--priority", "95")
    assert get(store, following).priority == 99

    config_file.write_text(f"{CONFIG}\n[intake]\nurgent_priority = 90\n")
    config = load_config(config_file)
    assert follow_map(store, config) == [following]
    assert get(store, following).priority == 89
    assert get(store, by_hand).priority == 95  # a person's urgent stays urgent
    assert tracker_events(store, following)[-1]["change"] == "tracker_map"
    assert follow_map(store, config) == []  # once only


def test_the_intake_pass_applies_the_map(config_file: Path, store: Store) -> None:
    following = add("--tracker-priority", "P0")
    config_file.write_text(f"{CONFIG}\n[intake]\nurgent_priority = 90\n")
    config = load_config(config_file)
    prefect = FakePrefectIO(installation=INSTALLATION, clock=lambda: NOW)
    prefect.publish_host_report(
        HostReport(
            host="worker-1",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=1, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    deps = IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: NOW,
    )
    intake_pass(deps, dry_run=True)
    assert get(store, following).priority == 99  # a dry run writes nothing
    intake_pass(deps)
    assert get(store, following).priority == 89


@pytest.mark.parametrize("word", ["P9", "whatever", "  P1x "])
def test_an_unknown_word_gives_50(store: Store, word: str) -> None:
    assert get(store, add("--tracker-priority", word)).priority == 50


@pytest.mark.parametrize("word", ["", "   ", "x" * 65, "P1\nP2"])
def test_an_empty_or_too_long_word_is_refused(store: Store, word: str) -> None:
    result = run("add", "t", "--repo", "api", "--tracker-priority", word)
    assert result.exit_code != 0
    assert store.list_tickets() == []


def test_a_word_of_64_characters_is_kept_as_given(store: Store) -> None:
    word = " Very High " + "x" * 53
    ticket = get(store, add("--tracker-priority", word))
    assert (ticket.tracker_priority, ticket.priority) == (word, 50)


# ------------------------------------------------------------------------- tracker changes


def test_a_tracker_change_moves_a_following_ticket_and_not_an_overridden_one(
    store: Store,
) -> None:
    following = add("--tracker-priority", "P2", ref="T-1")
    overridden = add("--tracker-priority", "P2", ref="T-2")
    ok_json("set", str(overridden), "--priority", "low")
    before = len(store.ticket_events(following))

    # The update path: the tracker sends the ticket again with its new word.
    assert ok_json(
        "add", "t", "--repo", "api", "--external-ref", "T-1", "--tracker-priority", "P1"
    ) == {"id": following, "created": False, "tracker_changed": True}
    view = ok_json("set", str(overridden), "--tracker-priority", "P1")

    assert get(store, following).priority == 80
    assert len(store.ticket_events(following)) == before + 1  # one event
    event = tracker_events(store, following)[-1]
    assert event["change"] == "tracker"
    assert (event["old_tracker_priority"], event["new_tracker_priority"]) == ("P2", "P1")
    assert (event["old_priority"], event["new_priority"]) == (50, 80)
    assert event["by"].startswith("cli:")

    assert view["changed"] is True
    ticket = get(store, overridden)
    assert (ticket.priority, ticket.tracker_priority, ticket.follows_tracker) == (20, "P1", False)
    shown = ok_json("show", str(overridden))
    assert (shown["tracker_priority"], shown["follows_tracker"]) == ("P1", False)
    assert shown["tracker_differs"] is True
    assert ok_json("show", str(following))["tracker_differs"] is False


def test_the_same_change_twice_writes_nothing(store: Store) -> None:
    ticket = add("--tracker-priority", "P2")
    assert ok_json("set", str(ticket), "--tracker-priority", "P1")["changed"] is True
    count = len(store.ticket_events(ticket))
    assert ok_json("set", str(ticket), "--tracker-priority", "P1")["changed"] is False
    assert len(store.ticket_events(ticket)) == count


def test_a_change_on_a_claimed_ticket_is_stored_without_effect_on_the_run(
    store: Store,
) -> None:
    ticket = add("--tracker-priority", "P2")
    claim(store, ticket)
    view = ok_json("set", str(ticket), "--tracker-priority", "P0")
    assert view["in_line"] is False
    stored = get(store, ticket)
    assert (stored.state, stored.tracker_priority, stored.claim_id) == (
        ItemState.CLAIMED,
        "P0",
        f"claim-{ticket}",
    )
    assert "no effect on that run" in store.ticket_events(ticket)[-1].body
    # A person still cannot change a started ticket's priority.
    assert run("set", str(ticket), "--priority", "high").exit_code != 0


def test_follow_the_tracker_again(store: Store) -> None:
    ticket = add("--tracker-priority", "P1")
    ok_json("set", str(ticket), "--priority", "low")
    ok_json("set", str(ticket), "--tracker-priority", "P3")
    assert get(store, ticket).priority == 20  # by hand: low

    view = ok_json("set", str(ticket), "--follow-tracker")
    assert view["changed"] is True
    assert (view["old_follows_tracker"], view["follows_tracker"]) == (False, True)
    stored = get(store, ticket)
    assert (stored.priority, stored.follows_tracker) == (20, True)  # P3 gives 20
    ok_json("set", str(ticket), "--tracker-priority", "P0")
    assert get(store, ticket).priority == 99

    count = len(store.ticket_events(ticket))
    assert ok_json("set", str(ticket), "--follow-tracker")["changed"] is False
    assert len(store.ticket_events(ticket)) == count


def test_move_ends_following(store: Store) -> None:
    first = add("--tracker-priority", "P2")
    second = add("--tracker-priority", "P2")
    ok_json("move", str(second), "--top")
    assert get(store, second).follows_tracker is False
    assert get(store, first).follows_tracker is True  # only the moved one


def test_a_person_setting_the_priority_it_has_ends_following(store: Store) -> None:
    """The map gives 80, a person sets 80: the person's choice, so a tracker change keeps it."""
    ticket = add("--tracker-priority", "P1", ref="T-1")
    assert get(store, ticket).priority == 80
    count = len(store.ticket_events(ticket))

    view = ok_json("set", str(ticket), "--priority", "80")
    assert (view["changed"], view["old_follows_tracker"], view["follows_tracker"]) == (
        True,
        True,
        False,
    )
    stored = get(store, ticket)
    assert (stored.priority, stored.follows_tracker) == (80, False)
    assert stored.priority_set_by is not None
    assert len(store.ticket_events(ticket)) == count + 1  # one event
    event = tracker_events(store, ticket)[-1]
    assert (event["change"], event["follows_tracker"]) == ("priority", False)

    # The same call again changes nothing.
    assert ok_json("set", str(ticket), "--priority", "high")["changed"] is False
    assert len(store.ticket_events(ticket)) == count + 1

    ok_json("set", str(ticket), "--tracker-priority", "P3")
    assert get(store, ticket).priority == 80


@pytest.mark.parametrize("where", ["--top", "--bottom"])
def test_a_move_to_the_place_it_has_ends_following(store: Store, where: str) -> None:
    ticket = add("--tracker-priority", "P1")
    count = len(store.ticket_events(ticket))
    view = ok_json("move", str(ticket), where)  # the only ticket: top and bottom already
    assert (view["changed"], view["follows_tracker"]) == (True, False)
    assert get(store, ticket).follows_tracker is False
    assert len(store.ticket_events(ticket)) == count + 1
    assert ok_json("move", str(ticket), where)["changed"] is False
    assert len(store.ticket_events(ticket)) == count + 1

    ok_json("set", str(ticket), "--tracker-priority", "P3")
    assert get(store, ticket).priority == 80


def test_a_tracker_change_starts_the_place_afresh(store: Store) -> None:
    """A place a move gave a following ticket in its old group does not travel with it."""
    older = add("--tracker-priority", "P1")  # 80
    first = add("--tracker-priority", "P2")  # 50
    second = add("--tracker-priority", "P2")
    third = add("--tracker-priority", "P2")
    ok_json("move", str(third), "--before", str(second))  # first gets a place below 0
    assert get(store, first).place < 0
    assert get(store, first).follows_tracker is True

    ok_json("set", str(first), "--tracker-priority", "P1")
    assert (get(store, first).priority, get(store, first).place) == (80, 0)
    with store.read() as db:
        line = [t.id for t in store.line(db, "api")]
    assert line[:2] == [older, first]  # by age among 80, not ahead of the older ticket


def test_the_map_takes_no_write_lock_when_nothing_differs(
    config_file: Path, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    add("--tracker-priority", "P1")
    add()

    def no_lock() -> None:
        raise AssertionError("follow_map took the write lock with nothing to change")

    monkeypatch.setattr(store, "transaction", no_lock)
    assert follow_map(store, load_config(config_file)) == []


def test_follow_needs_a_tracker_word(store: Store) -> None:
    result = run("set", str(add()), "--follow-tracker")
    assert result.exit_code != 0
    assert "no tracker priority" in result.output


def test_set_takes_one_of_its_options(store: Store) -> None:
    ticket = add()
    assert run("set", str(ticket)).exit_code == 2
    assert run("set", str(ticket), "--priority", "5", "--follow-tracker").exit_code == 2


def _race(*calls: Callable[[], object]) -> list[BaseException]:
    """Run ``calls`` in threads that start together; the errors they raised."""
    start = threading.Barrier(len(calls))
    errors: list[BaseException] = []

    def go(call: Callable[[], object]) -> None:
        start.wait()
        try:
            call()
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=go, args=(call,)) for call in calls]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def test_a_person_and_a_sync_at_the_same_time(config_file: Path, store: Store) -> None:
    """Whatever the order, the person's priority stands and the tracker's word is stored."""
    path = str(config_file)
    for n in range(5):
        ticket = add("--tracker-priority", "P2")
        word = f"P{n % 2}"
        errors = _race(
            functools.partial(control.set_priority, path, ticket, "low", by="cli:worker-1"),
            functools.partial(control.set_tracker_priority, path, ticket, word, by="sync:worker-2"),
        )
        assert errors == []
        stored = get(store, ticket)
        assert (stored.priority, stored.follows_tracker) == (20, False)
        assert stored.tracker_priority == word


def test_a_store_of_the_previous_version_works_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config_file: Path
) -> None:
    path = tmp_path / "old" / DB_NAME
    previous = store_module.MIGRATIONS.index(m0021_tracker_priority.STATEMENTS)
    rows = [(50, "2026-01-02"), (70, "2026-01-03"), (100, "2026-01-01"), (50, "2026-01-01")]
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:previous])
        with Store(path).transaction() as db:
            for priority, day in rows:
                stamp = f"{day}T00:00:00.000000Z"
                db.execute(
                    "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                    " created_by, created_at, updated_at, after_json, overrides_json)"
                    " VALUES ('api', 't', '', '[]', ?, 'ready', 'x', ?, ?, '[]', '{}')",
                    (priority, stamp, stamp),
                )

    store = Store(path)
    assert path.with_name(f"{DB_NAME}.bak-{previous}").exists()
    tickets = store.list_tickets()
    assert [t.id for t in tickets] == [3, 2, 4, 1]
    assert [t.priority for t in tickets] == [100, 70, 50, 50]  # urgent stays urgent
    assert {(t.tracker_priority, t.follows_tracker) for t in tickets} == {(None, False)}
    ready = TicketsTracker(store=store).list_ready(10)
    assert [(i.ref.id, i.priority) for i in ready] == [("3", 100), ("2", 70), ("4", 50), ("1", 50)]
    assert follow_map(store, load_config(config_file)) == []
    # A ticket added now without a tracker word is added as before.
    added, _ = store.add_ticket(project="api", title="t", created_by="x")
    assert (added.priority, added.follows_tracker) == (50, False)
