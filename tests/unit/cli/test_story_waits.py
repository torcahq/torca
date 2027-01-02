"""STORY-WAITS: what a new ticket would wait for, and because of which file."""

import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from torca_testing.prefect_harness import scaled

from torca.config.load import load_config
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.control import storyimport, waits
from torca.core.intake import IntakeDeps, intake_pass
from torca.mcp.tools import tickets as mcp_tickets
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.prefect_io import PrefectError
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[tickets]
required_sections = ["Why"]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
base_branch = "main"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
base_branch = "main"
"""

BODY = "## Why\n\nx\n"
NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()


def stored(store: Store, state: ItemState, project: str = "api", **keys: Any) -> int:
    row = store.add_ticket(
        project=project, title="Stored", created_by="cli:x", state=ItemState.HELD, **keys
    )[0]
    if state is not ItemState.HELD:
        with store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, row.id))
    return row.id


def ticket(ref: str, **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": f"Do {ref}", "project": "api", "body": BODY, **keys}


def document(*tickets: dict[str, Any], **top: Any) -> str:
    return json.dumps({"schema": "torca.tickets/1", "tickets": list(tickets), **top})


def check(text: str, pauses: list[Pause] | None = None) -> dict[str, waits.TicketWaits]:
    plan = storyimport.read(None, "t", text=text, may_register=False)
    return waits.check(plan, lambda: pauses or [])


def entries(found: dict[str, waits.TicketWaits], ref: str, kind: str) -> list[waits.Wait]:
    return [w for w in found[ref].would_wait_for if w.kind == kind]


def test_overlap_with_a_running_and_a_reviewed_ticket(store: Store) -> None:
    running = stored(store, ItemState.RUNNING, touches=["src/a.py"])
    reviewed = stored(store, ItemState.IN_REVIEW, touches=["docs/x.md"])
    found = check(document(ticket("a", touches=["src/a.py"]), ticket("b", touches=["docs/"])))
    [hit] = entries(found, "a", "overlap")
    assert (hit.ticket, hit.ref, hit.path) == (running, None, "src/a.py")
    assert hit.text == f"would wait for ticket {running}: both change src/a.py"
    [hit] = entries(found, "b", "overlap")
    assert (hit.ticket, hit.path) == (reviewed, "docs/")


def test_other_base_other_repository_and_other_paths_do_not_overlap(store: Store) -> None:
    stored(store, ItemState.RUNNING, touches=["src/a.py"], base="release")
    stored(store, ItemState.RUNNING, project="web", touches=["src/a.py"])
    stored(store, ItemState.RUNNING, touches=["src/b.py"])
    found = check(document(ticket("a", touches=["src/a.py"])))
    assert found["a"].would_wait_for == []


def test_a_ticket_in_the_same_file_overlaps_the_one_after_it() -> None:
    found = check(document(ticket("a", touches=["src/a.py"]), ticket("b", touches=["src/"])))
    assert found["a"].would_wait_for == []
    [hit] = entries(found, "b", "overlap")
    assert (hit.ticket, hit.ref, hit.path) == (None, "a", "src/")
    assert hit.text == 'would wait for "a" of this file: both change src/'


def test_after_and_unknown_overlap_note(store: Store) -> None:
    first = stored(store, ItemState.READY)
    done = stored(store, ItemState.DONE)
    found = check(
        document(
            ticket("a"),
            ticket("b", after=["a", first, done]),
        )
    )
    after = entries(found, "b", "after")
    assert [(w.ticket, w.ref) for w in after] == [(None, "a"), (first, None)]
    assert "no touches" in found["b"].wait_notes[0]


def test_ready_overlap_is_a_hint(store: Store) -> None:
    held = stored(store, ItemState.HELD, touches=["src/a.py"], priority=60)
    stored(store, ItemState.READY, touches=["src/a.py"], priority=10)  # goes after the new one
    found = check(document(ticket("a", touches=["src/a.py"], priority=50)))
    assert entries(found, "a", "overlap") == []
    [hint] = entries(found, "a", "ready_overlap")
    assert (hint.ticket, hint.path) == (held, "src/a.py")
    assert hint.text.startswith("hint:")


def test_hold_on_overlap_off_gives_no_overlap(store: Store, config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text(
        CONFIG.replace(
            "[projects.web]", "[projects.api.landing]\nhold_on_overlap = false\n\n[projects.web]"
        )
    )
    stored(store, ItemState.RUNNING, touches=["src/a.py"])
    stored(store, ItemState.READY, touches=["src/a.py"])
    found = check(document(ticket("a", touches=["src/a.py"])))
    assert found["a"].would_wait_for == []


def test_shared_paths_never_overlap(store: Store, config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text(
        CONFIG.replace(
            "[projects.web]", '[projects.api.landing]\nshared = ["CHANGELOG.md"]\n\n[projects.web]'
        )
    )
    stored(store, ItemState.RUNNING, touches=["CHANGELOG.md"])
    found = check(document(ticket("a", touches=["CHANGELOG.md"])))
    assert found["a"].would_wait_for == []


def test_pause_of_the_repository_and_of_all() -> None:
    since = NOW - timedelta(hours=1)
    pauses = [
        Pause(scope=PauseScope("repo", "web"), reason=PauseReason.MANUAL, since=since, set_by="x"),
        Pause(scope=PauseScope("repo", "api"), reason=PauseReason.MANUAL, since=since, set_by="x"),
    ]
    found = waits.check(
        storyimport.read(None, "t", text=document(ticket("a")), may_register=False),
        lambda: pauses,
    )
    [hit] = entries(found, "a", "paused")
    assert hit.text.startswith("paused: repo:api")


def test_unreadable_pauses_are_a_note() -> None:
    def broken() -> list[Pause]:
        raise PrefectError("down")

    found = waits.check(
        storyimport.read(None, "t", text=document(ticket("a")), may_register=False), broken
    )
    assert any("pauses could not be read" in n for n in found["a"].wait_notes)


def test_whole_top_folder_is_a_warning() -> None:
    plan = storyimport.read(
        None, "t", text=document(ticket("a", touches=["docs/", "src/a.py"])), may_register=False
    )
    [warning] = [w for w in plan.warnings if w.field == "touches"]
    assert "docs/" in warning.message
    assert "src/a.py" not in warning.message


def test_check_and_intake_dry_run_name_the_same_ticket_and_path(store: Store) -> None:
    config = load_config(None)
    running = stored(store, ItemState.RUNNING, touches=["src/app/"])
    found = check(document(ticket("a", touches=["src/app/x.py"])))
    [hit] = entries(found, "a", "overlap")
    # The same store, the ticket added and ready, a dry run of the intake pass.
    added = stored(store, ItemState.READY, touches=["src/app/x.py"])
    prefect = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    prefect.publish_host_report(
        HostReport(
            host="worker-1",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=3, used=0),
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
    done = intake_pass(deps, dry_run=True)
    [reason] = [r for ref, r in done.reasons.items() if ref.id == str(added)]
    assert reason.args == {"ticket": str(hit.ticket), "path": hit.path}
    assert hit.ticket == running


def test_the_check_writes_nothing(store: Store) -> None:
    stored(store, ItemState.RUNNING, touches=["src/a.py"])
    before = [(t.id, t.state, t.updated_at) for t in store.list_tickets()]
    events = len(store.list_events())
    check(document(ticket("a", touches=["src/a.py"])))
    assert [(t.id, t.state, t.updated_at) for t in store.list_tickets()] == before
    assert len(store.list_events()) == events


def test_mcp_validate_and_add_show_what_a_ticket_waits_for(store: Store) -> None:
    running = stored(store, ItemState.RUNNING, touches=["src/a.py"])
    text = document(ticket("a", touches=["src/a.py"]), ticket("b"))
    checked = mcp_tickets.validate(None, text)
    [entry] = checked["tickets"][0]["would_wait_for"]
    assert (entry["kind"], entry["ticket"], entry["ref"], entry["path"]) == (
        "overlap",
        running,
        None,
        "src/a.py",
    )
    assert checked["tickets"][1]["wait_notes"]
    assert any(
        w["field"] == "touches"
        for w in mcp_tickets.validate(None, document(ticket("c", touches=["tests/"])))["warnings"]
    )
    added = mcp_tickets.add(None, text)
    assert added["would_wait_for"]["a"][0]["ticket"] == running
    assert added["would_wait_for"]["b"] == []


def test_five_thousand_tickets_and_fifty_in_a_file_stay_fast(store: Store) -> None:
    with store.transaction() as db:
        for n in range(5000):
            row = store.add_ticket(
                db=db,
                project="api",
                title=f"T{n}",
                created_by="cli:x",
                touches=[f"src/m{n % 400}/f{n}.py"],
                state=ItemState.HELD,
            )[0]
            state = (
                ItemState.RUNNING
                if n % 20 == 0
                else ItemState.HELD
                if n % 10 == 1
                else ItemState.READY
                if n % 10 == 2
                else ItemState.DONE
            )
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, row.id))
    tickets = [ticket(f"t{n}", touches=[f"src/m{n}/f{n * 7}.py", "lib/"]) for n in range(50)]
    plan = storyimport.read(None, "t", text=document(*tickets), may_register=False)
    started = time.perf_counter()
    found = waits.check(plan, lambda: [])
    assert time.perf_counter() - started < scaled(3.0)  # about 1.4 s on a slow macOS runner
    assert len(found) == 50


def test_push_to_waits_for_a_running_ticket_and_an_earlier_one_of_the_file(store: Store) -> None:
    running = stored(store, ItemState.RUNNING, push_to="feat")
    stored(store, ItemState.IN_REVIEW, push_to="other")
    got = check(
        document(
            ticket("a", push_to="refs/heads/feat"),
            ticket("b", push_to="other"),
            ticket("c", push_to="new"),
            ticket("d", push_to="new"),
            ticket("e", project="web", push_to="feat"),
        )
    )
    a = got["a"].would_wait_for
    assert [(w.kind, w.ticket) for w in a] == [("push_to", running)]
    assert a[0].text == f"would wait for ticket {running}, which pushes onto feat"
    assert got["b"].would_wait_for == []
    assert got["c"].would_wait_for == []
    d = got["d"].would_wait_for
    assert [(w.kind, w.ref) for w in d] == [("push_to", "c")]
    assert got["e"].would_wait_for == []
