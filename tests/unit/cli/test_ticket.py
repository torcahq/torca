import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.config.schema import PrefectConfig
from torca.control import tickets as control
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.plugins import ItemRef
from torca.prefect_io import StateType
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (config_folder / "torca.toml").write_text(CONFIG)
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    return data


@pytest.fixture(autouse=True)
def prefect(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst")
    monkeypatch.setattr(control, "connect", lambda *_: fake)
    return fake


@pytest.fixture
def store(bridge: Path) -> Store:
    return Store.in_data_dir()


def run(*arguments: str, stdin: str | bytes | None = None) -> Result:
    return CliRunner().invoke(app, ["ticket", *arguments], input=stdin)


def ok(*arguments: str, stdin: str | bytes | None = None) -> str:
    result = run(*arguments, stdin=stdin)
    assert result.exit_code == 0, result.output
    return result.stdout


def add(title: str = "Add export", *arguments: str) -> None:
    ok("add", title, "--repo", "api", *arguments)


def batch(*lines: dict[str, Any] | str) -> tuple[int, list[dict[str, Any]]]:
    text = "".join((x if isinstance(x, str) else json.dumps(x)) + "\n" for x in lines)
    result = run("add", "--json", "-", stdin=text)
    return result.exit_code, [json.loads(line) for line in result.stdout.splitlines()]


def without_queue(
    result: tuple[int, list[dict[str, Any]]],
) -> tuple[int, list[dict[str, Any]]]:
    """The lines of a call without the queue every ticket is put in (QUEUE-NO-DEFAULT)."""
    code, out = result
    return code, [{k: v for k, v in x.items() if k != "queue"} for x in out if "queues" not in x]


def line(title: str = "t", **keys: Any) -> dict[str, Any]:
    return {"title": title, "repo": "api", **keys}


def start_run(
    store: Store, prefect: FakePrefectIO, ticket_id: int, installation: str, name: str = "tickets"
) -> str:
    """Claim the ticket and give it a Running job run, as intake and a worker would."""
    tracker = TicketsTracker(name, store=store)
    item = tracker.get(ItemRef(tracker=name, id=str(ticket_id)))
    assert item is not None
    assert tracker.claim(item, f"claim-{ticket_id}-{installation}", 1).ok
    info = prefect._create(
        prefect.JOB_DEPLOYMENT,
        parameters={},
        idempotency_key=f"torca:{installation}:{name}:{ticket_id}:r1",
        name=None,
        tags=[
            "torca",
            f"torca-ticket:{name}/{ticket_id}",
            f"torca-key:torca:{installation}:{name}:{ticket_id}:r1",
        ],
        work_queue_name="default",
        scheduled_time=None,
    )
    prefect.set_run_state(info.id, StateType.RUNNING)
    return info.id


def test_ticket_roundtrip(store: Store, prefect: FakePrefectIO) -> None:
    add("Add export", "--body", "As CSV.", "--label", "ui", "--priority", "70")
    assert "Add export" in ok("list")

    run_id = start_run(store, prefect, 1, "inst")
    tracker = TicketsTracker(store=store)
    ref = ItemRef(tracker="tickets", id="1")
    store.set_result(1, dedup_key="job-1", branch="torca/1-add-export", cost_usd=1.25)
    tracker.link_pr(ref, "https://example.org/example-org/api/pull/1")
    tracker.comment(ref, "Exports work.", "result:job-1")
    store.add_ticket_event(1, "flag", body="DECIDE: which separator?")

    view = json.loads(ok("show", "1", "--json"))
    assert view["state"] == "claimed"
    assert (view["runs"], view["attempts"]) == (1, 0)
    assert view["branch"] == "torca/1-add-export"
    assert view["cost_usd"] == 1.25
    assert view["summary"] == "Exports work."
    assert view["flags"] == ["DECIDE: which separator?"]
    assert view["run_url"] == f"http://127.0.0.1:4210/runs/flow-run/{run_id}"
    assert view["run_state"] == "Running"
    assert view["changed_files"] == []
    assert view["created_by"].startswith("cli:")

    text = ok("show", "1")
    for wanted in ("state: claimed", "cost: 1.25 USD", "pull request: https://", run_id, "As CSV."):
        assert wanted in text


def test_show_without_prefect_still_shows_the_ticket(store: Store, prefect: FakePrefectIO) -> None:
    add()
    start_run(store, prefect, 1, "inst")
    prefect.unavailable = True
    view = json.loads(ok("show", "1", "--json"))
    assert view["run_url"] is None
    assert "unavailable" in view["run_error"]
    assert view["changed_files"] == []


@pytest.mark.parametrize(
    ("ui_url", "base"),
    [
        (None, "http://127.0.0.1:4210"),
        ("https://prefect.example.com", "https://prefect.example.com"),
        ("https://prefect.example.com/", "https://prefect.example.com"),
        ("https://example.com/prefect/", "https://example.com/prefect"),
        ("https://user:secret@prefect.example.com", "https://prefect.example.com"),
    ],
)
def test_run_url(ui_url: str | None, base: str) -> None:
    prefect = PrefectConfig(ui_url=ui_url)
    assert control._run_url(prefect, "abc") == f"{base}/runs/flow-run/abc"


def test_show_uses_ui_url(config_folder: Path, store: Store, prefect: FakePrefectIO) -> None:
    table = '\n[prefect]\nui_url = "https://prefect.example.com/"\n'
    (config_folder / "torca.toml").write_text(CONFIG + table)
    add()
    run_id = start_run(store, prefect, 1, "inst")
    url = f"https://prefect.example.com/runs/flow-run/{run_id}"
    assert json.loads(ok("show", "1", "--json"))["run_url"] == url
    assert url in ok("show", "1")


def test_add_options_and_body_file(store: Store, tmp_path: Path) -> None:
    add("first", "--external-ref", "ws:a")
    add("second")
    body = tmp_path / "body.md"
    body.write_text("From a file.")
    add(
        "third",
        "-F", str(body),
        "--after", "ref:ws:a",
        "--after", "2",
        "--model", "opus",
        "--timeout", "60",
        "--max-turns", "5",
        "--route", "default",
    )  # fmt: skip
    ticket = store.get_ticket(3)
    assert ticket is not None
    assert (ticket.body, ticket.after) == ("From a file.", (1, 2))
    assert ticket.overrides.model_dump(exclude_none=True) == {
        "model": "opus",
        "timeout_s": 60,
        "max_turns": 5,
        "route": "default",
    }
    ok("add", "fourth", "--repo", "api", "-F", "-", stdin="From stdin.")
    fourth = store.get_ticket(4)
    assert fourth is not None
    assert fourth.body == "From stdin."


@pytest.mark.parametrize(
    ("arguments", "code"),
    [
        (["add", "t"], 2),
        (["add", "--repo", "api"], 2),
        (["add", "t", "--repo", "nope"], 6),
        (["add", "t", "--repo", "api", "--route", "nope"], 6),
        (["add", "t", "--repo", "api", "--after", "99"], 1),
        (["add", "t", "--repo", "api", "--after", "x"], 2),
        (["add", "t", "--repo", "api", "--priority", "101"], 1),
        (["add", "t", "--repo", "api", "--push-to=--force"], 1),
        (["add", "t", "--repo", "api", "--body", "a", "-F", "b"], 2),
        (["add", "t", "--json", "-"], 2),
        (["add", "--json", "file"], 2),
        (["show", "9"], 6),
        (["cancel", "9"], 6),
        (["requeue", "9"], 6),
        (["list", "--since", "yesterday"], 2),
    ],
)
def test_refusals(arguments: list[str], code: int, store: Store) -> None:
    result = run(*arguments)
    assert result.exit_code == code, result.output
    assert store.list_tickets() == []


def test_add_json_lines(store: Store) -> None:
    code, out = without_queue(batch(line("one"), line("two", priority=200), line("three")))
    assert code == 7
    assert out[0] == {"line": 1, "id": 1, "created": True}
    assert out[1]["line"] == 2
    assert "priority" in out[1]["error"]
    assert "id" not in out[1]
    assert out[2] == {"line": 3, "id": 2, "created": True}
    assert [t.title for t in store.list_tickets()] == ["one", "three"]


def test_add_json_bad_lines_fail_alone(store: Store) -> None:
    text = b'not json\n[1]\n\n{"title": "\xff"}\n' + json.dumps(line(colour="x")).encode()
    text += b"\n" + json.dumps(line("good")).encode()
    result = run("add", "--json", "-", stdin=text)
    assert result.exit_code == 7
    out = [json.loads(x) for x in result.stdout.splitlines()]
    out = [x for x in out if "queues" not in x]
    assert [x["line"] for x in out] == [1, 2, 4, 5, 6]
    assert [("error" in x) for x in out] == [True, True, True, True, False]
    assert [t.title for t in store.list_tickets()] == ["good"]


def test_external_ref_twice_one_ticket(store: Store) -> None:
    same = line(external_ref="ws:a:s1")
    assert without_queue(batch(same)) == (0, [{"line": 1, "id": 1, "created": True}])
    assert without_queue(batch(same)) == (0, [{"line": 1, "id": 1, "created": False}])
    assert without_queue(batch(same, same))[1][1] == {"line": 2, "id": 1, "created": False}
    assert len(store.list_tickets()) == 1


def test_start_ref_push_to_stored(store: Store) -> None:
    add("cli", "--start-ref", "feature/a", "--push-to", "feature/b")
    batch(line("json", start_ref="feature/c", push_to="feature/d"))
    stored = [(t.start_ref, t.push_to) for t in store.list_tickets()]
    assert stored == [("feature/a", "feature/b"), ("feature/c", "feature/d")]


def test_list_since_json(bridge: Path) -> None:
    moments = iter([datetime(2026, 1, day, tzinfo=UTC) for day in (1, 3)])
    old = Store.in_data_dir(clock=lambda: next(moments))
    for title in ("old", "new"):
        old.add_ticket(project="api", title=title, created_by="test", external_ref=title)
    for since in ("2026-01-02T00:00:00Z", "2026-01-02", "2026-01-03T00:00:00+00:00"):
        view = json.loads(ok("list", "--since", since, "--json"))
        assert [t["external_ref"] for t in view["tickets"]] == ["new"]
    assert len(json.loads(ok("list", "--json"))["tickets"]) == 2
    assert json.loads(ok("list", "--state", "done", "--json"))["tickets"] == []


def test_list_attention(store: Store) -> None:
    for title in ("fine", "blocked", "flagged", "answered"):
        add(title)
    tracker = TicketsTracker(store=store)
    # Flags from before a requeue are gone; one recorded just before blocking still shows.
    store.add_ticket_event(2, "flag", body="GAP: no test data")
    tracker.set_state(ref_of(2), ItemState.CANCELLED)
    tracker.requeue(ref_of(2))
    item = tracker.get(ref_of(2))
    assert item is not None
    assert tracker.claim(item, "c2", 1).ok
    tracker.set_state(ref_of(2), ItemState.RUNNING)
    store.add_ticket_event(2, "flag", body="GAP: no schema")
    tracker.release(ref_of(2), "c2", "blocked", "failed", "attempt")
    store.add_ticket_event(3, "flag", body="DECIDE: which\nname?")
    store.add_ticket_event(4, "flag", body="DECIDE: old")
    tracker.set_state(ref_of(4), ItemState.CANCELLED)

    assert ok("list", "--attention").splitlines() == [
        "#2  blocked  blocked  [GAP: no schema]",
        "#3  ready  flagged  [DECIDE: which name?]",
    ]


def ref_of(ticket_id: int) -> ItemRef:
    return ItemRef(tracker="tickets", id=str(ticket_id))


def test_cancel_running_cancels_run(store: Store, prefect: FakePrefectIO) -> None:
    add()
    run_id = start_run(store, prefect, 1, "inst")
    other = start_run_of_other_installation(prefect)
    assert "cancelled 1 run(s)" in ok("cancel", "1")
    assert prefect.get_run(run_id).state.type is StateType.CANCELLING  # type: ignore[union-attr]
    assert prefect.get_run(other).state.type is StateType.SCHEDULED  # type: ignore[union-attr]
    ticket = store.get_ticket(1)
    assert ticket is not None
    assert (ticket.state, ticket.claim_id) == (ItemState.CANCELLED, None)


def start_run_of_other_installation(prefect: FakePrefectIO) -> str:
    return prefect._create(
        prefect.JOB_DEPLOYMENT,
        parameters={},
        idempotency_key="torca:other:tickets:1:r1",
        name=None,
        tags=["torca-ticket:tickets/1", "torca-key:torca:other:tickets:1:r1"],
        work_queue_name="default",
        scheduled_time=None,
    ).id


def test_cancel_with_prefect_down_can_be_repeated(store: Store, prefect: FakePrefectIO) -> None:
    add()
    run_id = start_run(store, prefect, 1, "inst")
    prefect.unavailable = True
    assert run("cancel", "1").exit_code == 3
    assert store.get_ticket(1).state is ItemState.CANCELLED  # type: ignore[union-attr]
    prefect.unavailable = False
    assert json.loads(ok("cancel", "1", "--json"))["cancelled_runs"] == [run_id]


def test_cancel_ready_needs_no_prefect_and_requeue(store: Store, prefect: FakePrefectIO) -> None:
    add()
    prefect.unavailable = True
    ok("cancel", "1")
    assert json.loads(ok("requeue", "1", "--reset", "--json")) == {"id": 1, "state": "ready"}


def test_requeue_and_cancel_refuse_wrong_states(store: Store) -> None:
    add()
    tracker = TicketsTracker(store=store)
    item = tracker.get(ref_of(1))
    assert item is not None
    assert tracker.claim(item, "c", 1).ok
    tracker.set_state(ref_of(1), ItemState.RUNNING)
    result = run("requeue", "1")
    assert result.exit_code == 1
    assert "cannot requeue" in result.stderr
    tracker.release(ref_of(1), "c", "blocked", "no", "attempt")
    tracker.requeue(ref_of(1))
    tracker.set_state(ref_of(1), ItemState.CANCELLED)
    assert run("cancel", "1").exit_code == 0  # cancelling again changes nothing
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done' WHERE id = 1")
    assert run("cancel", "1").exit_code == 1


def test_json_batch_chain_by_ref(store: Store) -> None:
    first = line("one", external_ref="ws:a:s1")
    second = line("two", external_ref="ws:a:s2", after=["ws:a:s1"])
    assert batch(first, second)[0] == 0
    assert store.get_ticket(2).after == (1,)  # type: ignore[union-attr]
    assert [t.id for t in store.list_tickets(unblocked=True)] == [1]


def test_json_batch_failed_prerequisite(store: Store) -> None:
    code, out = batch(
        line("one", external_ref="ws:a:s1", priority=-1),
        line("two", external_ref="ws:a:s2", after=["ws:a:s1"]),
        line("three", after=["ws:a:s2"]),
        line("four", after=["ws:unknown"]),
    )
    assert code == 7
    assert out[1]["error"] == "prerequisite line 1 failed"
    assert out[2]["error"] == "prerequisite line 2 failed"
    assert "unknown prerequisite" in out[3]["error"]
    assert store.list_tickets() == []


def test_named_tickets_tracker_finds_runs(
    config_folder: Path, store: Store, prefect: FakePrefectIO
) -> None:
    """Intake tags runs with the configured tracker name; the commands must look for that one."""
    # "board" sorts before the default "tickets" tracker the loader adds, so it is the one used.
    (config_folder / "torca.toml").write_text(CONFIG + '\n[trackers.board]\ntype = "tickets"\n')
    add()
    run_id = start_run(store, prefect, 1, "inst", name="board")
    assert "cancelled 1 run(s)" in ok("cancel", "1")
    assert prefect.get_run(run_id).state.type is StateType.CANCELLING  # type: ignore[union-attr]


def state_of(store: Store, ticket_id: int) -> ItemState:
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    return ticket.state


def test_add_held_not_listed_ready(store: Store) -> None:
    add("cli", "--held")
    batch(line("json", held=True), line("free", held=False))
    assert [state_of(store, i) for i in (1, 2, 3)] == [
        ItemState.HELD,
        ItemState.HELD,
        ItemState.READY,
    ]
    assert [i.ref.id for i in TicketsTracker(store=store).list_ready(10)] == ["3"]
    for ticket_id in (1, 2):
        events = store.ticket_events(ticket_id)
        assert [(e.kind, e.data) for e in events] == [("state", {"to": "held"})]
    view = json.loads(ok("list", "--state", "held", "--json"))
    assert [t["id"] for t in view["tickets"]] == [1, 2]
    assert "held" in ok("list")


def test_approve_moves_to_ready(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    add("one", "--held")
    add("two", "--held")
    assert json.loads(ok("approve", "1", "--yes", "--json")) == {"approved": [1], "skipped": []}
    assert state_of(store, 1) is ItemState.READY
    assert store.ticket_events(1)[-1].data == {"from": "held", "to": "ready"}

    monkeypatch.setattr("torca.cli.ticket._is_tty", lambda: True)
    declined = run("approve", "2", stdin="n\n")
    assert declined.exit_code == 1
    assert state_of(store, 2) is ItemState.HELD
    accepted = run("approve", "2", "--json", stdin="y\n")
    assert accepted.exit_code == 0, accepted.output
    assert "#2  api  two" in accepted.stderr
    # The test runner echoes the answer to stdout, ahead of the JSON.
    report = accepted.stdout[accepted.stdout.index("{") :]
    assert json.loads(report) == {"approved": [2], "skipped": []}
    assert state_of(store, 2) is ItemState.READY


def test_approve_requires_tty_or_yes(store: Store) -> None:
    add("one", "--held")
    result = run("approve", "1", stdin="y\n")
    assert result.exit_code == 2
    # CI renders the usage error in colour: compare without ANSI codes and box wrapping.
    plain = " ".join(re.sub(r"\x1b\[[0-9;]*m", "", result.stderr).replace("│", " ").split())
    assert "--yes" in plain
    assert state_of(store, 1) is ItemState.HELD


def test_approve_skips_non_held_partial_exit(store: Store) -> None:
    add("held", "--held")
    add("ready")
    result = run("approve", "1", "2", "9", "1", "--yes", "--json")
    assert result.exit_code == 7
    assert json.loads(result.stdout) == {
        "approved": [1],
        "skipped": [
            {"id": 2, "reason": "not held: it is ready"},
            {"id": 9, "reason": "no ticket 9"},
        ],
    }
    assert state_of(store, 1) is ItemState.READY


def test_cancel_held(store: Store, prefect: FakePrefectIO) -> None:
    add("one", "--held")
    prefect.unavailable = True
    ok("cancel", "1")
    assert state_of(store, 1) is ItemState.CANCELLED
    assert run("approve", "1", "--yes").exit_code == 7
    assert state_of(store, 1) is ItemState.CANCELLED


def test_held_ticket_cannot_be_requeued(store: Store) -> None:
    add("one", "--held")
    assert run("requeue", "1").exit_code == 1
    assert state_of(store, 1) is ItemState.HELD


def test_new_ticket_with_tier_or_size_is_refused(store: Store) -> None:
    for flag in ("tier", "size"):
        code, out = batch(line(**{flag: "high"}))
        assert code == 7
        assert "no longer part of torca" in out[0]["error"]
        assert "`model`" in out[0]["error"]
    assert store.list_tickets() == []


def test_the_options_tier_and_size_are_gone(store: Store) -> None:
    assert run("add", "t", "--repo", "api", "--tier", "high").exit_code == 2
    assert run("add", "t", "--repo", "api", "--size", "L").exit_code == 2


def test_old_row_with_tier_resolves_with_the_model_of_the_project(store: Store) -> None:
    store.add_ticket(
        project="api",
        title="old",
        created_by="cli:test",
        overrides={"tier": "high", "size": "L", "max_turns": 5},
    )
    shown = json.loads(ok("show", "1", "--json"))
    resolved = shown["resolved"]
    assert resolved["model"] == "sonnet"  # the model of [defaults]: the tier is ignored
    assert resolved["limits"]["max_turns"] == 5
    assert resolved["layers"]["max_turns"] == "ticket"
    assert "tier" not in resolved
    assert (shown["overrides"]["tier"], shown["overrides"]["size"]) == ("high", "L")
    text = ok("show", "1")
    assert "ignored: tier=high, size=L (no longer part of torca; name a model)" in text
    assert "overrides: max_turns=5" in text
    assert "  model: sonnet (defaults)" in text


@pytest.mark.parametrize(
    ("scope", "waiting"),
    [("repo:api", "repo paused"), ("all", "all work paused"), ("repo:web", None)],
)
def test_show_says_that_a_pause_holds_the_ticket(
    scope: str, waiting: str | None, prefect: FakePrefectIO
) -> None:
    add()
    pause = Pause(
        scope=PauseScope.parse(scope),
        reason=PauseReason.MANUAL,
        since=datetime(2026, 1, 1, tzinfo=UTC),
        set_by="cli:tester",
    )
    prefect.update_pauses(lambda env: env.model_copy(update={"pauses": [pause]}))

    assert json.loads(ok("show", "1", "--json"))["waiting"] == waiting
    assert (f"waiting: {waiting}" in ok("show", "1")) is (waiting is not None)


def test_touches_roundtrip_add_show(store: Store) -> None:
    add("Add export", "--touches", "./src/torca/plan.py", "--touches", "docs/*.md")
    add("No touches")
    wanted = ["src/torca/plan.py", "docs/*.md"]

    assert json.loads(ok("show", "1", "--json"))["touches"] == wanted
    assert "touches: src/torca/plan.py, docs/*.md\n" in ok("show", "1")
    assert json.loads(ok("show", "2", "--json"))["touches"] == []
    assert "touches:" not in ok("show", "2")
    item = TicketsTracker(store=store).get(ref_of(1))
    assert item is not None
    assert item.touches == wanted
    with store.read() as db:
        rows = db.execute("SELECT touches_json FROM tickets ORDER BY id").fetchall()
    assert rows[1]["touches_json"] is None


@pytest.mark.parametrize("entry", ["../x", "src/../../x", "/etc/passwd", ".//x", "", "./"])
def test_touches_rejects_parent_and_absolute(entry: str, store: Store) -> None:
    result = run("add", "t", "--repo", "api", "--touches", entry)

    assert result.exit_code == 1
    assert f"touches entry {entry!r}" in result.stderr
    with pytest.raises(ValueError, match="touches entry"):
        store.add_ticket(project="api", title="t", created_by="test", touches=[entry])
    assert store.list_tickets() == []


def test_touches_json_input(store: Store) -> None:
    code, results = batch(
        line(touches=["./src/torca/gateway/", "src/**/*.py"]),
        line(touches=["../x"]),
        line(touches=["a"] * 51),
        line(touches=["a"] * 50),
    )

    assert code != 0
    assert "touches entry '../x'" in results[1]["error"]
    assert "at most 50" in results[2]["error"]
    first, last = (store.get_ticket(results[i]["id"]) for i in (0, 3))
    assert first is not None
    assert last is not None
    assert first.touches == ("src/torca/gateway/", "src/**/*.py")
    assert len(last.touches) == 50


def test_show_prints_why_a_ready_ticket_waits(store: Store) -> None:
    add()
    since = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    store.replace_wait_reasons(
        {
            1: (
                "no_machine",
                {"route": "default", "runner": None},
                "no host online for route default",
            )
        },
        since,
    )
    assert f"waiting: no host online for route default (since {since.isoformat()})" in ok(
        "show", "1"
    )
    view = json.loads(ok("show", "1", "--json"))
    assert view["waiting"] == "no host online for route default"
    assert view["waiting_code"] == "no_machine"
    assert view["waiting_args"] == {"route": "default", "runner": None}
    assert datetime.fromisoformat(view["waiting_since"]) == since
    assert datetime.fromisoformat(view["waiting_checked_at"]) == since

    ok("hold", "1")
    assert "waiting" not in ok("show", "1")


def test_show_names_the_ticket_that_holds_up_a_chain(store: Store) -> None:
    add("Root")  # 1
    add("Middle", "--after", "1")  # 2
    add("Last", "--after", "2")  # 3
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'blocked' WHERE id = 1")
    since = datetime(2026, 12, 23, 8, 0, tzinfo=UTC)
    store.replace_wait_reasons(
        {
            2: ("after", {"tickets": [1]}, "waits for ticket 1"),
            3: ("after", {"tickets": [2]}, "waits for ticket 2"),
        },
        since,
    )
    assert "waiting: waits for ticket 2 (held up by 1, blocked) (since" in ok("show", "3")
    assert json.loads(ok("show", "3", "--json"))["held_up_by"] == 1
    # The next ticket is the root itself: nothing to add.
    shown = ok("show", "2")
    assert "waiting: waits for ticket 1 (since" in shown
    assert "held up by" not in shown
    assert json.loads(ok("show", "2", "--json"))["held_up_by"] == 1


def test_cancel_in_review_leaves_the_pull_request(store: Store) -> None:
    add()
    tracker = TicketsTracker(store=store)
    item = tracker.get(ref_of(1))
    assert item is not None
    assert tracker.claim(item, "c", 1).ok
    tracker.set_state(ref_of(1), ItemState.RUNNING)
    tracker.set_state(ref_of(1), ItemState.IN_REVIEW)
    tracker.link_pr(ref_of(1), "https://example.com/example-org/api/pull/7")

    out = ok("cancel", "1")

    assert "ticket 1 is cancelled" in out
    assert "https://example.com/example-org/api/pull/7 and its branch are left as they are" in out
    ticket = store.get_ticket(1)
    assert ticket is not None
    assert ticket.state is ItemState.CANCELLED


def _blocked_ticket(store: Store, pr_url: str | None = None) -> None:
    add()
    tracker = TicketsTracker(store=store)
    item = tracker.get(ref_of(1))
    assert item is not None
    assert tracker.claim(item, "c", 1).ok
    tracker.set_state(ref_of(1), ItemState.RUNNING)
    if pr_url:
        tracker.link_pr(ref_of(1), pr_url)
    tracker.set_state(ref_of(1), ItemState.BLOCKED)


def test_cancel_blocked_is_one_state_event_and_starts_no_run(
    store: Store, prefect: FakePrefectIO
) -> None:
    _blocked_ticket(store)
    before = len(store.ticket_events(1))

    out = ok("cancel", "1")

    assert "ticket 1 is cancelled" in out
    assert "left as they are" not in out
    ticket = store.get_ticket(1)
    assert ticket is not None
    assert ticket.state is ItemState.CANCELLED
    events = store.ticket_events(1)[before:]
    assert [(e.kind, e.data) for e in events] == [("state", {"from": "blocked", "to": "cancelled"})]
    assert ticket.runs == 1


def test_cancel_blocked_leaves_the_pull_request_and_requeue_keeps_the_counts(
    store: Store,
) -> None:
    _blocked_ticket(store, "https://example.com/example-org/api/pull/7")
    failures = store.get_ticket(1)
    assert failures is not None

    out = ok("cancel", "1")

    assert "https://example.com/example-org/api/pull/7 and its branch are left as they are" in out
    assert json.loads(ok("requeue", "1", "--json")) == {"id": 1, "state": "ready"}
    again = store.get_ticket(1)
    assert again is not None
    assert (again.attempts, again.infra_failures) == (failures.attempts, failures.infra_failures)


# ---------------------------------------- report and verdict (REPORT-SHOW)


def deliver(
    store: Store,
    delivers: str,
    *,
    verdict: str | None = None,
    text: str | None = None,
    truncated: bool = False,
) -> int:
    ticket, _ = store.add_ticket(
        project="api", title=f"A {delivers}", created_by="t", delivers=delivers, from_ref="main"
    )
    with store.transaction() as db:
        store.set_verdict(db, ticket.id, verdict)
    if text is not None:
        store.add_report(
            ticket.id,
            job_key="j1",
            run=1,
            commit="abc123",
            from_ref="main",
            verdict=verdict,
            truncated=truncated,
            text=text,
        )
    return ticket.id


def test_show_a_change_ticket_has_no_report_rows(store: Store) -> None:
    add()
    text = ok("show", "1")
    for word in ("delivers:", "verdict:", "read:", "report:"):
        assert word not in text
    view = json.loads(ok("show", "1", "--json"))
    assert (view["delivers"], view["verdict"], view["report"]) == ("change", None, None)


def test_show_a_report_prints_its_text(store: Store) -> None:
    tid = deliver(store, "report", text="The answer.\nSecond line.")
    text = ok("show", str(tid))
    assert "delivers: report" in text
    assert "verdict:" not in text
    assert "read: abc123 (from main)" in text
    assert "report:\n  The answer.\n  Second line." in text
    assert "(cut at 8 KB)" not in text
    view = json.loads(ok("show", str(tid), "--json"))
    assert view["delivers"] == "report"
    assert view["report"]["text"] == "The answer.\nSecond line."
    assert (view["report"]["commit"], view["report"]["from_ref"]) == ("abc123", "main")
    assert (view["report"]["truncated"], view["report"]["run"]) == (False, 1)
    assert view["report"]["at"]


def test_show_a_review_with_block(store: Store) -> None:
    tid = deliver(store, "review", verdict="block", text="Bad.\nVERDICT: BLOCK")
    text = ok("show", str(tid))
    assert "delivers: review" in text
    assert "verdict: BLOCK" in text
    assert "VERDICT: BLOCK" in text
    view = json.loads(ok("show", str(tid), "--json"))
    assert (view["delivers"], view["verdict"]) == ("review", "block")


def test_show_says_when_the_report_was_cut(store: Store) -> None:
    tid = deliver(store, "report", text="long text", truncated=True)
    assert ok("show", str(tid)).rstrip().endswith("(cut at 8 KB)")
    assert json.loads(ok("show", str(tid), "--json"))["report"]["truncated"] is True


def test_show_redacts_the_report(store: Store) -> None:
    secret = "ghp_" + "FAKE" + "a1B2" * 8
    tid = deliver(store, "report", text=f"token {secret}")
    assert secret not in ok("show", str(tid))
    assert secret not in ok("show", str(tid), "--json")


def test_list_carries_delivers_and_verdict(store: Store) -> None:
    add()
    pass_id = deliver(store, "review", verdict="pass")
    block_id = deliver(store, "review", verdict="block")
    rows = {t["id"]: t for t in json.loads(ok("list", "--json"))["tickets"]}
    assert (rows[1]["delivers"], rows[1]["verdict"]) == ("change", None)
    assert (rows[pass_id]["delivers"], rows[pass_id]["verdict"]) == ("review", "pass")
    assert rows[block_id]["verdict"] == "block"
    table = ok("list")
    assert f"({'BLOCK'})" in table
    assert "(PASS)" in table
    line = next(line for line in table.splitlines() if line.lstrip().startswith("1 "))
    assert "(" not in line.split("  TITLE")[0]


def _claim(store: Store, run: int) -> None:
    store.add_ticket_event(
        1, "claim", dedup_key=f"claim-{run}", data={"run": run, "claim_id": f"c{run}"}
    )


def _flags(store: Store) -> tuple[dict[str, Any], str]:
    return json.loads(ok("show", "1", "--json")), ok("show", "1")


def test_show_flags_one_run(store: Store) -> None:
    add("Add export")
    _claim(store, 1)
    store.add_ticket_event(1, "flag", body="GAP: a")
    view, text = _flags(store)
    assert view["flags"] == ["GAP: a"]
    assert view["flags_by_run"] == [{"run": 1, "text": "GAP: a", "current": True}]
    assert "flag: GAP: a" in text
    assert "earlier" not in text


def _release(store: Store, run: int, counted: str = "attempt") -> None:
    data = {"claim_id": f"c{run}", "counted": counted}
    store.add_ticket_event(1, "release", dedup_key=f"release-{run}", data=data)


def test_show_flags_only_first_run_has_flags(store: Store) -> None:
    add("Add export")
    _claim(store, 1)
    _release(store, 1)
    store.add_ticket_event(1, "flag", body="GAP: a", data={"job_key": "torca:i:tickets:1:r1"})
    _claim(store, 2)
    # While run 2 works, or when it was lost or only merged the base, the flag still counts.
    assert _flags(store)[0]["flags_by_run"] == [{"run": 1, "text": "GAP: a", "current": True}]
    _release(store, 2, "none")
    assert "\nflag: GAP: a" in _flags(store)[1]
    _claim(store, 3)
    _release(store, 3)  # a real run ended without a flag
    view, text = _flags(store)
    assert view["flags"] == ["GAP: a"]
    assert view["flags_by_run"] == [{"run": 1, "text": "GAP: a", "current": False}]
    assert "\nflag (run 1, earlier): GAP: a" in text


def test_show_flags_late_report_of_an_older_run(store: Store) -> None:
    add("Add export")
    _claim(store, 1)
    _claim(store, 2)
    store.add_ticket_event(1, "flag", body="GAP: old", data={"job_key": "torca:i:tickets:1:r1"})
    store.add_ticket_event(1, "flag", body="GAP: new", data={"job_key": "torca:i:tickets:1:r2"})
    assert _flags(store)[0]["flags_by_run"] == [
        {"run": 2, "text": "GAP: new", "current": True},
        {"run": 1, "text": "GAP: old", "current": False},
    ]


def test_show_flags_both_runs_have_flags(store: Store) -> None:
    add("Add export")
    _claim(store, 1)
    store.add_ticket_event(1, "flag", body="GAP: old")
    _claim(store, 2)
    store.add_ticket_event(1, "flag", body="DECIDE: new")
    view, text = _flags(store)
    assert view["flags"] == ["GAP: old", "DECIDE: new"]
    assert view["flags_by_run"] == [
        {"run": 2, "text": "DECIDE: new", "current": True},
        {"run": 1, "text": "GAP: old", "current": False},
    ]
    assert text.index("\nflag: DECIDE: new") < text.index("\nflag (run 1, earlier): GAP: old")


def test_show_flag_with_unknown_run(store: Store) -> None:
    add("Add export")
    store.add_ticket_event(1, "flag", body="GAP: a")
    view, text = _flags(store)
    assert view["flags"] == ["GAP: a"]
    assert view["flags_by_run"] == [{"run": None, "text": "GAP: a", "current": True}]
    assert "\nflag: GAP: a" in text
