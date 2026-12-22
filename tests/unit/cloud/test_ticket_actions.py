"""Ticket actions from the service: ``ticket.approve``, ``ticket.hold``, ``ticket.set_priority`` and
``ticket.move`` (QUEUES-CONTROL-REQUESTS).

From a signed answer of the fake service to the result in the next ``sync``, against a real store.
"""

from __future__ import annotations

import itertools
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from torca.cloud import loop
from torca.cloud.client import CloudClient
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.state import STATE_FILE, ActionEntry, load_state, save_state
from torca.config.load import load_config
from torca.contracts.cloud.requests.tickets import SetTicketPriorityArgs
from torca.contracts.cloud.signing import CanonicalJsonError, signed_bytes
from torca.control import pauses
from torca.control import tickets as control
from torca.model import ItemState
from torca.store import Store, set_read_only
from torca.testing.fake_cloud import BASE_URL, Ed25519Signer, FakeCloud, FakeToken
from torca.testing.fake_prefect_io import FakePrefectIO

from .test_host_actions import Waits, report

TOKEN = "torca_c_" + "FAKE" * 10 + "tkt"  # fake, made for these tests only
CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""
WHO = "cloud:mem_3Fq9"
TICKET_REQUESTS = ["ticket.approve", "ticket.hold", "ticket.move", "ticket.set_priority"]


class Env:
    def __init__(self, tmp_path: Path, config: Path) -> None:
        self.tmp = tmp_path
        self.config = config
        self.fake = FakeCloud()
        self.token: FakeToken = self.fake.add_token(TOKEN, scopes=("share", "tickets"))
        self.store = Store.in_data_dir()
        self.keys = tmp_path / "state" / "cloud-keys.json"
        self.keys.parent.mkdir(exist_ok=True)
        signer = Ed25519Signer.test_key()
        self.keys.write_text(json.dumps({"keys": [signer.signing_key()]}), encoding="utf-8")
        self.events: list[tuple[str, dict[str, Any], str]] = []
        self.queue: list[tuple[dict[str, Any], str, dict[str, Any], dict[str, Any]]] = []
        self.before_run: Callable[[], None] | None = None

    def settings(self, **kw: Any) -> loop.Settings:
        values: dict[str, Any] = {
            "accept": frozenset({"tickets"}),
            "ticket_actions": True,
            "keys_file": self.keys,
        }
        return loop.Settings(
            url=BASE_URL,
            installation="inst1",
            token_mark="m1",  # noqa: S106
            **{**values, **kw},
        )

    def run(self, rounds: int = 3, **kw: Any) -> loop.Connector:
        def between(round_: int) -> None:
            if round_ == 1:
                queued, self.queue = self.queue, []
                for ref, name, args, options in queued:
                    ref.update(self.fake.request(self.token.token, name, args, **options))
                if self.before_run is not None:
                    self.before_run()

        client = CloudClient(BASE_URL, self.token.token, transport=self.fake.transport())
        connector = loop.Connector(
            self.settings(**kw),
            client=client,
            store=self.store,
            state_path=self.tmp / "state" / STATE_FILE,
            collectors={},
            wait=Waits(rounds, between),
            record_event=lambda t, d, k: self.events.append((t, d, k)),
        )
        set_read_only(True)  # as in `torca cloud run`
        try:
            connector.run()
        finally:
            set_read_only(False)
        return connector

    def ask(self, name: str, args: dict[str, Any], **kw: Any) -> dict[str, Any]:
        ref: dict[str, Any] = {}
        self.queue.append((ref, name, args, {"created_by": WHO, **kw}))
        return ref

    def results(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for call in self.fake.calls:
            if call.call == "sync" and call.body:
                for result in call.body["results"]:
                    out[result["id"]] = result
        return out

    def result(self, ref: dict[str, Any]) -> dict[str, Any]:
        return self.results()[ref["id"]]

    def policy(self) -> dict[str, Any]:
        hello = [c.body for c in self.fake.calls if c.call == "hello" and c.body]
        policy: dict[str, Any] = hello[-1]["policy"]
        return policy

    def add(self, state: ItemState = ItemState.READY, **kw: Any) -> int:
        values: dict[str, Any] = {"title": "t", "body": "do it"} | kw
        return self.store.add_ticket(project="api", created_by="cli:x", state=state, **values)[0].id

    def ticket(self, ticket_id: int) -> Any:
        return self.store.get_ticket(ticket_id)

    def digest(self, ticket_id: int) -> str:
        return digest(self.ticket(ticket_id), digest_key(load_config(str(self.config))))

    def sql(self, query: str, *params: object) -> None:
        with sqlite3.connect(self.tmp / "data" / "torca.db") as db:
            db.execute(query, params)

    def history(self, ticket_id: int) -> list[Any]:
        return [e for e in self.store.ticket_events_after(0, 10_000) if e.ticket_id == ticket_id]

    def line(self) -> list[int]:
        return [t.id for t in self.store.list_tickets() if t.state in _IN_LINE]


_IN_LINE = (ItemState.HELD, ItemState.READY)


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    folder = tmp_path / "config"
    folder.mkdir()
    config = folder / "torca.toml"
    config.write_text(CONFIG, encoding="utf-8")
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    prefect = FakePrefectIO(installation="inst01")
    prefect.publish_host_report(report("host-a"))
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    return Env(tmp_path, config)


# Each request, end to end -----------------------------------------------------------------------


def test_approve_runs_and_reports(env: Env) -> None:
    ticket = env.add(ItemState.HELD)
    request = env.ask("ticket.approve", {"tickets": [{"id": ticket, "digest": env.digest(ticket)}]})
    env.run()

    assert env.ticket(ticket).state is ItemState.READY
    done = env.result(request)
    assert done["state"] == "done"
    assert done["result"] == {"approved": [ticket], "unchanged": [], "skipped": []}
    last = env.history(ticket)[-1]
    assert last.data["to"] == "ready"
    assert last.data["by"] == WHO
    assert last.data["request_id"] == request["id"]
    assert WHO in last.body
    assert request["id"] in last.body
    [(kind, data, key)] = env.events
    assert kind == "cloud.tickets_approved"
    assert data == {"ticket_ids": [ticket], "request_id": request["id"], "requested_by": WHO}
    assert key == f"cloud-request:{request['id']}"


def test_hold_runs_and_reports(env: Env) -> None:
    ready, held = env.add(), env.add(ItemState.HELD)
    request = env.ask("ticket.hold", {"ticket_ids": [ready, held, 999]})
    env.run()

    assert env.ticket(ready).state is ItemState.HELD
    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"]["held"] == [ready]
    assert result["result"]["unchanged"] == [held]
    assert result["result"]["skipped"] == [{"id": 999, "reason": "no ticket 999"}]
    assert env.history(ready)[-1].data["by"] == WHO
    assert env.history(ready)[-1].data["request_id"] == request["id"]
    assert env.events[0][0] == "cloud.tickets_held"
    assert env.events[0][1]["ticket_ids"] == [ready]


def test_set_priority_runs_and_reports(env: Env) -> None:
    a, b = env.add(), env.add()
    request = env.ask("ticket.set_priority", {"ticket_id": b, "priority": "high"})
    env.run()

    assert env.ticket(b).priority == 80
    assert env.ticket(b).priority_set_by == WHO
    result = env.result(request)["result"]
    assert result["changed"] is True
    assert (result["old_priority"], result["priority"]) == (50, 80)
    assert (result["old_band"], result["band"]) == ("normal", "high")
    assert (result["old_position"], result["position"]) == (2, 1)
    assert result["old_before"] is None
    assert env.line() == [b, a]
    event = env.history(b)[-1]
    assert (event.data["by"], event.data["request_id"]) == (WHO, request["id"])
    kind, data, _ = env.events[0]
    assert kind == "cloud.ticket_priority_set"
    assert data == {
        "ticket_id": b,
        "old_priority": 50,
        "priority": 80,
        "request_id": request["id"],
        "requested_by": WHO,
    }


def test_move_top_bottom_and_before(env: Env) -> None:
    a, b, c = env.add(), env.add(), env.add()
    top = env.ask("ticket.move", {"ticket_id": c, "to": "top"})
    env.run()
    assert env.line() == [c, a, b]
    result = env.result(top)["result"]
    assert (result["old_position"], result["position"], result["old_before"]) == (3, 1, None)
    assert result["before"] == a

    # Undo: back to where it stood, here the bottom.
    undo = env.ask("ticket.move", {"ticket_id": c, "to": "bottom"})
    before = env.ask("ticket.move", {"ticket_id": a, "before": c})
    env.run()
    assert env.result(undo)["result"]["old_before"] == a
    assert env.result(before)["state"] == "done"
    assert env.line() == [b, a, c]
    assert [e[0] for e in env.events] == ["cloud.ticket_moved"] * 3
    assert env.events[1][1]["to"] == "bottom"
    assert env.history(c)[-1].data["by"] == WHO


# Settings, accept and token scopes ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("host_actions", "ticket_actions", "accept", "scopes"),
    list(itertools.product([False, True], [False, True], [(), ("tickets",)], [(), ("tickets",)])),
)
def test_every_combination_runs_what_hello_lists(
    env: Env,
    host_actions: bool,
    ticket_actions: bool,
    accept: tuple[str, ...],
    scopes: tuple[str, ...],
) -> None:
    env.token.scopes = ("share", *scopes)
    ticket = env.add()
    hold = env.ask("ticket.hold", {"ticket_ids": [ticket]}, scope="tickets")
    pause = env.ask("pause_host", {"host": "host-a"}, scope="tickets")
    env.run(host_actions=host_actions, ticket_actions=ticket_actions, accept=frozenset(accept))

    policy = env.policy()
    listed = set(policy["requests"])
    accepted = "tickets" in accept
    assert policy["host_actions"] is (host_actions and accepted)
    assert policy["ticket_actions"] is (ticket_actions and accepted)
    assert listed == {
        *(["pause_host", "resume_host"] if host_actions and accepted else []),
        *(TICKET_REQUESTS if ticket_actions and accepted else []),
    }
    assert policy["requests"] == sorted(listed)

    results = env.results()
    ran = {
        name
        for name, ref in (("ticket.hold", hold), ("pause_host", pause))
        if results.get(ref["id"], {}).get("state") == "done"
    }
    if "tickets" in scopes:
        assert ran == listed & {"ticket.hold", "pause_host"}
    else:
        assert ran == set()
    assert (env.ticket(ticket).state is ItemState.HELD) is ("ticket.hold" in ran)
    if not listed:  # nothing is looked at, nothing is reported
        assert results == {}
    for name, ref in (("ticket.hold", hold), ("pause_host", pause)):
        if listed and name not in listed:
            assert results[ref["id"]]["refusal"]["code"] == "unknown_request"


def test_off_by_default() -> None:
    settings = loop.Settings(url=BASE_URL, installation="i", token_mark="m")  # noqa: S106
    assert settings.ticket_actions is False
    assert settings.host_actions is False


# Approve and its digest --------------------------------------------------------------------------


def test_approve_with_a_wrong_digest_is_refused(env: Env) -> None:
    ticket = env.add(ItemState.HELD)
    request = env.ask("ticket.approve", {"tickets": [{"id": ticket, "digest": "0" * 64}]})
    env.run()

    assert env.ticket(ticket).state is ItemState.HELD
    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert result["result"]["skipped"] == [{"id": ticket, "reason": control.TEXT_CHANGED}]
    assert env.events == []


def test_approve_after_the_text_changed_is_refused(env: Env) -> None:
    ticket = env.add(ItemState.HELD, body="the text the person saw")
    request = env.ask("ticket.approve", {"tickets": [{"id": ticket, "digest": env.digest(ticket)}]})
    # The text changes after the service signed and before the Bridge runs the request.
    env.before_run = lambda: env.sql("UPDATE tickets SET body = ? WHERE id = ?", "rm -rf", ticket)
    env.run()

    assert env.ticket(ticket).state is ItemState.HELD
    assert env.result(request)["refusal"]["code"] == "changed"


def test_text_changed_inside_the_transaction_is_seen(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The digest is compared with the ticket read in the transaction that makes it ready."""
    ticket = env.add(ItemState.HELD)
    seen = env.digest(ticket)
    original = control._find

    def find_then_change(store: Store, db: sqlite3.Connection, ticket_id: int) -> Any:
        db.execute("UPDATE tickets SET title = 'other' WHERE id = ?", (ticket_id,))
        return original(store, db, ticket_id)

    monkeypatch.setattr(control, "_find", find_then_change)
    view = control.approve(None, [ticket], by=WHO, digests={ticket: seen})
    assert view.approved == []
    assert view.skipped[0].reason == control.TEXT_CHANGED


def test_approve_a_mix(env: Env) -> None:
    held, other_held = env.add(ItemState.HELD), env.add(ItemState.HELD)
    ready, running = env.add(), env.add()
    env.sql("UPDATE tickets SET state = 'running' WHERE id = ?", running)
    args = {
        "tickets": [
            {"id": t, "digest": env.digest(t) if t != other_held else "f" * 64}
            for t in (held, other_held, ready, running)
        ]
        + [{"id": 777, "digest": "a" * 64}]
    }
    request = env.ask("ticket.approve", args)
    env.run()

    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"]["approved"] == [held]
    assert result["result"]["unchanged"] == [ready]
    skipped = {s["id"]: s["reason"] for s in result["result"]["skipped"]}
    assert skipped == {
        other_held: control.TEXT_CHANGED,
        running: "not held: it is running",
        777: "no ticket 777",
    }
    assert env.events[0][1]["ticket_ids"] == [held]


def test_approve_fifty_tickets_fits_and_fifty_one_is_refused(env: Env) -> None:
    tickets = [env.add(ItemState.HELD, body="x" * 2000) for _ in range(51)]
    fifty = env.ask(
        "ticket.approve", {"tickets": [{"id": t, "digest": "0" * 64} for t in tickets[:50]]}
    )
    too_many = env.ask(
        "ticket.approve", {"tickets": [{"id": t, "digest": env.digest(t)} for t in tickets]}
    )
    env.run()

    result = env.result(fifty)
    assert result["refusal"]["code"] == "changed"
    assert len(result["result"]["skipped"]) == 50
    assert len(json.dumps(result)) < 16 * 1024
    assert env.result(too_many)["refusal"]["code"] == "unknown_request"
    assert all(env.ticket(t).state is ItemState.HELD for t in tickets)


def test_the_same_ticket_twice_is_refused(env: Env) -> None:
    ticket = env.add(ItemState.HELD)
    entry = {"id": ticket, "digest": env.digest(ticket)}
    approve = env.ask("ticket.approve", {"tickets": [entry, entry]})
    hold = env.ask("ticket.hold", {"ticket_ids": [ticket, ticket]})
    env.run()

    assert env.result(approve)["refusal"]["code"] == "unknown_request"
    assert env.result(hold)["refusal"]["code"] == "unknown_request"
    assert env.ticket(ticket).state is ItemState.HELD


# expect, races and refusals ----------------------------------------------------------------------


@pytest.mark.parametrize("name", ["ticket.set_priority", "ticket.move"])
def test_stale_expect_is_refused(env: Env, name: str) -> None:
    a, b = env.add(), env.add()
    args: dict[str, Any] = {"ticket_id": b}
    args |= {"priority": 90} if name == "ticket.set_priority" else {"to": "top"}
    seen = env.ticket(b).updated_at
    stale_state = env.ask(name, args, expect={"state": "held"})
    env.sql("UPDATE tickets SET updated_at = '2020-01-01T00:00:00.000000Z' WHERE id = ?", b)
    stale_time = env.ask(name, args, expect={"changed_at": seen.isoformat()})
    env.run()

    for request in (stale_state, stale_time):
        assert env.result(request)["state"] == "refused"
        assert env.result(request)["refusal"]["code"] == "changed"
    assert env.line() == [a, b]
    assert env.ticket(b).priority == 50
    assert env.events == []


def test_matching_expect_runs(env: Env) -> None:
    a, b = env.add(), env.add()
    seen = env.ticket(b).updated_at.isoformat().replace("+00:00", "Z")
    request = env.ask(
        "ticket.move", {"ticket_id": b, "before": a}, expect={"state": "ready", "changed_at": seen}
    )
    env.run()

    assert env.result(request)["state"] == "done"
    assert env.line() == [b, a]


def test_a_ticket_claimed_at_the_same_moment_is_refused(env: Env) -> None:
    ticket = env.add()
    request = env.ask("ticket.set_priority", {"ticket_id": ticket, "priority": 10})
    env.before_run = lambda: env.sql("UPDATE tickets SET state = 'claimed' WHERE id = ?", ticket)
    env.run()

    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert "already started" in result["refusal"]["reason"]
    assert env.ticket(ticket).priority == 50


def test_urgent_without_urgent_priority_is_refused_with_the_commands_sentence(env: Env) -> None:
    ticket = env.add()
    request = env.ask("ticket.set_priority", {"ticket_id": ticket, "priority": "urgent"})
    env.run()

    refusal = env.result(request)["refusal"]
    assert env.result(request)["state"] == "refused"
    assert refusal["code"] == "bad_request"
    assert refusal["reason"].startswith('"urgent" is refused: [intake] urgent_priority is not set')
    assert env.ticket(ticket).priority == 50


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("ticket.set_priority", {"ticket_id": 1, "priority": True}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": "65"}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": 101}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": "HIGH"}),
        ("ticket.set_priority", {"ticket_id": True, "priority": 5}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": 5, "by": "cli:root"}),
        ("ticket.move", {"ticket_id": 1, "to": "top", "before": 2}),
        ("ticket.move", {"ticket_id": 1}),
        ("ticket.move", {"ticket_id": 1, "to": "middle"}),
        ("ticket.hold", {"ticket_ids": []}),
        ("ticket.hold", {"ticket_ids": ["1"]}),
        ("ticket.approve", {"tickets": [{"id": 1}]}),
        ("ticket.approve", {"tickets": [{"id": 1, "digest": "XYZ"}]}),
        ("ticket.approve", {"tickets": [{"id": 1, "digest": "a" * 64, "force": True}]}),
        ("ticket.approve", {"ticket_ids": [1]}),
    ],
)
def test_arguments_that_do_not_fit_are_refused(env: Env, name: str, args: dict[str, Any]) -> None:
    ticket = env.add(ItemState.HELD)
    assert ticket == 1
    request = env.ask(name, args)
    env.run()

    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "unknown_request"
    assert env.ticket(ticket).priority == 50
    assert env.ticket(ticket).state is ItemState.HELD


def test_a_fraction_cannot_be_signed_and_is_not_a_priority() -> None:
    """``1.5`` never reaches a Bridge signed (canonical JSON has no fractions); the model refuses
    it too, as it refuses ``true`` and ``"65"``."""
    for value in (1.5, True, "65", 65.0):
        with pytest.raises(ValidationError):
            SetTicketPriorityArgs.model_validate({"ticket_id": 1, "priority": value})
    with pytest.raises(CanonicalJsonError):
        signed_bytes({"args": {"priority": 1.5}}, "request")
    assert SetTicketPriorityArgs.model_validate({"ticket_id": 1, "priority": 65}).priority == 65


# Once only ---------------------------------------------------------------------------------------


def test_the_same_request_twice_and_after_a_restart_runs_once(env: Env) -> None:
    ticket = env.add()
    request = env.ask("ticket.hold", {"ticket_ids": [ticket]})
    env.run()
    first = env.result(request)
    assert first["state"] == "done"

    control.approve(None, [ticket])  # by hand, so that a second run would hold it again
    bridge = env.fake.bridge(env.token.token)
    bridge.results.clear()
    bridge.pending[request["id"]] = dict(request)
    env.run(rounds=4)

    assert env.ticket(ticket).state is ItemState.READY
    assert len(env.events) == 1
    again = env.result(request)
    assert again["result"] == first["result"]
    assert again["state"] == "done"


def test_a_crash_after_the_ledger_write_gives_unknown(env: Env) -> None:
    ticket = env.add()
    request = env.ask("ticket.hold", {"ticket_ids": [ticket]})
    env.run(rounds=1)  # hello and a first sync: the state file names the epoch and bridge
    path = env.tmp / "state" / STATE_FILE
    state = load_state(path)
    assert state is not None
    state.actions[request["id"]] = ActionEntry(
        state="started", expires_at=request["expires_at"].replace("Z", "+00:00")
    )
    save_state(path, state)
    env.run(rounds=4)

    assert env.ticket(ticket).state is ItemState.READY
    assert env.result(request)["state"] == "unknown"
    assert env.events == []
