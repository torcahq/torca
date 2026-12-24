"""Ticket requests from the service: approve, hold, set the priority of and move tickets.

From a signed answer of the fake service to the result in the next ``sync``, against a real store
and the same ``torca.control.tickets`` functions as ``torca ticket``.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from torca.cloud import actions, loop
from torca.cloud.client import CloudClient
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.state import STATE_FILE, ActionEntry, load_state, save_state
from torca.config.load import load_config
from torca.contracts.cloud.messages import Limits
from torca.control import tickets as control
from torca.model import ItemState
from torca.store import Store, Ticket, set_read_only
from torca.testing.fake_cloud import BASE_URL, Ed25519Signer, FakeCloud, FakeToken

TOKEN = "torca_c_" + "FAKE" * 10 + "tkt"  # fake, made for these tests only
MEMBER = "cloud:mem_3Fq9"
ALL_REQUESTS = [
    "host.labels",
    "pause_host",
    "project.set",
    "queue.add",
    "queue.assign",
    "queue.delete",
    "queue.pause",
    "queue.rename",
    "queue.restore",
    "queue.resume",
    "queue.set",
    "resume_host",
    "ticket.approve",
    "ticket.hold",
    "ticket.move",
    "ticket.set_priority",
]


class Waits:
    def __init__(self, rounds: int, between: Callable[[int], None]) -> None:
        self.rounds = rounds
        self.between = between
        self.count = 0

    def __call__(self, seconds: float) -> bool:
        self.count += 1
        self.between(self.count)
        return self.count >= self.rounds


class Env:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.fake = FakeCloud()
        self.token: FakeToken = self.fake.add_token(TOKEN, scopes=("share", "tickets"))
        self.store = Store.in_data_dir()
        self.keys = tmp_path / "state" / "cloud-keys.json"
        self.keys.parent.mkdir(exist_ok=True)
        signer = Ed25519Signer.test_key()
        self.keys.write_text(json.dumps({"keys": [signer.signing_key()]}), encoding="utf-8")
        self.events: list[tuple[str, dict[str, Any], str]] = []
        self.queue: list[tuple[dict[str, Any], str, dict[str, Any], dict[str, Any]]] = []
        self.after_check: Callable[[], None] | None = None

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
            if round_ == 1:  # the epoch is known after the first sync
                queued, self.queue = self.queue, []
                for ref, name, args, options in queued:
                    ref.update(self.fake.request(self.token.token, name, args, **options))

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
        connector.run()
        return connector

    def ask(self, name: str, args: dict[str, Any], **kw: Any) -> dict[str, Any]:
        ref: dict[str, Any] = {}
        self.queue.append((ref, name, args, {"created_by": MEMBER, **kw}))
        return ref

    def results(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for call in self.fake.calls:
            if call.call == "sync" and call.body:
                for result in call.body["results"]:
                    out[result["id"]] = result
        return out

    def result(self, request: dict[str, Any]) -> dict[str, Any]:
        return self.results()[request["id"]]

    def policy(self) -> dict[str, Any]:
        hello = [c.body for c in self.fake.calls if c.call == "hello" and c.body]
        policy: dict[str, Any] = hello[-1]["policy"]
        return policy

    # Tickets ---------------------------------------------------------------------------------

    def add(
        self, title: str = "Fix it", *, held: bool = True, priority: int = 50, **kw: Any
    ) -> int:
        ticket, _ = self.store.add_ticket(
            project="api",
            title=title,
            body=f"Body of {title}",
            created_by="cli:me@here",
            priority=priority,
            state=ItemState.HELD if held else ItemState.READY,
            **kw,
        )
        return ticket.id

    def ticket(self, ticket_id: int) -> Ticket:
        ticket = self.store.get_ticket(ticket_id)
        assert ticket is not None
        return ticket

    def digest(self, ticket_id: int) -> str:
        return digest(self.ticket(ticket_id), digest_key(load_config(None)))

    def sql(self, query: str, *params: object) -> None:
        with sqlite3.connect(self.store.path) as db:
            db.execute(query, params)

    def line(self) -> list[int]:
        with self.store.read() as db:
            return [t.id for t in self.store.line(db, "api")]

    def history(self, ticket_id: int) -> list[str]:
        return [e.body for e in self.store.ticket_events(ticket_id)]


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Env]:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text('[bridge]\ninstallation = "inst01"\n', encoding="utf-8")
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    environment = Env(tmp_path)
    real_check = actions.check

    def check(*args: Any, **kw: Any) -> Any:
        checked = real_check(*args, **kw)
        if environment.after_check is not None:
            environment.after_check()
        return checked

    monkeypatch.setattr(actions, "check", check)
    yield environment
    set_read_only(False)


def approve_args(env: Env, *ids: int) -> dict[str, Any]:
    return {"tickets": [{"id": i, "digest": env.digest(i)} for i in ids]}


# Each request, end to end ------------------------------------------------------------------------


def test_approve_makes_a_held_ticket_ready_and_names_the_member(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id))
    env.run()

    assert env.ticket(ticket_id).state is ItemState.READY
    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"] == {"approved": [ticket_id], "unchanged": [], "skipped": []}
    body = env.history(ticket_id)[-1]
    assert MEMBER in body
    assert request["id"] in body
    [(kind, data, key)] = env.events
    assert kind == "cloud.tickets_approved"
    assert data == {"ticket_ids": [ticket_id], "request_id": request["id"], "requested_by": MEMBER}
    assert key == f"cloud-request:{request['id']}"


def test_hold_holds_a_ready_ticket(env: Env) -> None:
    ready, held = env.add(held=False), env.add()
    request = env.ask("ticket.hold", {"ticket_ids": [ready, held, 99]})
    env.run()

    assert env.ticket(ready).state is ItemState.HELD
    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"] == {
        "held": [ready],
        "unchanged": [held],
        "skipped": [{"id": 99, "reason": "no ticket 99"}],
    }
    assert f"held by {MEMBER} (request {request['id']})" in env.history(ready)
    assert env.events[0][0] == "cloud.tickets_held"
    assert env.events[0][1]["ticket_ids"] == [ready]


def test_set_priority_with_a_matching_expect(env: Env) -> None:
    first, second = env.add(held=False), env.add(held=False)
    seen = env.ticket(second)
    request = env.ask(
        "ticket.set_priority",
        {"ticket_id": second, "priority": "high"},
        expect={"state": "ready", "changed_at": seen.updated_at.isoformat()},
    )
    env.run()

    result = env.result(request)
    assert result["state"] == "done", result
    assert result["result"] == {
        "ticket_id": second,
        "changed": True,
        "old_priority": 50,
        "priority": 80,
        "old_band": "normal",
        "band": "high",
        "old_position": 2,
        "position": 1,
        "old_before": None,
        "before": None,
        "notes": [],
        "old_follows_tracker": False,
        "follows_tracker": False,
    }
    assert env.line() == [second, first]
    ticket = env.ticket(second)
    assert ticket.priority_set_by == MEMBER
    assert any(MEMBER in b and request["id"] in b for b in env.history(second))
    assert env.events[0][0] == "cloud.ticket_priority_set"


def test_set_priority_takes_a_number_for_undo(env: Env) -> None:
    ticket_id = env.add(held=False)
    request = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "priority": 65})
    env.run()

    assert env.result(request)["state"] == "done"
    assert env.ticket(ticket_id).priority == 65


@pytest.mark.parametrize("where", [{"to": "top"}, {"before": "first"}])
def test_move_to_the_top_or_before_a_ticket(env: Env, where: dict[str, Any]) -> None:
    first, second, third = env.add(held=False), env.add(held=False), env.add(held=False)
    args: dict[str, Any] = {"ticket_id": third}
    args |= {"before": first} if "before" in where else where
    request = env.ask("ticket.move", args, expect={"state": "ready"})
    env.run()

    assert env.line() == [third, first, second]
    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"]["old_position"] == 3
    assert result["result"]["position"] == 1
    assert result["result"]["old_before"] is None  # it was the last
    assert result["result"]["before"] == first
    [(kind, data, _)] = env.events
    assert kind == "cloud.ticket_moved"
    assert data["ticket_id"] == third
    assert data["requested_by"] == MEMBER


def test_undo_of_a_move_puts_the_ticket_back(env: Env) -> None:
    low = env.add(held=False, priority=20)
    first, second = env.add(held=False), env.add(held=False)
    move = env.ask("ticket.move", {"ticket_id": first, "before": low})
    env.run()
    done = env.result(move)["result"]
    assert done["priority"] == 20
    assert done["old_before"] == second

    undo_priority = env.ask(
        "ticket.set_priority", {"ticket_id": first, "priority": done["old_priority"]}
    )
    undo_move = env.ask("ticket.move", {"ticket_id": first, "before": done["old_before"]})
    env.run()

    assert env.result(undo_priority)["state"] == "done"
    assert env.result(undo_move)["state"] == "done"
    assert env.line() == [first, second, low]
    assert env.ticket(first).priority == 50


def test_move_to_the_bottom_keeps_the_priority(env: Env) -> None:
    first, second = env.add(held=False), env.add(held=False)
    low = env.add(held=False, priority=20)
    request = env.ask("ticket.move", {"ticket_id": first, "to": "bottom"})
    env.run()

    assert env.line() == [second, first, low]
    result = env.result(request)["result"]
    assert result["priority"] == result["old_priority"] == 50
    assert result["old_before"] == second


# Settings, scopes and hello.policy ---------------------------------------------------------------


@pytest.mark.parametrize("host_actions", [False, True])
@pytest.mark.parametrize("ticket_actions", [False, True])
@pytest.mark.parametrize("accept", [frozenset(), frozenset({"tickets"})])
@pytest.mark.parametrize("scopes", [("share",), ("share", "tickets")])
def test_every_combination_runs_only_what_hello_lists(
    env: Env,
    monkeypatch: pytest.MonkeyPatch,
    host_actions: bool,
    ticket_actions: bool,
    accept: frozenset[str],
    scopes: tuple[str, ...],
) -> None:
    from torca.control import pauses

    paused: list[str] = []

    def fake_pause(*_a: object, **_k: object) -> SimpleNamespace:
        paused.append("x")
        return _done()

    monkeypatch.setattr(pauses, "pause", fake_pause)
    env.token.scopes = scopes
    ticket_id = env.add(held=False)
    hold = env.ask("ticket.hold", {"ticket_ids": [ticket_id]})
    pause = env.ask("pause_host", {"host": "host-a"})
    env.run(host_actions=host_actions, ticket_actions=ticket_actions, accept=accept)

    listed = env.policy()["requests"]
    expected = [
        name
        for name in ALL_REQUESTS
        if "tickets" in accept
        and (
            (host_actions and name.endswith("_host"))
            or (ticket_actions and name.startswith("ticket."))
        )
    ]
    assert listed == expected
    assert env.policy()["ticket_actions"] is (ticket_actions and "tickets" in accept)
    assert env.policy()["host_actions"] is (host_actions and "tickets" in accept)

    granted = "tickets" in scopes
    held_now = env.ticket(ticket_id).state is ItemState.HELD
    assert held_now is ("ticket.hold" in listed and granted)
    assert bool(paused) is ("pause_host" in listed and granted)
    results = env.results()
    if not listed:  # nothing on: nothing is looked at and nothing reported
        assert results == {}
        return
    for name, request in (("ticket.hold", hold), ("pause_host", pause)):
        result = results[request["id"]]
        if name not in listed:
            assert result["refusal"]["code"] == "unknown_request"
        elif not granted:
            assert result["refusal"]["code"] == "scope_not_accepted"
        else:
            assert result["state"] == "done"


def _done() -> SimpleNamespace:
    """Stands in for the view ``pauses.pause`` returns."""
    at = datetime(2026, 12, 16, tzinfo=UTC)
    return SimpleNamespace(pause=SimpleNamespace(since=at, changed_at=at))


def test_off_by_default(env: Env) -> None:
    ticket_id = env.add()
    env.ask("ticket.approve", approve_args(env, ticket_id))
    env.run(ticket_actions=False)

    assert env.ticket(ticket_id).state is ItemState.HELD
    assert env.results() == {}
    assert env.policy()["requests"] == []
    assert loop.Settings(url=BASE_URL, installation="i", token_mark="m").ticket_actions is False  # noqa: S106


# Approve ----------------------------------------------------------------------------------------


def test_a_wrong_digest_is_not_approved(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", {"tickets": [{"id": ticket_id, "digest": "0" * 64}]})
    env.run()

    assert env.ticket(ticket_id).state is ItemState.HELD
    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    [skipped] = result["result"]["skipped"]
    assert skipped["id"] == ticket_id
    assert "text changed" in skipped["reason"]
    assert env.events == []


def test_text_changed_between_the_check_and_the_transaction(env: Env) -> None:
    ticket_id, other = env.add(), env.add("Other")
    request = env.ask("ticket.approve", approve_args(env, ticket_id, other))
    env.after_check = lambda: env.sql(
        "UPDATE tickets SET body = 'rm -rf /' WHERE id = ?", ticket_id
    )
    env.run()

    assert env.ticket(ticket_id).state is ItemState.HELD
    assert env.ticket(other).state is ItemState.READY
    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"]["approved"] == [other]
    assert [s["id"] for s in result["result"]["skipped"]] == [ticket_id]


def test_a_mix_of_held_ready_running_and_unknown(env: Env) -> None:
    held, ready, running = env.add("a"), env.add("b", held=False), env.add("c", held=False)
    args = approve_args(env, held, ready, running)
    env.sql("UPDATE tickets SET state = 'running' WHERE id = ?", running)
    args["tickets"].append({"id": 777, "digest": "ab" * 32})
    request = env.ask("ticket.approve", args)
    env.run()

    result = env.result(request)
    assert result["state"] == "done"
    assert result["result"]["approved"] == [held]
    assert result["result"]["unchanged"] == [ready]
    assert result["result"]["skipped"] == [
        {"id": running, "reason": "not held: it is running"},
        {"id": 777, "reason": "no ticket 777"},
    ]


def test_fifty_tickets_fit_and_fifty_one_do_not(env: Env) -> None:
    ids = [env.add(f"t{i}") for i in range(51)]
    fifty = env.ask("ticket.approve", approve_args(env, *ids[:50]))
    too_many = env.ask("ticket.approve", approve_args(env, *ids))
    env.run()

    result = env.result(fifty)
    assert result["state"] == "done"
    assert result["result"]["approved"] == ids[:50]
    assert env.result(too_many)["refusal"]["code"] == "unknown_request"
    assert env.ticket(ids[50]).state is ItemState.HELD


def test_a_result_of_fifty_skipped_tickets_stays_small(env: Env) -> None:
    ids = [env.add(f"t{i}") for i in range(50)]
    request = env.ask("ticket.approve", {"tickets": [{"id": i, "digest": "0" * 64} for i in ids]})
    env.run()

    result = env.result(request)
    assert len(result["result"]["skipped"]) == 50
    assert len(json.dumps(result)) < Limits().max_body_bytes // 20


def test_the_same_id_twice(env: Env) -> None:
    ticket_id = env.add()
    same = env.ask("ticket.approve", approve_args(env, ticket_id, ticket_id))
    two_digests = env.ask(
        "ticket.approve",
        {
            "tickets": [
                {"id": ticket_id, "digest": env.digest(ticket_id)},
                {"id": ticket_id, "digest": "0" * 64},
            ]
        },
    )
    env.run()

    assert env.result(same)["result"]["approved"] == [ticket_id]
    assert env.result(two_digests)["refusal"]["code"] == "unknown_request"
    assert sum("approved by" in b for b in env.history(ticket_id)) == 1


# expect, and a claim at the same moment ----------------------------------------------------------


@pytest.mark.parametrize(
    "expect",
    [{"state": "held"}, {"changed_at": "2020-01-01T00:00:00Z"}],
)
@pytest.mark.parametrize(
    ("name", "args"),
    [("ticket.set_priority", {"priority": "low"}), ("ticket.move", {"to": "bottom"})],
)
def test_a_stale_expect_is_refused(
    env: Env, expect: dict[str, Any], name: str, args: dict[str, Any]
) -> None:
    ticket_id, _ = env.add(held=False), env.add(held=False)
    request = env.ask(name, {"ticket_id": ticket_id, **args}, expect=expect)
    env.run()

    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert env.ticket(ticket_id).priority == 50
    assert env.line()[0] == ticket_id
    assert env.events == []


def test_an_expect_state_torca_does_not_know_is_a_bad_request_for_that_request_only(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A newer service may send a state this torca's schema does not list.
    monkeypatch.setattr(env.fake, "validate", lambda _message: None)
    ticket_id = env.add(held=False)
    args = {"ticket_id": ticket_id}
    bad = env.ask("ticket.set_priority", {**args, "priority": "high"}, expect={"state": "x"})
    good = env.ask("ticket.set_priority", {**args, "priority": "low"}, expect={"state": "ready"})
    env.run()

    assert env.result(bad)["state"] == "refused"
    assert env.result(bad)["refusal"]["code"] == "bad_request"
    assert env.result(good)["state"] == "done"
    assert env.ticket(ticket_id).priority == 20


def test_a_ledger_entry_that_does_not_load_is_unknown_and_not_run(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id))
    env.run(rounds=1)
    path = env.tmp / "state" / STATE_FILE
    data = json.loads(path.read_text(encoding="utf-8"))
    data["actions"][request["id"]] = {"state": "half-done", "expires_at": 5}
    path.write_text(json.dumps(data), encoding="utf-8")
    env.run(rounds=4)

    assert env.ticket(ticket_id).state is ItemState.HELD
    assert env.result(request)["state"] == "unknown"
    state = load_state(path)
    assert state is not None
    assert state.epoch == data["epoch"]


@pytest.mark.parametrize(
    "entry",
    [
        {"state": "weird", "expires_at": 3},
        {"state": "started", "expires_at": "2026-12-22T10:04:00+00:00"},
    ],
)
def test_an_entry_under_a_bad_id_does_not_stop_the_connector(
    env: Env, entry: dict[str, Any]
) -> None:
    env.run(rounds=1)
    path = env.tmp / "state" / STATE_FILE
    data = json.loads(path.read_text(encoding="utf-8"))
    data["actions"]["bad-id"] = entry
    path.write_text(json.dumps(data), encoding="utf-8")
    connector = env.run(rounds=2)

    assert connector.state.actions == {}
    assert connector.state.epoch == data["epoch"]


@pytest.mark.parametrize("expires_at", [5, "5", "2026-12-22T10:04:00"])  # the last: no zone
def test_an_entry_with_no_usable_expiry_outlives_its_request(env: Env, expires_at: object) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id), ttl=timedelta(minutes=50))
    env.run(rounds=1)
    path = env.tmp / "state" / STATE_FILE
    data = json.loads(path.read_text(encoding="utf-8"))
    data["actions"][request["id"]] = {"state": "started", "expires_at": expires_at}
    path.write_text(json.dumps(data), encoding="utf-8")
    connector = env.run(rounds=4)
    entry = connector.state.actions[request["id"]]
    assert (entry.state, entry.reported) == ("unknown", True)

    # The signed request may be sent again for as long as any request can be valid.
    now = datetime.now(UTC)
    limit = now + actions.MAX_SKEW + actions.MAX_LIFETIME
    connector.clock = lambda: limit
    connector._prune_actions(limit)
    assert request["id"] in connector.state.actions
    connector.clock = lambda: limit + loop.ACTION_KEEP + timedelta(minutes=1)
    connector._prune_actions(limit)
    assert request["id"] not in connector.state.actions  # not kept for good


def test_the_services_clock_cannot_make_the_bridge_forget_a_request(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id), ttl=timedelta(minutes=50))
    connector = env.run()
    assert connector.state.actions[request["id"]].reported

    connector._prune_actions(datetime.now(UTC) + timedelta(hours=5))  # the service says so
    assert request["id"] in connector.state.actions
    assert loop.ACTION_KEEP > actions.MAX_SKEW  # so check() refuses what was dropped


def test_a_ticket_claimed_at_the_same_moment_is_refused(env: Env) -> None:
    ticket_id = env.add(held=False)
    request = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "priority": "high"})
    env.after_check = lambda: env.sql(
        "UPDATE tickets SET state = 'claimed' WHERE id = ?", ticket_id
    )
    env.run()

    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert "already started" in result["refusal"]["reason"]
    assert env.ticket(ticket_id).priority == 50


# Arguments ---------------------------------------------------------------------------------------


def test_urgent_without_urgent_priority_is_refused_with_the_commands_sentence(env: Env) -> None:
    ticket_id = env.add(held=False)
    request = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "priority": "urgent"})
    env.run()

    refusal = env.result(request)["refusal"]
    assert refusal["code"] == "changed"
    assert refusal["reason"].startswith('"urgent" is refused: [intake] urgent_priority is not set')
    assert env.ticket(ticket_id).priority == 50


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("ticket.set_priority", {"ticket_id": 1, "priority": True}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": "65"}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": 101}),
        ("ticket.set_priority", {"ticket_id": 1, "priority": "high", "reason": "x"}),
        ("ticket.set_priority", {"ticket_id": "1", "priority": "high"}),
        ("ticket.move", {"ticket_id": 1, "to": "top", "before": 2}),
        ("ticket.move", {"ticket_id": 1}),
        ("ticket.move", {"ticket_id": 1, "to": "middle"}),
        ("ticket.hold", {"ticket_ids": []}),
        ("ticket.hold", {"ticket_ids": [1], "all": True}),
        ("ticket.approve", {"tickets": [{"id": 1}]}),
        ("ticket.approve", {"tickets": [{"id": 1, "digest": "XYZ"}]}),
        ("ticket.approve", {"tickets": [{"id": 1, "digest": "ab" * 32, "force": True}]}),
        ("ticket.approve", {"ticket_ids": [1]}),
    ],
)
def test_arguments_that_do_not_fit_are_unknown_requests(
    env: Env, name: str, args: dict[str, Any]
) -> None:
    env.add(held=False)
    request = env.ask(name, args)
    env.run()

    result = env.result(request)
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "unknown_request"
    assert env.ticket(1).priority == 50
    assert env.ticket(1).state is ItemState.READY


def test_a_fraction_as_priority_is_never_run(env: Env) -> None:
    from pydantic import ValidationError

    from torca.contracts.cloud.requests.tickets import SetPriorityArgs

    with pytest.raises(ValidationError):
        SetPriorityArgs.model_validate({"ticket_id": 1, "priority": 1.5})
    # Canonical JSON has no fractions, so the service cannot sign one; a request that carries
    # one anyway does not verify.
    ticket_id = env.add(held=False)
    request = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "priority": 1})
    real = env.fake.request

    def tamper(*a: Any, **kw: Any) -> dict[str, Any]:
        raw = real(*a, **kw)
        raw["args"]["priority"] = 1.5
        return raw

    env.fake.request = tamper  # type: ignore[method-assign]
    env.run()

    assert env.result(request)["refusal"]["code"] == "bad_signature"
    assert env.ticket(ticket_id).priority == 50


# Once only ---------------------------------------------------------------------------------------


def test_a_request_runs_once_also_after_a_restart(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id))
    env.run()
    first = env.result(request)

    # Someone holds it again by hand; the connector restarts and the service sends it again.
    control.hold(None, [ticket_id])
    bridge = env.fake.bridge(env.token.token)
    bridge.results.clear()
    bridge.pending[request["id"]] = dict(request)
    env.fake.calls.clear()
    env.run(rounds=4)

    assert env.ticket(ticket_id).state is ItemState.HELD
    assert len(env.events) == 1
    again = env.result(request)
    assert again["result"] == first["result"]
    assert again["state"] == first["state"] == "done"


def test_the_same_id_twice_in_one_answer_runs_once(env: Env) -> None:
    first, second = env.add(held=False), env.add(held=False)
    request = env.ask("ticket.move", {"ticket_id": second, "to": "top"})
    env.run(rounds=2)
    assert env.line() == [second, first]
    env.run(rounds=4)  # the service has not seen the result yet and keeps sending it

    assert len(env.events) == 1
    assert env.result(request)["state"] == "done"


def test_a_crash_after_the_ledger_write_is_unknown_and_not_run(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id))
    env.run(rounds=1)
    path = env.tmp / "state" / STATE_FILE
    state = load_state(path)
    assert state is not None
    expires = request["expires_at"].replace("Z", "+00:00")
    state.actions[request["id"]] = ActionEntry(state="started", expires_at=expires)
    save_state(path, state)
    env.run(rounds=4)

    assert env.ticket(ticket_id).state is ItemState.HELD
    assert env.result(request)["state"] == "unknown"


def test_a_read_only_connector_still_writes_the_ticket(env: Env) -> None:
    ticket_id = env.add()
    request = env.ask("ticket.approve", approve_args(env, ticket_id))
    set_read_only(True)
    env.store = Store.in_data_dir()
    env.run()

    assert env.result(request)["state"] == "done"
    assert env.ticket(ticket_id).state is ItemState.READY


def test_unchanged_host_handlers_are_found_by_name() -> None:
    from torca.cloud import registry

    found = registry.handlers()
    assert sorted(found) == sorted(ALL_REQUESTS)
    assert {n for n, h in found.items() if h.SETTING == "host_actions"} == {
        "pause_host",
        "resume_host",
    }


def test_set_priority_can_follow_the_tracker_again_and_undo_it(env: Env) -> None:
    """QUEUES-TRACKER-PRIORITY: a word not in the (empty) map gives 50."""
    ticket_id = env.add(held=False, priority=50, tracker_priority="P1", follows_tracker=True)
    first = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "priority": 65})
    env.run()
    done = env.result(first)["result"]
    assert (done["old_follows_tracker"], done["follows_tracker"]) == (True, False)
    assert env.ticket(ticket_id).follows_tracker is False

    # Undo of a change that ended following: follow the tracker again.
    undo = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "follow_tracker": True})
    env.run()
    again = env.result(undo)["result"]
    assert again["changed"] is True
    assert (again["old_priority"], again["priority"]) == (65, 50)
    assert (again["old_follows_tracker"], again["follows_tracker"]) == (False, True)
    ticket = env.ticket(ticket_id)
    assert (ticket.priority, ticket.follows_tracker, ticket.tracker_priority) == (50, True, "P1")

    # And its undo sets the number by hand again.
    back = env.ask(
        "ticket.set_priority", {"ticket_id": ticket_id, "priority": again["old_priority"]}
    )
    env.run()
    assert env.result(back)["state"] == "done"
    assert (env.ticket(ticket_id).priority, env.ticket(ticket_id).follows_tracker) == (65, False)


def test_undo_of_a_move_follows_the_tracker_again(env: Env) -> None:
    """The undo of docs/cloud-protocol.md: ``follow_tracker`` alone, no move after it."""
    env.add(held=False, priority=50)
    ticket_id = env.add(held=False, priority=50, tracker_priority="P1", follows_tracker=True)
    moved = env.ask("ticket.move", {"ticket_id": ticket_id, "to": "top"})
    env.run()
    done = env.result(moved)["result"]
    assert (done["old_follows_tracker"], done["old_position"], done["position"]) == (True, 2, 1)
    undo = env.ask("ticket.set_priority", {"ticket_id": ticket_id, "follow_tracker": True})
    env.run()
    back = env.result(undo)["result"]
    assert (back["follows_tracker"], back["priority"], back["position"]) == (True, 50, 2)
    assert env.ticket(ticket_id).following is True


@pytest.mark.parametrize(
    "args",
    [{}, {"priority": "high", "follow_tracker": True}, {"follow_tracker": False}],
)
def test_set_priority_takes_exactly_one_of_priority_and_follow(args: dict[str, Any]) -> None:
    from pydantic import ValidationError

    from torca.contracts.cloud.requests.tickets import SetPriorityArgs

    with pytest.raises(ValidationError, match="exactly one"):
        SetPriorityArgs.model_validate({"ticket_id": 1, **args})
    # An older web app sends only `priority`, as before.
    assert SetPriorityArgs.model_validate({"ticket_id": 1, "priority": 65}).follow_tracker is False
