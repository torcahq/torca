"""Queue requests from the service: make, change, rename, delete, restore, assign, pause, resume.

From a signed answer of the fake service to the result in the next ``sync``, against a real store
and the same ``torca.control.queues`` (and ``pauses``) functions as ``torca queue``.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_cloud import BASE_URL, Ed25519Signer, FakeCloud, FakeToken
from torca_testing.fake_prefect_io import FakePrefectIO

from tests.support.queues import control_queue
from torca import machine_store, queue_store
from torca.cloud import actions, loop
from torca.cloud.client import CloudClient
from torca.cloud.state import STATE_FILE
from torca.control import pauses
from torca.control import queues as control
from torca.model import ItemState, PauseScope
from torca.store import Store, set_read_only

TOKEN = "torca_c_" + "FAKE" * 10 + "que"  # fake, made for these tests only
MEMBER = "cloud:mem_3Fq9"
CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/acme/web.git"
publisher = "github"
"""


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
        control.list_queues()  # the Bridge has started: the queues of the routes exist
        # Only a queue named ``default`` may not give the default flag away.
        queue_store.rename_queue(self.store, self.default_id(), "main", actor="test")

    def run(self, rounds: int = 3, **kw: Any) -> None:
        def between(round_: int) -> None:
            if round_ == 1:
                queued, self.queue = self.queue, []
                for ref, name, args, options in queued:
                    ref.update(self.fake.request(self.token.token, name, args, **options))

        settings: dict[str, Any] = {
            "accept": frozenset({"tickets"}),
            "queue_actions": True,
            "keys_file": self.keys,
            **kw,
        }
        connector = loop.Connector(
            loop.Settings(url=BASE_URL, installation="inst1", token_mark="m1", **settings),  # noqa: S106
            client=CloudClient(BASE_URL, self.token.token, transport=self.fake.transport()),
            store=self.store,
            state_path=self.tmp / "state" / STATE_FILE,
            collectors={},
            wait=Waits(rounds, between),
            record_event=lambda t, d, k: self.events.append((t, d, k)),
        )
        connector.run()

    def ask(self, name: str, args: dict[str, Any], **kw: Any) -> dict[str, Any]:
        ref: dict[str, Any] = {}
        self.queue.append((ref, name, args, {"created_by": MEMBER, **kw}))
        return ref

    def do(self, name: str, args: dict[str, Any], **kw: Any) -> dict[str, Any]:
        """Ask, run, and return the result of one request."""
        request = self.ask(name, args, **kw)
        self.run()
        return self.result(request)

    def result(self, request: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, dict[str, Any]] = {}
        for call in self.fake.calls:
            if call.call == "sync" and call.body:
                for result in call.body["results"]:
                    out[result["id"]] = result
        return out[request["id"]]

    def policy(self) -> dict[str, Any]:
        hello = [c.body for c in self.fake.calls if c.call == "hello" and c.body]
        policy: dict[str, Any] = hello[-1]["policy"]
        return policy

    # Queues ----------------------------------------------------------------------------------

    def queues(self) -> dict[str, control.QueueView]:
        return {q.id: q for q in control.list_queues(all_queues=True).queues}

    def get(self, queue_id: str) -> control.QueueView:
        return control.show_queue(None, queue_id).queue

    def default_id(self) -> str:
        return next(q.id for q in self.queues().values() if q.default)

    def make(self, name: str = "fast", **kw: Any) -> str:
        return control_queue(name, **kw).queue.id

    def actors(self, queue_id: str) -> list[str]:
        return [e.actor for e in control.show_queue(None, queue_id).events]

    def ticket(self, *, held: bool = True) -> int:
        ticket, _ = self.store.add_ticket(
            project="api",
            title="t",
            body="b",
            created_by="cli:me@here",
            state=ItemState.HELD if held else ItemState.READY,
        )
        return ticket.id

    def ticket_queue(self, ticket_id: int) -> str:
        ticket = self.store.get_ticket(ticket_id)
        assert ticket is not None
        return queue_store.queue_of_ticket(self.store, ticket, _config()).id

    def project_queue(self, project: str) -> str:
        return queue_store.queue_map(self.store, _config()).project_queue(project).id

    def state(self) -> dict[str, Any]:
        """Everything a queue request can change, to compare before and after an undo."""
        queues = {
            q.id: {
                k: v
                for k, v in q.model_dump().items()
                if k not in ("changed_at", "changed_by", "running", "ready", "held")
            }
            for q in self.queues().values()
        }
        return {"queues": queues, "projects": {p: self.project_queue(p) for p in ("api", "web")}}


def _config() -> Any:
    from torca.config.load import load_config

    return load_config(None)


@pytest.fixture
def prefect(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: fake)
    return fake


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prefect: FakePrefectIO) -> Iterator[Env]:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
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


def done(result: dict[str, Any]) -> dict[str, Any]:
    assert result["state"] == "done", result
    out: dict[str, Any] = result["result"]
    return out


# Each request, end to end ------------------------------------------------------------------------


def test_add_with_projects_names_the_member(env: Env) -> None:
    request = env.ask(
        "queue.add",
        {"name": None, "priority": "high", "weight": 2, "max_running": 3, "projects": ["api"]},
    )
    env.run()
    result = done(env.result(request))

    queue = env.get(result["queue"])
    assert (queue.name, queue.priority, queue.weight, queue.max_running) == (
        result["name"],
        "high",
        2,
        3,
    )
    assert queue.projects == ["api"]
    assert result["old_projects"] == {"api": env.default_id()}
    assert env.actors(queue.id) == [MEMBER, MEMBER]  # add, then assign
    [(kind, data, key)] = env.events
    assert kind == "cloud.queue_added"
    assert data == {
        "queue_id": queue.id,
        "changed": True,
        "request_id": request["id"],
        "requested_by": MEMBER,
    }
    assert key == f"cloud-request:{request['id']}"


def test_add_with_an_unknown_project_leaves_nothing_behind(env: Env) -> None:
    before = env.state()
    result = env.do("queue.add", {"name": "fast", "projects": ["api", "nope"]})

    assert result["state"] == "refused"
    assert "nope" in result["refusal"]["reason"]
    assert env.state() == before
    assert env.events == []


def test_add_with_a_name_from_an_older_web_app_gets_a_drawn_name(env: Env) -> None:
    env.make("fast")
    result = done(env.do("queue.add", {"name": "fast", "projects": ["api"]}))

    assert result["name"] != "fast"
    queue = env.get(result["queue"])
    assert queue.name == result["name"]
    assert queue.origin == "person"  # a standing queue: it never closes by itself
    assert queue.projects == ["api"]


@pytest.mark.parametrize(
    ("given", "expected"),
    [({}, 5), ({"max_running": None}, None), ({"max_running": 2}, 2)],
)
def test_set_max_running_left_out_null_and_a_number(
    env: Env, given: dict[str, Any], expected: int | None
) -> None:
    queue_id = env.make(max_running=5)
    result = done(env.do("queue.set", {"queue": queue_id, "weight": 4, **given}))

    queue = env.get(queue_id)
    assert queue.max_running == expected
    assert queue.weight == 4
    old = {"weight": 1, **({"max_running": 5} if "max_running" in given else {})}
    assert result["old"] == old
    assert env.actors(queue_id)[-1] == MEMBER


def test_set_default_is_refused(env: Env) -> None:
    queue_id = env.make()
    before = env.default_id()
    result = env.do("queue.set", {"queue": queue_id, "default": True})

    assert result["state"] == "refused"
    assert "no default queue to choose" in result["refusal"]["reason"]
    assert env.default_id() == before


def test_set_with_nothing_to_set_is_not_run(env: Env) -> None:
    queue_id = env.make()
    for args in ({"queue": queue_id}, {"queue": queue_id, "default": False}):
        assert env.do("queue.set", args)["refusal"]["code"] == "unknown_request"


def test_rename_is_refused_for_every_queue(env: Env) -> None:
    queue_id = env.make("fast")
    for name in ("quick", "slow", "held", "Bad_Name"):
        refused = env.do("queue.rename", {"queue": queue_id, "name": name})
        assert refused["state"] == "refused"
        assert "tags describe a queue" in refused["refusal"]["reason"]
    assert env.get(queue_id).name == "fast"


def test_delete_and_restore(env: Env) -> None:
    queue_id = env.make()
    ticket_id = env.ticket()
    control.assign(None, queue_id, projects=["web"], tickets=[ticket_id])

    refused = env.do("queue.delete", {"queue": queue_id})  # the ticket is not finished
    assert refused["state"] == "refused"
    assert "ticket cancel" in refused["refusal"]["reason"]
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ? WHERE id = ?", (ItemState.CANCELLED.value, ticket_id)
        )

    deleted = done(env.do("queue.delete", {"queue": queue_id}))
    assert (deleted["moved_projects"], deleted["moved_tickets"]) == (1, 0)
    assert queue_id not in env.queues()
    assert env.project_queue("web") != queue_id
    assert env.ticket_queue(ticket_id) == queue_id  # the finished ticket still names it

    restored = done(env.do("queue.restore", {"queue": queue_id}))
    assert restored["restored_projects"] == 1
    assert env.project_queue("web") == queue_id
    assert env.ticket_queue(ticket_id) == queue_id
    assert env.actors(queue_id)[-2:] == [MEMBER, MEMBER]
    assert [e[0] for e in env.events] == ["cloud.queue_deleted", "cloud.queue_restored"]


def test_the_default_queue_cannot_be_deleted(env: Env) -> None:
    result = env.do("queue.delete", {"queue": env.default_id()})
    assert result["state"] == "refused"
    assert "have no queue of their own and cannot be deleted" in result["refusal"]["reason"]


def test_assign_returns_the_old_queue_of_each(env: Env) -> None:
    queue_id, other = env.make("fast"), env.make("slow")
    moved, plain = env.ticket(), env.ticket(held=False)
    control.assign(None, other, tickets=[moved])
    result = done(
        env.do(
            "queue.assign",
            {"queue": queue_id, "projects": ["web"], "ticket_ids": [moved, plain]},
        )
    )

    assert result["old_projects"] == {"web": env.default_id()}
    assert result["old_tickets"] == {str(moved): other, str(plain): env.default_id()}
    assert env.ticket_queue(moved) == env.ticket_queue(plain) == queue_id
    assert env.actors(queue_id)[-1] == MEMBER


def test_an_assign_can_be_undone_back_to_the_catch_all(env: Env) -> None:
    queue_id, ticket_id = env.make("fast"), env.ticket()
    args = {"projects": ["web"], "ticket_ids": [ticket_id]}
    done(env.do("queue.assign", {"queue": queue_id, **args}))
    undone = done(env.do("queue.assign", {"queue": env.default_id(), **args}))
    assert undone["changed"] is True
    assert undone["old_projects"] == {"web": queue_id}
    assert env.ticket_queue(ticket_id) == env.default_id()
    with env.store.read() as db:  # the repository has no queue of its own again
        assert queue_store.stored_project_queue_in(db, "web") is None


def test_assign_of_a_running_ticket_is_refused(env: Env) -> None:
    queue_id = env.make()
    ticket_id = env.ticket()
    with sqlite3.connect(env.store.path) as db:
        db.execute("UPDATE tickets SET state = 'running' WHERE id = ?", (ticket_id,))
    result = env.do("queue.assign", {"queue": queue_id, "ticket_ids": [ticket_id]})
    assert result["refusal"]["code"] == "changed"
    assert "only a held or ready ticket" in result["refusal"]["reason"]


def test_pause_and_resume(env: Env, prefect: FakePrefectIO) -> None:
    queue_id = env.make()
    result = done(env.do("queue.pause", {"queue": queue_id}))
    assert result["paused"] is True
    [held] = prefect.read_pauses().pauses
    assert (held.scope.kind, held.scope.value, held.set_by) == ("queue", queue_id, MEMBER)

    result = done(env.do("queue.resume", {"queue": queue_id}))
    assert (result["paused"], result["changed"], result["until"]) == (False, True, None)
    assert prefect.read_pauses().pauses == []
    again = done(env.do("queue.resume", {"queue": queue_id}))  # not paused: no error
    assert (again["paused"], again["changed"]) == (False, False)
    assert [(e[0], e[1]["changed"]) for e in env.events] == [
        ("cloud.queue_paused", True),
        ("cloud.queue_resumed", True),
        ("cloud.queue_resumed", False),
    ]


def test_resume_with_the_mark_it_saw(env: Env, prefect: FakePrefectIO) -> None:
    queue_id = env.make()
    result = done(env.do("queue.pause", {"queue": queue_id}))
    first = result["changed_at"]
    # Someone pauses the queue again for two hours, by hand: the pauses merge.
    pauses.pause(None, PauseScope("queue", queue_id), duration_s=7200, set_by="cli:me@here")
    [merged] = prefect.read_pauses().pauses
    assert merged.until is None
    assert merged.mark.isoformat() != first

    refused = env.do("queue.resume", {"queue": queue_id}, expect={"pause_changed_at": first})
    assert (refused["state"], refused["refusal"]["code"]) == ("refused", "changed")
    assert prefect.read_pauses().pauses == [merged]

    mark = merged.mark.isoformat()
    lifted = done(env.do("queue.resume", {"queue": queue_id}, expect={"pause_changed_at": mark}))
    assert lifted["changed"] is True
    assert prefect.read_pauses().pauses == []


def test_a_pause_that_would_have_ended_is_refused(env: Env, prefect: FakePrefectIO) -> None:
    queue_id = env.make()
    past = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    refused = env.do("queue.pause", {"queue": queue_id, "until": past})
    assert refused["refusal"]["code"] == "changed"
    naive = env.do("queue.pause", {"queue": queue_id, "until": "2099-01-01T00:00:00"})
    assert naive["state"] == "refused"
    assert prefect.read_pauses().pauses == []


def test_resume_of_a_pause_that_had_run_out(env: Env, prefect: FakePrefectIO) -> None:
    queue_id = env.make()
    then = datetime.now(UTC) - timedelta(hours=2)
    pauses.pause(None, PauseScope("queue", queue_id), duration_s=3600, clock=lambda: then)
    result = done(env.do("queue.resume", {"queue": queue_id}))
    assert (result["changed"], result["until"]) == (False, None)
    assert prefect.read_pauses().pauses == []


# Turned on, and nothing else ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "settings",
    [
        {"queue_actions": False},
        {"queue_actions": False, "ticket_actions": True, "host_actions": True},
        {"queue_actions": True, "accept": frozenset()},
    ],
)
def test_off_unless_queue_actions_and_tickets_accepted(env: Env, settings: dict[str, Any]) -> None:
    before = env.state()
    env.ask("queue.add", {"name": "fast"})
    env.run(**settings)

    assert env.state() == before
    listed = env.policy()["requests"]
    assert not any(n.startswith("queue.") for n in listed)
    assert env.policy()["queue_actions"] is False
    assert loop.Settings(url=BASE_URL, installation="i", token_mark="m").queue_actions is False  # noqa: S106


def test_queue_actions_alone_runs_no_ticket_or_host_request(env: Env) -> None:
    ticket_id = env.ticket(held=False)
    hold = env.ask("ticket.hold", {"ticket_ids": [ticket_id]})
    pause = env.ask("pause_host", {"host": "host-a"})
    env.run()

    assert env.policy()["queue_actions"] is True
    assert env.policy()["ticket_actions"] is False
    listed = env.policy()["requests"]
    assert listed == sorted(
        n for n in listed if "queue." in n or n in ("project.set", "host.labels")
    )
    assert len(listed) == 10
    assert env.result(hold)["refusal"]["code"] == "unknown_request"
    assert env.result(pause)["refusal"]["code"] == "unknown_request"


def test_a_token_without_the_scope_is_refused(env: Env) -> None:
    env.token.scopes = ("share",)
    result = env.do("queue.add", {"name": "fast"})
    assert result["refusal"]["code"] == "scope_not_accepted"


# Queue ids ---------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["queue.set", "queue.delete", "queue.pause"])
def test_a_deleted_or_unknown_queue_is_refused(env: Env, name: str) -> None:
    extra: dict[str, dict[str, Any]] = {"queue.set": {"weight": 2}}
    args = extra.get(name, {})
    gone = env.make("gone")
    control.delete_queue(None, gone)
    for queue_id in (gone, "q_zzzzzz"):
        result = env.do(name, {"queue": queue_id, **args})
        assert result["state"] == "refused", result
        assert result["refusal"]["code"] == "changed"
        assert queue_id in result["refusal"]["reason"]
    assert env.events == []


@pytest.mark.parametrize("ref", ["fast", "Q_ABC", "q_", "q_a-b", 7, None])
def test_a_name_or_a_malformed_id_is_never_run(env: Env, ref: Any) -> None:
    env.make("fast")
    before = env.state()
    result = env.do("queue.set", {"queue": ref, "weight": 9})
    assert result["refusal"]["code"] == "unknown_request"
    assert env.state() == before


def test_too_many_or_too_few_in_assign(env: Env) -> None:
    queue_id = env.make()
    for args in ({}, {"ticket_ids": list(range(1, 52))}, {"projects": ["x"] * 51}):
        result = env.do("queue.assign", {"queue": queue_id, **args})
        assert result["refusal"]["code"] == "unknown_request"


# expect, and two changes at the same moment ------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("queue.set", {"weight": 3}),
        ("queue.delete", {}),
        ("queue.assign", {"projects": ["web"]}),
        ("queue.pause", {}),
    ],
)
def test_a_stale_changed_at_is_refused(env: Env, name: str, args: dict[str, Any]) -> None:
    queue_id = env.make()
    before = env.state()
    result = env.do(
        name, {"queue": queue_id, **args}, expect={"changed_at": "2020-01-01T00:00:00Z"}
    )

    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert "changed after it was shown" in result["refusal"]["reason"]
    assert env.state() == before
    assert env.events == []


def test_a_matching_changed_at_runs(env: Env) -> None:
    queue_id = env.make()
    seen = env.get(queue_id).changed_at.isoformat()
    result = env.do("queue.set", {"queue": queue_id, "weight": 3}, expect={"changed_at": seen})
    assert done(result)["old"] == {"weight": 1}


def test_a_change_at_the_same_moment_is_refused(env: Env) -> None:
    queue_id = env.make()
    seen = env.get(queue_id).changed_at.isoformat()
    request = env.ask("queue.set", {"queue": queue_id, "weight": 3}, expect={"changed_at": seen})

    # A person changes the queue after the request was checked, before it runs.
    def meanwhile() -> None:
        control.set_queue(None, queue_id, priority="low")

    env.after_check = meanwhile
    env.run()

    assert env.result(request)["refusal"]["code"] == "changed"
    queue = env.get(queue_id)
    assert (queue.priority, queue.weight) == ("low", 1)


# Once only ---------------------------------------------------------------------------------------


def test_a_request_runs_once_also_after_a_restart(env: Env) -> None:
    queue_id = env.make()
    request = env.ask("queue.set", {"queue": queue_id, "weight": 3})
    env.run()
    first = env.result(request)
    control.set_queue(None, queue_id, weight=1)  # someone sets it back by hand

    bridge = env.fake.bridge(env.token.token)
    bridge.results.clear()
    bridge.pending[request["id"]] = dict(request)
    env.fake.calls.clear()
    env.run(rounds=4)

    assert env.get(queue_id).weight == 1
    assert len(env.events) == 1
    assert env.result(request) == first


def test_the_same_id_twice_in_one_answer_runs_once(env: Env) -> None:
    before = len(env.queues())
    request = env.ask("queue.add", {})
    env.run(rounds=5)

    assert len(env.queues()) == before + 1
    assert len(env.events) == 1
    assert env.result(request)["state"] == "done"


def test_a_read_only_connector_still_writes_the_queue(env: Env) -> None:
    set_read_only(True)
    env.store = Store.in_data_dir()
    result = env.do("queue.add", {})
    set_read_only(False)
    assert done(result)["name"]


# Undo, built only from the result ----------------------------------------------------------------


def _undo(env: Env, name: str, result: dict[str, Any]) -> None:
    """What the web app sends to undo ``name``, from nothing but its ``result``."""
    queue = result["queue"]
    if name == "queue.add":
        for project, old in result["old_projects"].items():
            done(env.do("queue.assign", {"queue": old, "projects": [project]}))
        done(env.do("queue.delete", {"queue": queue}))
    elif name == "queue.set":
        old = dict(result["old"])
        was = old.pop("default_was", None)
        old.pop("default", None)
        if was is not None:
            done(env.do("queue.set", {"queue": was, "default": True}))
        if old:
            done(env.do("queue.set", {"queue": queue, **old}))
    elif name == "queue.delete":
        done(env.do("queue.restore", {"queue": queue}))
    elif name == "queue.restore":
        done(env.do("queue.delete", {"queue": queue}))
    elif name == "queue.assign":
        for project, old in result["old_projects"].items():
            done(env.do("queue.assign", {"queue": old, "projects": [project]}))
        for ticket, old in result["old_tickets"].items():
            done(env.do("queue.assign", {"queue": old, "ticket_ids": [int(ticket)]}))
    elif name == "queue.pause":
        if result["changed"]:
            done(env.do("queue.resume", {"queue": queue}))
    elif name == "queue.resume" and result["changed"]:
        done(env.do("queue.pause", {"queue": queue, "until": result["until"]}))


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("queue.add", {"name": "brand", "projects": ["api"]}),
        ("queue.set", {"priority": "low", "weight": 5, "max_running": None}),
        ("queue.delete", {}),
        ("queue.assign", {"projects": ["api", "web"], "ticket_ids": ["moved", "plain"]}),
        ("queue.pause", {}),
    ],
)
def test_undo_brings_back_the_old_state(
    env: Env, prefect: FakePrefectIO, name: str, args: dict[str, Any]
) -> None:
    fast, slow = env.make("fast", max_running=2), env.make("slow")
    moved, plain = env.ticket(), env.ticket(held=False)
    control.assign(None, slow, projects=["web"], tickets=[moved])
    tickets = {"moved": moved, "plain": plain}
    if "ticket_ids" in args:
        args = {**args, "ticket_ids": [tickets[t] for t in args["ticket_ids"]]}
    if name != "queue.add":
        args = {"queue": fast, **args}
    before = (env.state(), env.ticket_queue(moved), env.ticket_queue(plain))
    paused_before = prefect.read_pauses().pauses

    result = done(env.do(name, args))
    assert (env.state(), env.ticket_queue(moved), env.ticket_queue(plain)) != before or (
        prefect.read_pauses().pauses != paused_before
    )
    _undo(env, name, result)

    after = env.state()
    if name == "queue.add":  # the queue is back in the bin, as deleted queues are
        assert result["queue"] not in after["queues"]
    assert (after, env.ticket_queue(moved), env.ticket_queue(plain)) == before
    assert prefect.read_pauses().pauses == paused_before


def test_undo_of_restore(env: Env) -> None:
    queue_id = env.make()
    control.delete_queue(None, queue_id)
    before = env.state()
    result = done(env.do("queue.restore", {"queue": queue_id}))
    _undo(env, "queue.restore", result)
    assert env.state() == before


@pytest.mark.parametrize("duration_s", [None, 3600])
def test_undo_of_a_pause_keeps_an_earlier_one(
    env: Env, prefect: FakePrefectIO, duration_s: int | None
) -> None:
    queue_id = env.make()
    pauses.pause(None, PauseScope("queue", queue_id), duration_s=duration_s, set_by="cli:me@here")
    before = prefect.read_pauses().pauses
    result = done(env.do("queue.pause", {"queue": queue_id}))
    assert (result["paused"], result["changed"]) == (True, False)
    assert prefect.read_pauses().pauses == before
    _undo(env, "queue.pause", result)
    assert prefect.read_pauses().pauses == before


@pytest.mark.parametrize("duration_s", [None, 3600])
def test_undo_of_resume(env: Env, prefect: FakePrefectIO, duration_s: int | None) -> None:
    queue_id = env.make()
    pauses.pause(None, PauseScope("queue", queue_id), duration_s=duration_s)
    [earlier] = prefect.read_pauses().pauses
    result = done(env.do("queue.resume", {"queue": queue_id}))
    assert prefect.read_pauses().pauses == []
    _undo(env, "queue.resume", result)
    [held] = prefect.read_pauses().pauses
    assert (held.scope, held.until) == (earlier.scope, earlier.until)


# Machines (QUEUES-MACHINES) ---------------------------------------------------------------------


def _report(host: str, version: str) -> Any:
    from torca.contracts.hostreport import HostReport, SlotInfo

    return HostReport(
        host=host,
        ts=datetime.now(UTC),
        accepting=True,
        version=version,
        routes=["default"],
        slots=SlotInfo(limit=2, used=0),
    )


def test_set_machines_and_undo(env: Env, prefect: FakePrefectIO) -> None:
    queue_id = env.make()
    result = done(env.do("queue.set", {"queue": queue_id, "machines": ["host:worker-1"]}))
    assert result["old"] == {"machines": "any"}
    assert result["new"] == {"machines": ["host:worker-1"]}
    assert env.get(queue_id).machines == ["host:worker-1"]
    published = prefect.read_variable("torca_machines")
    assert isinstance(published, dict)
    queues = published["queues"]
    assert isinstance(queues, dict)
    assert queues[queue_id] == ["host:worker-1"]
    # Undo sends ``old`` back as it came, in both directions.
    back = done(env.do("queue.set", {"queue": queue_id, **result["old"]}))
    assert back["old"] == {"machines": ["host:worker-1"]}
    assert back["new"] == {"machines": "any"}
    assert env.get(queue_id).machines is None
    done(env.do("queue.set", {"queue": queue_id, **back["old"]}))
    assert env.get(queue_id).machines == ["host:worker-1"]
    added = done(env.do("queue.add", {"name": "big", "machines": ["label:big"]}))
    assert env.get(added["queue"]).machines == ["label:big"]


@pytest.mark.parametrize(
    "machines", [[], ["worker-1"], ["label:Big"], ["host:a/b"], None, "all", ["zone:x"]]
)
def test_a_malformed_selector_is_never_run(env: Env, machines: Any) -> None:
    queue_id = env.make()
    before = env.state()
    result = env.do("queue.set", {"queue": queue_id, "machines": machines})
    assert result["refusal"]["code"] == "unknown_request"
    assert env.state() == before


def test_binding_with_an_old_worker_is_refused(env: Env, prefect: FakePrefectIO) -> None:
    prefect.publish_host_report(_report("worker-2", "1.5.9"))
    queue_id = env.make()
    result = env.do("queue.set", {"queue": queue_id, "machines": ["label:big"]})
    assert result["state"] == "refused", result
    assert "worker-2 (1.5.9)" in result["refusal"]["reason"]
    assert env.get(queue_id).machines is None


def test_host_labels_signed_run_answered(env: Env, prefect: FakePrefectIO) -> None:
    request = env.ask("host.labels", {"host": "worker-1", "labels": ["big", "gpu"]})
    env.run()
    result = done(env.result(request))
    assert (result["labels"], result["old"], result["changed"]) == (["big", "gpu"], [], True)
    [(kind, data, _)] = env.events
    assert kind == "cloud.host_labels"
    assert data["requested_by"] == MEMBER
    published = prefect.read_variable("torca_machines")
    assert isinstance(published, dict)
    assert published["labels"] == {"worker-1": ["big", "gpu"]}
    # Undo with the time it saw; a stale one is refused.
    stale = env.do(
        "host.labels",
        {"host": "worker-1", "labels": []},
        expect={"changed_at": "2020-01-01T00:00:00Z"},
    )
    assert stale["refusal"]["code"] == "changed"
    undo = done(
        env.do(
            "host.labels",
            {"host": "worker-1", "labels": result["old"]},
            expect={"changed_at": result["changed_at"]},
        )
    )
    assert undo["labels"] == []
    bad = env.do("host.labels", {"host": "worker-1", "labels": ["Not Valid"]})
    assert bad["refusal"]["code"] == "unknown_request"


def test_host_labels_is_off_by_default(env: Env) -> None:
    env.ask("host.labels", {"host": "worker-1", "labels": ["big"]})
    env.run(queue_actions=False)
    assert "host.labels" not in env.policy()["requests"]
    assert machine_store.host_labels(env.store) == {}
    assert env.events == []


def test_set_base_and_undo(env: Env) -> None:
    queue_id = env.make()
    result = done(env.do("queue.set", {"queue": queue_id, "base": "release/2"}))
    assert result["old"] == {"base": "none"}
    assert result["new"] == {"base": "release/2"}
    assert env.get(queue_id).base == "release/2"
    # Undo sends ``old`` back as it came; ``none`` clears the base.
    back = done(env.do("queue.set", {"queue": queue_id, **result["old"]}))
    assert back["new"] == {"base": "none"}
    assert env.get(queue_id).base is None
    added = done(env.do("queue.add", {"name": "rel", "base": "release/2"}))
    assert env.get(added["queue"]).base == "release/2"
    same = done(env.do("queue.set", {"queue": added["queue"], "base": "release/2"}))
    assert same["changed"] is False


@pytest.mark.parametrize("base", ["-x", "a b", "", None])
def test_a_malformed_base_is_never_run(env: Env, base: Any) -> None:
    queue_id = env.make()
    result = env.do("queue.set", {"queue": queue_id, "base": base})
    assert result["refusal"]["code"] == "unknown_request"
    assert env.get(queue_id).base is None


def test_set_budget_with_expect_and_undo(env: Env) -> None:
    queue_id = env.make()
    seen = env.get(queue_id).changed_at
    assert seen is not None
    result = done(
        env.do(
            "queue.set",
            {"queue": queue_id, "budget_day_usd": 12, "budget_month_jobs": 40},
            expect={"changed_at": seen.isoformat()},
        )
    )
    assert result["changed"] is True
    assert result["old"] == {"budget_day_usd": None, "budget_month_jobs": None}
    assert result["new"] == {"budget_day_usd": 12, "budget_month_jobs": 40}
    shown = env.get(queue_id)
    assert (shown.budget_day_usd, shown.budget_month_jobs) == (12, 40)
    assert shown.budget_day_jobs is None
    assert env.actors(queue_id)[-1] == MEMBER
    # The same value again writes nothing.
    again = done(env.do("queue.set", {"queue": queue_id, "budget_day_usd": 12}))
    assert again["changed"] is False
    # A stale ``changed_at`` is refused and changes nothing.
    stale = env.do(
        "queue.set",
        {"queue": queue_id, "budget_day_usd": 99},
        expect={"changed_at": seen.isoformat()},
    )
    assert stale["refusal"]["code"] == "changed"
    assert env.get(queue_id).budget_day_usd == 12
    # Undo sends ``old`` back as it came; null is no cap.
    back = done(env.do("queue.set", {"queue": queue_id, **result["old"]}))
    assert back["changed"] is True
    undone = env.get(queue_id)
    assert (undone.budget_day_usd, undone.budget_month_jobs) == (None, None)


@pytest.mark.parametrize("bad", [0, -1, "5", True])
def test_a_malformed_budget_is_never_run(env: Env, bad: Any) -> None:
    queue_id = env.make()
    result = env.do("queue.set", {"queue": queue_id, "budget_day_jobs": bad})
    assert result["refusal"]["code"] == "unknown_request"
    assert env.get(queue_id).budget_day_jobs is None


def test_set_base_with_expect(env: Env) -> None:
    queue_id = env.make()
    seen = env.get(queue_id).changed_at
    assert seen is not None
    result = done(
        env.do(
            "queue.set",
            {"queue": queue_id, "base": "release/2"},
            expect={"changed_at": seen.isoformat()},
        )
    )
    assert result["old"] == {"base": "none"}
    assert result["new"] == {"base": "release/2"}
    stale = env.do(
        "queue.set",
        {"queue": queue_id, "base": "release/3"},
        expect={"changed_at": seen.isoformat()},
    )
    assert stale["refusal"]["code"] == "changed"
    assert env.get(queue_id).base == "release/2"
    # Undo sends ``old`` back as it came; "none" clears the base.
    assert done(env.do("queue.set", {"queue": queue_id, **result["old"]}))["changed"] is True
    assert env.get(queue_id).base is None
