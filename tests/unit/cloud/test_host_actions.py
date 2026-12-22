"""Host actions from the service: ``pause_host`` and ``resume_host`` (and nothing else).

The Bridge side against the fake service and the Prefect double. The connector runs a request
only when the owner turned ``host_actions`` on, after the signature, Bridge, epoch, expiry and
scope checks, and at most once.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca.cloud import loop
from torca.cloud.client import CloudClient, _raw_requests
from torca.cloud.state import STATE_FILE, load_state, save_state
from torca.contracts.cloud.requests import all_requests
from torca.contracts.hostreport import HostReport, SlotInfo
from torca.contracts.pauses import PausesEnvelope
from torca.control import pauses as control
from torca.model import Pause, PauseReason, PauseScope
from torca.store import Store
from torca.testing.fake_cloud import BASE_URL, Ed25519Signer, FakeCloud, FakeToken
from torca.testing.fake_prefect_io import FakePrefectIO

TOKEN = "torca_c_" + "FAKE" * 10 + "act"  # fake, made for these tests only
CONFIG = '[bridge]\ninstallation = "inst01"\n'


class Waits:
    def __init__(self, rounds: int, between: Callable[[int], None] | None = None) -> None:
        self.rounds = rounds
        self.between = between
        self.count = 0

    def __call__(self, seconds: float) -> bool:
        self.count += 1
        if self.between is not None:
            self.between(self.count)
        return self.count >= self.rounds


class Env:
    def __init__(self, tmp_path: Path, prefect: FakePrefectIO) -> None:
        self.tmp = tmp_path
        self.prefect = prefect
        self.fake = FakeCloud()
        self.token: FakeToken = self.fake.add_token(TOKEN, scopes=("share", "tickets"))
        self.store = Store(tmp_path / "data" / "torca.db")
        self.keys = tmp_path / "state" / "cloud-keys.json"
        self.keys.parent.mkdir(exist_ok=True)
        self.write_keys(Ed25519Signer.test_key())
        self.events: list[tuple[str, dict[str, Any], str]] = []
        self.queue: list[tuple[dict[str, Any], str, dict[str, Any], dict[str, Any]]] = []

    def write_keys(self, signer: Ed25519Signer) -> None:
        self.keys.write_text(json.dumps({"keys": [signer.signing_key()]}), encoding="utf-8")

    def settings(self, **kw: Any) -> loop.Settings:
        values: dict[str, Any] = {
            "accept": frozenset({"tickets"}),
            "host_actions": True,
            "keys_file": self.keys,
        }
        return loop.Settings(
            url=BASE_URL,
            installation="inst1",
            token_mark="m1",  # noqa: S106
            **{**values, **kw},
        )

    def run(self, rounds: int = 4, **kw: Any) -> loop.Connector:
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

    def results(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for call in self.fake.calls:
            if call.call == "sync" and call.body:
                for result in call.body["results"]:
                    out[result["id"]] = result
        return out

    def ask(self, name: str, host: str = "host-a", **kw: Any) -> dict[str, Any]:
        """A request to send once the connector said hello; filled in (``id`` …) by then."""
        ref: dict[str, Any] = {}
        self.queue.append((ref, name, {"host": host}, kw))
        return ref

    def held(self) -> dict[str, Pause]:
        return {str(p.scope): p for p in self.prefect.read_pauses().pauses}


def report(host: str) -> HostReport:
    return HostReport(
        host=host,
        version="0.0.0",
        ts=datetime.now(UTC),
        accepting=True,
        draining=False,
        routes=[],
        capabilities=[],
        running=[],
        slots=SlotInfo(limit=1, used=0),
        guards=[],
        runners={},
    )


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    prefect = FakePrefectIO(installation="inst01")
    prefect.publish_host_report(report("host-a"))
    prefect.publish_host_report(report("host-b"))
    monkeypatch.setattr(control, "connect", lambda _config: prefect)
    return Env(tmp_path, prefect)


def once(action: Callable[[], object]) -> Callable[[int], None]:
    def between(round_: int) -> None:
        if round_ == 1:
            action()

    return between


def test_pause_host_runs_and_reports(env: Env) -> None:
    request = env.ask("pause_host", created_by="cloud:mem_3Fq9")
    env.run(rounds=3)

    pause = env.held()["host:host-a"]
    assert pause.reason is PauseReason.MANUAL
    assert pause.until is None
    assert pause.set_by == "cloud:mem_3Fq9"
    assert "cloud:mem_3Fq9" in pause.note
    assert request["id"] in pause.note
    done = env.results()[request["id"]]
    assert done["state"] == "done"
    assert done["result"]["host"] == "host-a"
    assert done["result"]["paused"] is True
    [(kind, data, key)] = env.events
    assert kind == "cloud.host_paused"
    assert data == {"host": "host-a", "request_id": request["id"], "requested_by": "cloud:mem_3Fq9"}
    assert key == f"cloud-request:{request['id']}"


def test_resume_host_lifts_only_the_host_pause(env: Env) -> None:
    now = datetime.now(UTC)
    pauses = [
        Pause(
            scope=PauseScope.parse(scope),
            reason=PauseReason.MANUAL,
            since=now,
            set_by="cli:me@here",
        )
        for scope in ("all", "project:api", "runner:claude", "host:host-a", "host:host-b")
    ]
    env.prefect.update_pauses(lambda _: PausesEnvelope(installation="inst01", pauses=pauses))
    request = env.ask("resume_host", "host-a")
    env.run(rounds=3)

    assert set(env.held()) == {"all", "project:api", "runner:claude", "host:host-b"}
    assert env.results()[request["id"]]["result"] == {"host": "host-a", "lifted": True}
    assert env.events[0][0] == "cloud.host_resumed"


def test_resume_host_without_a_pause_is_done_and_lifts_nothing(env: Env) -> None:
    request = env.ask("resume_host", "host-a")
    env.run(rounds=3)

    assert env.results()[request["id"]]["result"] == {"host": "host-a", "lifted": False}


def test_resume_host_with_the_mark_it_saw(env: Env) -> None:
    """An Undo names the pause it means: after a later pause of the host was merged into it, a
    resume with the first mark is refused and lifts nothing; one with the present mark lifts it."""
    paused = env.ask("pause_host")
    env.run(rounds=3)
    first = env.results()[paused["id"]]["result"]["changed_at"]
    assert first == env.held()["host:host-a"].since.isoformat()

    control.pause(None, PauseScope("host", "host-a"), duration_s=7200, set_by="cli:me@here")
    merged = env.held()["host:host-a"]
    assert merged.until is None  # the first pause still decides how long it holds
    assert merged.mark.isoformat() != first

    stale = env.ask("resume_host", expect={"pause_changed_at": first})
    env.run(rounds=3)
    result = env.results()[stale["id"]]
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert env.held()["host:host-a"] == merged
    assert [kind for kind, _, _ in env.events] == ["cloud.host_paused"]

    present = env.ask("resume_host", expect={"pause_changed_at": merged.mark.isoformat()})
    env.run(rounds=3)
    assert env.results()[present["id"]]["result"] == {"host": "host-a", "lifted": True}
    assert env.held() == {}


@pytest.mark.parametrize("step", [timedelta(0), timedelta(minutes=-5)])
@pytest.mark.parametrize("hours", [None, 1])  # the first pause still holds, or has run out
def test_a_new_pause_has_a_new_mark_also_when_the_clock_does_not_move_on(
    env: Env, step: timedelta, hours: int | None
) -> None:
    now = datetime.now(UTC)
    scope = PauseScope("host", "host-a")
    first = Pause(
        scope=scope,
        reason=PauseReason.MANUAL,
        since=now,
        until=None if hours is None else now - timedelta(hours=hours),
        set_by="cloud:mem_1",
    )
    env.prefect.update_pauses(lambda e: e.model_copy(update={"pauses": [first]}))
    control.pause(None, scope, duration_s=60, set_by="cli:me@here", clock=lambda: now + step)
    held = env.held()["host:host-a"]
    assert held.mark > first.mark
    if hours is not None:  # it replaced the first: it holds at once, on the clock it was set by
        assert held.active_at(now + step)


def test_resume_host_with_a_mark_and_no_pause_is_refused(env: Env) -> None:
    request = env.ask("resume_host", expect={"pause_changed_at": "2026-12-16T10:00:00Z"})
    env.run(rounds=3)
    assert env.results()[request["id"]]["refusal"]["code"] == "changed"


def test_off_by_default_nothing_runs_and_nothing_is_reported(env: Env) -> None:
    request = env.ask("pause_host")
    env.run(host_actions=False)

    assert env.held() == {}
    assert env.results() == {}
    assert request["id"] in env.fake.bridge(env.token.token).pending


def test_needs_the_tickets_scope_in_accept(env: Env) -> None:
    env.ask("pause_host")
    env.run(accept=frozenset())

    assert env.held() == {}
    assert env.results() == {}


def test_token_without_the_scope_is_refused(env: Env) -> None:
    env.token.scopes = ("share",)
    request = env.ask("pause_host", scope="tickets")
    env.run(rounds=3)

    assert env.held() == {}
    refusal = env.results()[request["id"]]["refusal"]
    assert refusal["code"] == "scope_not_accepted"


@pytest.mark.parametrize(
    ("name", "args", "kw", "code"),
    [
        ("pause_host", {"host": "host-a", "scope": "all"}, {}, "unknown_request"),
        ("pause_host", {"host": "all"}, {"as_is": True}, "failed"),  # a plain name, no such host
        ("pause_host", {"host": "host-a:x"}, {}, "unknown_request"),
        ("pause_host", {"host": "a b"}, {}, "unknown_request"),
        ("pause_host", {"host": "$(reboot)"}, {}, "unknown_request"),
        ("pause_host", {"host": "../x"}, {}, "unknown_request"),
        ("pause_host", {}, {}, "unknown_request"),
        ("pause_scope", {"host": "host-a"}, {"scope": "tickets"}, "unknown_request"),
        ("ticket.cancel", {"ticket_id": 1}, {}, "unknown_request"),
        ("pause_host", {"host": "host-a"}, {"scope": "share"}, "scope_not_accepted"),
        ("pause_host", {"host": "host-a"}, {"scope": "config"}, "scope_not_accepted"),
        ("pause_host", {"host": "host-a"}, {"created_by": "cli:root@x"}, "bad_request"),
        ("pause_host", {"host": "host-a"}, {"created_by": "cloud:a b"}, "bad_request"),
        ("pause_host", {"host": "host-a"}, {"ttl": timedelta(seconds=-1)}, "expired"),
        ("pause_host", {"host": "host-a"}, {"ttl": timedelta(hours=2)}, "expired"),
        ("pause_host", {"host": "host-a"}, {"delay": timedelta(minutes=2)}, "expired"),
        ("pause_host", {"host": "host-a"}, {"epoch": "other-epoch"}, "wrong_bridge"),
        ("pause_host", {"host": "host-a"}, {"signer": Ed25519Signer.generate()}, "bad_signature"),
        (
            "pause_host",
            {"host": "host-a"},
            {"signer": Ed25519Signer.generate("test-2026-1")},
            "bad_signature",
        ),
    ],
)
def test_refused_requests_do_nothing(
    env: Env, name: str, args: dict[str, Any], kw: dict[str, Any], code: str
) -> None:
    kw = dict(kw)
    kw.pop("as_is", None)
    if "scope" not in kw:
        kw["scope"] = "tickets"
    request: dict[str, Any] = {}
    env.queue.append((request, name, args, kw))
    env.run(rounds=3)

    result = env.results()[request["id"]]
    assert result["state"] in ("refused", "failed")
    assert result["refusal"]["code"] == code
    assert env.held() == {}
    assert env.events == []


def test_a_member_the_signature_covers_but_this_torca_does_not_know_still_verifies(
    env: Env,
) -> None:
    request = env.ask("pause_host", extra={"future_member": 1})
    env.run(rounds=3)

    assert env.results()[request["id"]]["state"] == "done"


def test_unknown_host_is_not_paused(env: Env) -> None:
    request = env.ask("pause_host", "host-zzz")
    env.run(rounds=3)

    result = env.results()[request["id"]]
    assert result["state"] == "failed"
    assert env.held() == {}


def test_unsigned_refusal_is_reported_once_and_not_kept(env: Env, tmp_path: Path) -> None:
    request = env.ask("pause_host", signer=Ed25519Signer.generate())
    env.run(rounds=6)

    syncs = [c.body for c in env.fake.calls if c.call == "sync" and c.body]
    sent = [r for s in syncs for r in s["results"] if r["id"] == request["id"]]
    assert len(sent) == 1
    state = load_state(tmp_path / "state" / STATE_FILE)
    assert state is not None
    assert state.actions == {}


def test_a_request_runs_once_also_after_a_restart(env: Env) -> None:
    request = env.ask("pause_host")
    env.run(rounds=3)
    assert "host:host-a" in env.held()

    # Someone resumes by hand, the connector restarts, and the service still sends the request.
    control.resume(None, PauseScope.parse("host:host-a"))
    bridge = env.fake.bridge(env.token.token)
    bridge.results.clear()
    bridge.pending[request["id"]] = {k: v for k, v in request.items()}
    env.run(rounds=4)

    assert env.held() == {}
    assert len(env.events) == 1
    assert env.results()[request["id"]]["state"] == "done"


def test_a_request_started_before_a_crash_is_unknown_and_not_run(env: Env) -> None:
    request = env.ask("pause_host")
    env.run(rounds=1)  # hello and a first sync: the state file names the epoch and bridge
    path = env.tmp / "state" / STATE_FILE
    state = load_state(path)
    assert state is not None
    expires = datetime.fromisoformat(request["expires_at"].replace("Z", "+00:00"))
    from torca.cloud.state import ActionEntry

    state.actions[request["id"]] = ActionEntry(state="started", expires_at=expires.isoformat())
    save_state(path, state)
    env.run(rounds=4)

    assert env.held() == {}
    assert env.results()[request["id"]]["state"] == "unknown"


def test_a_failing_event_write_is_reported_not_fatal(env: Env) -> None:
    def broken(*_: object) -> None:
        raise OSError("disk full")

    request = env.ask("pause_host")

    def between(round_: int) -> None:
        if round_ == 1:
            request.update(env.fake.request(env.token.token, "pause_host", {"host": "host-a"}))

    client = CloudClient(BASE_URL, env.token.token, transport=env.fake.transport())
    loop.Connector(
        env.settings(),
        client=client,
        store=env.store,
        state_path=env.tmp / "state" / STATE_FILE,
        collectors={},
        wait=Waits(3, between),
        record_event=broken,
    ).run()

    assert "host:host-a" in env.held()
    assert env.results()[request["id"]]["result"]["event"] is False


def test_more_requests_than_one_answer_takes_are_taken_later(env: Env) -> None:
    refs = [env.ask("pause_host", "host-a") for _ in range(loop.MAX_REQUESTS_PER_SYNC + 3)]
    env.run(rounds=8)

    assert set(env.results()) == {r["id"] for r in refs}


def test_only_two_requests_are_defined_for_the_scope() -> None:
    names = {n for n, model in all_requests().items() if model.NAME.endswith("_host")}
    assert names == {"pause_host", "resume_host"}


def test_a_member_name_twice_hides_every_request() -> None:
    body = b'{"requests": [{"id": "x", "args": {"host": "a", "host": "b"}}]}'
    assert _raw_requests(body) == []
    assert _raw_requests(b'{"requests": [{"id": "x"}, 5]}') == [{"id": "x"}]
    assert _raw_requests(b"[]") == []


def test_pause_view_envelope_is_valid(env: Env) -> None:
    env.ask("pause_host")
    env.run(rounds=3)

    envelope = env.prefect.read_pauses()
    assert isinstance(envelope, PausesEnvelope)
    assert [str(p.scope) for p in envelope.pauses] == ["host:host-a"]


def test_a_service_clock_set_back_does_not_revive_an_expired_request(env: Env) -> None:
    # The service's clock says it is 2 hours ago; the Bridge's own clock still knows better.
    env.fake.clock = lambda: datetime.now(UTC) - timedelta(hours=2)
    request = env.ask("pause_host", ttl=timedelta(minutes=50))  # by that clock: valid for 50 min
    env.run(rounds=3)

    assert env.held() == {}
    assert env.results()[request["id"]]["refusal"]["code"] == "expired"
