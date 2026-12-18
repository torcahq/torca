"""``torca cloud run``: the push loop against the in-memory fake service (R3-ONE-RUN)."""

from __future__ import annotations

import json
import logging
import random
import stat
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar

import httpx
import pytest
from typer.testing import CliRunner

from torca import store as store_module
from torca.cli import cloud as cli_cloud
from torca.cli.main import app
from torca.cloud import loop, registry
from torca.cloud.client import CloudClient, check_service_url
from torca.cloud.state import STATE_FILE, load_state, token_mark
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.project import ProjectData
from torca.contracts.cloud.kinds.ticket_text import TicketTextData
from torca.contracts.cloud.messages import Limits
from torca.store import Store
from torca.testing.fake_cloud import BASE_URL, FakeCloud, FakeToken

TOKEN = "torca_c_" + "FAKE" * 10 + "run"  # fake, made for these tests only


class Projects(registry.Collector):
    """A test collector: the projects in :attr:`names`, with a ``repo`` that tests change."""

    KIND: ClassVar[str] = "project"

    def __init__(self, **repos: str | None) -> None:
        self.repos: dict[str, str | None] = dict(repos)
        self.calls = 0

    def collect(self, ctx: registry.Context) -> Iterable[KindData]:
        self.calls += 1
        return [ProjectData(name=name, repo=repo) for name, repo in self.repos.items()]


class Texts(registry.Collector):
    """A test collector of a kind that needs ``share tickets``."""

    KIND: ClassVar[str] = "ticket_text"

    def collect(self, ctx: registry.Context) -> Iterable[KindData]:
        return [TicketTextData.model_validate({"ticket_id": 1, "body": "plan", "digest": "d1"})]


class Broken(registry.Collector):
    KIND: ClassVar[str] = "host"

    def collect(self, ctx: registry.Context) -> Iterable[KindData]:
        raise RuntimeError("boom")


class Waits:
    """The connector's ``wait``: records each delay, runs ``between`` and stops after ``rounds``."""

    def __init__(self, rounds: int, between: Callable[[int], None] | None = None) -> None:
        self.rounds = rounds
        self.between = between
        self.delays: list[float] = []

    def __call__(self, seconds: float) -> bool:
        self.delays.append(seconds)
        if self.between is not None:
            self.between(len(self.delays))
        return len(self.delays) >= self.rounds


@pytest.fixture
def fake() -> FakeCloud:
    return FakeCloud()


@pytest.fixture
def token(fake: FakeCloud) -> FakeToken:
    return fake.add_token(TOKEN)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / "data" / "torca.db")


def settings(mark: str = "m1", **kw: Any) -> loop.Settings:
    return loop.Settings(url=BASE_URL, installation="inst1", token_mark=mark, **kw)


def connector(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    wait: Waits,
    *,
    collectors: dict[str, registry.Collector] | None = None,
    transport: httpx.BaseTransport | None = None,
    **kw: Any,
) -> loop.Connector:
    client = CloudClient(BASE_URL, token.token, transport=transport or fake.transport())
    return loop.Connector(
        kw.pop("settings", None) or settings(),
        client=client,
        store=store,
        state_path=tmp_path / "state" / STATE_FILE,
        collectors=collectors if collectors is not None else {},
        wait=wait,
        **kw,
    )


def bodies(fake: FakeCloud, call: str) -> list[dict[str, Any]]:
    return [c.body for c in fake.calls if c.call == call and c.body is not None]


def keys(body: dict[str, Any]) -> list[tuple[str, str]]:
    return [(r["kind"], r["key"]) for r in body["records"]]


# Acceptance tests --------------------------------------------------------------------------------


def test_only_changed_records_are_sent(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    projects = Projects(alpha="org/a", beta="org/b")

    def between(round_: int) -> None:
        if round_ == 1:
            projects.repos["beta"] = "org/b2"  # one record changes
        if round_ == 3:
            del projects.repos["alpha"]  # one record goes

    wait = Waits(4, between)
    outcome = connector(fake, token, store, tmp_path, wait, collectors={"project": projects}).run()

    assert outcome.code == 0
    syncs = bodies(fake, "sync")
    assert [keys(s) for s in syncs] == [
        [("project", "alpha"), ("project", "beta")],
        [("project", "beta")],
        [],
        [],
    ]
    assert [s["removed"] for s in syncs] == [[], [], [], [{"kind": "project", "key": "alpha"}]]
    assert [s["full"] for s in syncs] == [True, False, False, False]
    copy = fake.bridge(token.token).records
    assert set(copy) == {("project", "beta")}
    assert copy[("project", "beta")]["data"]["repo"] == "org/b2"
    assert [c.call for c in fake.calls][-1] == "bye"

    # A restart with the state file sends nothing that the service already has.
    fake.calls.clear()
    connector(fake, token, store, tmp_path, Waits(1), collectors={"project": projects}).run()
    assert [keys(s) for s in bodies(fake, "sync")] == [[]]
    assert bodies(fake, "sync")[0]["full"] is False


def test_dropped_answer_repeats_safely(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    for n in range(3):
        store.append_event("job.started", job_key=f"j{n}", data={"n": n})
    fake.drop_answer(call="sync")
    wait = Waits(2)
    run = connector(fake, token, store, tmp_path, wait, collectors={"project": Projects(a="r")})
    assert run.run().code == 0

    syncs = [c for c in fake.calls if c.call == "sync"]
    assert [c.dropped for c in syncs] == [True, False]
    first, second = (c.body or {} for c in syncs)
    for part in ("removed", "events", "full", "epoch"):
        assert first[part] == second[part], part
    same = [{k: v for k, v in r.items() if k != "as_of"} for r in first["records"]]
    assert same == [{k: v for k, v in r.items() if k != "as_of"} for r in second["records"]]
    assert [e["id"] for e in second["events"]] == [1, 2, 3]
    assert 1.5 <= wait.delays[0] <= 2.5  # first back-off step, with spread
    bridge = fake.bridge(token.token)
    assert len(bridge.events) == 3
    assert bridge.position().events == 3
    state = load_state(tmp_path / "state" / STATE_FILE)
    assert state is not None
    assert state.events.id == 3
    assert state.revs == {"project": {"a": second["records"][0]["rev"]}}


def test_401_stops_until_connect(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    wait = Waits(5, lambda n: fake.revoke(token.token) if n == 1 else None)
    outcome = connector(fake, token, store, tmp_path, wait).run()
    assert (outcome.code, outcome.reason) == (1, "unauthorized")
    assert "torca cloud connect" in outcome.message
    assert TOKEN not in outcome.message
    assert [c.call for c in fake.calls] == ["hello", "sync", "sync"]  # no retry, no bye
    assert len(wait.delays) == 1

    # A restart with the same token does not call the service at all.
    fake.calls.clear()
    again = connector(fake, token, store, tmp_path, Waits(1)).run()
    assert again.reason == "unauthorized"
    assert fake.calls == []

    # After 'torca cloud connect' with a new token (a new mark), it runs again. The service lets
    # the new connector take over once the old one has been quiet for 2 minutes.
    fresh = fake.add_token(bridge_id=token.bridge.bridge_id)
    fake.clock = lambda: datetime.now(UTC) + timedelta(minutes=3)
    outcome = connector(fake, fresh, store, tmp_path, Waits(1), settings=settings("m2")).run()
    assert outcome.code == 0
    assert [c.call for c in fake.calls] == ["hello", "sync", "bye"]
    state = load_state(tmp_path / "state" / STATE_FILE)
    assert state is not None
    assert state.stopped is None


def test_restored_store_starts_new_epoch(fake: FakeCloud, token: FakeToken, tmp_path: Path) -> None:
    db = tmp_path / "data" / "torca.db"
    store = Store(db)
    for n in range(3):
        store.append_event("job.started", data={"n": n})
    connector(fake, token, store, tmp_path, Waits(1)).run()
    state = load_state(tmp_path / "state" / STATE_FILE)
    assert state is not None
    assert state.events.id == 3
    old_epoch = state.epoch

    # Restore an older backup: it has one event, then a new one gets id 2 again.
    db.unlink()
    restored = Store(db)
    restored.append_event("job.started", data={"n": 0})
    restored.append_event("job.finished", data={})
    fake.calls.clear()
    connector(fake, token, restored, tmp_path, Waits(1)).run()

    hello, sync = bodies(fake, "hello")[0], bodies(fake, "sync")[0]
    assert hello["epoch"] != old_epoch
    assert sync["epoch"] == hello["epoch"]
    assert sync["full"] is True
    assert [(e["id"], e["type"]) for e in sync["events"]] == [
        (1, "job.started"),
        (2, "job.finished"),
    ]
    bridge = fake.bridge(token.token)
    assert bridge.position(old_epoch).events == 3
    assert bridge.position().events == 2


def test_never_follows_redirect(store: Store, tmp_path: Path) -> None:
    seen: list[httpx.URL] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url)
        return httpx.Response(307, headers={"Location": "https://elsewhere.example.org/grab"})

    fake = FakeCloud()
    token = fake.add_token(TOKEN)
    wait = Waits(2)
    outcome = connector(
        fake, token, store, tmp_path, wait, transport=httpx.MockTransport(handler)
    ).run()

    assert outcome.code == 0
    assert [u.host for u in seen] == ["cloud.example.org", "cloud.example.org"]
    assert {u.path for u in seen} == {"/connect/v1/hello"}
    assert len(wait.delays) == 2  # retried with back-off, never at the new address


def test_service_requests_are_never_run(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def forbidden(*_: object, **__: object) -> object:
        raise AssertionError("the connector must not look up request handlers")

    monkeypatch.setattr(registry, "handlers", forbidden)

    def ask(round_: int) -> None:
        if round_ == 1:
            fake.request(token.token, "ticket.cancel", {"ticket_id": 1}, scope="tickets")
            fake.watch(token.token, "log:run-1")
            fake.ask_rotate(token.token)

    caplog.set_level(logging.INFO, logger="torca.cloud")
    connector(fake, token, store, tmp_path, Waits(3, ask)).run()

    syncs = bodies(fake, "sync")
    assert len(syncs) == 3
    assert all(s["results"] == [] for s in syncs)
    bridge = fake.bridge(token.token)
    assert bridge.results == {}
    assert len(bridge.pending) == 1
    assert [c.call for c in fake.calls if c.call in ("logs", "rotate")] == []
    dropped = [r for r in caplog.records if "dropped request" in r.getMessage()]
    assert len(dropped) == 1  # logged once, not on every sync
    ignored = [r for r in caplog.records if "ignored topic log:run-1" in r.getMessage()]
    assert len(ignored) == 1  # `logs` is not shared: the topic is not answered
    assert not hasattr(loop, "Executor")


# More behaviour ----------------------------------------------------------------------------------


def test_lost_state_file_starts_new_epoch(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    projects = Projects(a="r")
    connector(fake, token, store, tmp_path, Waits(1), collectors={"project": projects}).run()
    path = tmp_path / "state" / STATE_FILE
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    first = json.loads(path.read_text())
    assert TOKEN not in path.read_text()
    path.unlink()
    fake.calls.clear()
    connector(fake, token, store, tmp_path, Waits(1), collectors={"project": projects}).run()
    sync = bodies(fake, "sync")[0]
    assert sync["epoch"] != first["epoch"]
    assert sync["full"] is True
    assert keys(sync) == [("project", "a")]


@pytest.mark.parametrize(
    ("status", "code", "words"),
    [
        (409, "other_instance", "another connector"),
        (409, "other_installation", "another installation"),
        (426, "upgrade_required", "upgrade torca"),
    ],
)
def test_409_and_426_stop_with_a_message(
    fake: FakeCloud,
    token: FakeToken,
    store: Store,
    tmp_path: Path,
    status: int,
    code: str,
    words: str,
) -> None:
    fake.fail(status, call="hello", code=code)
    outcome = connector(fake, token, store, tmp_path, Waits(5)).run()
    assert outcome.code == 1
    assert words in outcome.message
    assert [c.call for c in fake.calls] == ["hello"]


def test_429_honours_retry_after_and_errors_back_off(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    fake.fail(429, call="sync", retry_after_s=7)
    fake.fail(503, call="sync", times=3)
    wait = Waits(5)
    connector(fake, token, store, tmp_path, wait).run()
    assert 7 <= wait.delays[0] <= 8
    assert all(0.75 * b <= d <= 1.25 * b for d, b in zip(wait.delays[1:4], (2, 4, 8), strict=True))
    assert wait.delays[4] == 30  # back to the interval the service sets


def test_backoff_is_capped() -> None:
    rng = random.Random(1)  # noqa: S311 - spread of retry times
    assert all(loop.backoff_delay(n, rng) <= 300 for n in range(1, 40))
    assert loop.backoff_delay(30, rng) >= 225


def test_catch_up_pages_without_waiting(token: FakeToken, store: Store, tmp_path: Path) -> None:
    fake = FakeCloud(limits=Limits(max_events=2, max_records=1))
    token = fake.add_token(TOKEN)
    for n in range(5):
        store.append_event("job.started", data={"n": n})
    wait = Waits(1)
    connector(
        fake, token, store, tmp_path, wait, collectors={"project": Projects(a="1", b="2")}
    ).run()
    syncs = bodies(fake, "sync")
    assert [[e["id"] for e in s["events"]] for s in syncs] == [[1, 2], [3, 4], [5]]
    assert [len(s["records"]) for s in syncs] == [1, 1, 0]
    assert [s["events_left"] > 0 for s in syncs] == [True, True, False]
    assert len(wait.delays) == 1  # one round, three calls
    assert fake.bridge(token.token).position().events == 5


def test_events_are_reduced_and_ticket_events_included(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    ticket, _ = store.add_ticket(project="p", title="t", body="private", created_by="me")
    store.add_ticket_event(ticket.id, "comment", body="private", data={"note": "private"})
    store.append_event("job.finished", ticket_id=ticket.id, data={"summary_md": "private"})
    connector(fake, token, store, tmp_path, Waits(1)).run()
    events = bodies(fake, "sync")[0]["events"]
    assert {e["table"] for e in events} == {"events", "ticket_events"}
    assert all(e["data"] == {} for e in events)
    assert "private" not in json.dumps(bodies(fake, "sync"))


def test_unshared_kinds_and_broken_collectors(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    collectors: dict[str, registry.Collector] = {
        "ticket_text": Texts(),
        "host": Broken(),
        "project": Projects(a="1"),
    }
    connector(fake, token, store, tmp_path, Waits(1), collectors=collectors).run()
    assert keys(bodies(fake, "sync")[0]) == [("project", "a")]
    fake.calls.clear()
    connector(
        fake,
        token,
        store,
        tmp_path,
        Waits(1),
        collectors=collectors,
        settings=settings(share=frozenset({"tickets"})),
    ).run()
    assert keys(bodies(fake, "sync")[0]) == [("ticket_text", "1")]


def test_resync_sends_everything_again(
    fake: FakeCloud, token: FakeToken, store: Store, tmp_path: Path
) -> None:
    projects = Projects(a="1")
    wait = Waits(2, lambda n: fake.ask_resync(token.token) if n == 1 else None)
    connector(fake, token, store, tmp_path, wait, collectors={"project": projects}).run()
    assert [c.call for c in fake.calls] == ["hello", "sync", "sync", "hello", "sync", "bye"]
    last = bodies(fake, "sync")[-1]
    assert last["full"] is True
    assert keys(last) == [("project", "a")]


def test_only_https_or_loopback() -> None:
    assert check_service_url("http://127.0.0.1:3000/") == "http://127.0.0.1:3000"
    assert check_service_url("https://connect.example.org") == "https://connect.example.org"
    for bad in ("http://connect.example.org", "ftp://127.0.0.1", "https://u:p@example.org"):
        with pytest.raises(ValueError, match="service URL"):
            check_service_url(bad)


def test_lock_allows_one_connector(tmp_path: Path) -> None:
    with (
        loop.connector_lock(tmp_path),
        pytest.raises(loop.AlreadyRunning),
        loop.connector_lock(tmp_path),
    ):
        pass
    with loop.connector_lock(tmp_path):
        pass


def test_store_pages_events(store: Store) -> None:
    for n in range(5):
        store.append_event("e", data={"n": n})
    assert [e.id for e in store.events_after(0, 2)] == [1, 2]
    assert [e.id for e in store.events_after(2, 10)] == [3, 4, 5]
    assert store.events_after(5, 10) == []
    ticket, _ = store.add_ticket(project="p", title="t", created_by="me")
    for n in range(3):
        store.add_ticket_event(ticket.id, "comment", body=str(n))
    first = store.ticket_events_after(0, 1)
    assert [e.ticket_id for e in first] == [ticket.id]
    assert store.ticket_events_after(first[-1].id, 10) == store.ticket_events(ticket.id)[1:]


# The command -------------------------------------------------------------------------------------


@pytest.fixture
def connected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake: FakeCloud) -> Path:
    config = tmp_path / "config"
    config.mkdir()
    secret = config / "cloud-token"
    secret.write_text(TOKEN + "\n")
    secret.chmod(0o600)
    (config / "torca.toml").write_text(
        f'[cloud]\nurl = "{BASE_URL}"\ntoken = "file:{secret}"\n', encoding="utf-8"
    )
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(config))
    monkeypatch.setenv("TORCA_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(cli_cloud, "run_transport", fake.transport())
    monkeypatch.setattr(registry, "collectors", lambda *_: {})
    Store(tmp_path / "data" / "torca.db")  # the Bridge made its store; the connector only reads it
    return tmp_path


def test_run_command_stops_on_401_until_connect(
    connected: Path, fake: FakeCloud, token: FakeToken
) -> None:
    fake.fail(401, call="hello")
    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code == 1
    assert "torca cloud connect" in result.output
    assert TOKEN not in result.output
    calls = len(fake.calls)

    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code == 1
    assert len(fake.calls) == calls  # stopped without calling the service

    # 'torca cloud connect' pins keys again: a new mark, so the connector calls the service.
    keys_file = connected / "state" / "cloud-keys.json"
    keys_file.write_text(json.dumps({"pinned_at": "2026-12-17T14:00:00+00:00"}))
    fake.fail(409, call="hello")  # ends the run at once
    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code == 1
    assert "another connector" in result.output
    assert len(fake.calls) == calls + 1
    mark = token_mark(TOKEN, "2026-12-17T14:00:00+00:00")
    assert loop.prepare().settings.token_mark == mark


def test_run_command_needs_a_cloud_table(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = tmp_path / "config"
    config.mkdir()
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(config))
    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code != 0
    assert "torca cloud connect" in result.output


def test_run_command_uses_the_event_allowlist(
    connected: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``torca cloud run`` filters events through the allow-list, not the bare default."""
    import functools

    from torca.cloud import allowlist

    seen: dict[str, object] = {}

    class Stub:
        def __init__(self, *_: object, **kwargs: object) -> None:
            seen.update(kwargs)

        def stop(self) -> None: ...

        def run(self) -> loop.Outcome:
            return loop.Outcome(0, "stopped", "")

    monkeypatch.setattr(loop, "Connector", Stub)
    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code == 0, result.output
    assert store_module.is_read_only()
    assert seen["store"].read_only  # type: ignore[attr-defined]
    chosen = seen["event_filter"]
    assert isinstance(chosen, functools.partial)
    assert chosen.func is allowlist.reduce_event_row
    assert "state" in chosen.keywords["shared"]


def test_run_command_without_a_store_says_so(connected: Path) -> None:
    """The connector never creates the store: a missing one is a clear error, not a new file."""
    (connected / "data" / "torca.db").unlink()
    result = CliRunner().invoke(app, ["cloud", "run"])
    assert result.exit_code == 1
    assert "does not exist" in result.output
    assert not (connected / "data" / "torca.db").exists()
