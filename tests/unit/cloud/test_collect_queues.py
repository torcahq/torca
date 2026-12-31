"""The ``tqueue`` records, and the queue of every ``ticket`` and ``project`` record."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from tests.support.queues import control_queue
from torca import queue_store
from torca.cloud import allowlist
from torca.cloud.collect.project import ProjectCollector
from torca.cloud.collect.ticket import TicketCollector
from torca.cloud.collect.tqueue import TicketQueueCollector
from torca.config.load import load_config
from torca.contracts.cloud.base import KindData
from torca.control import pauses
from torca.control import queues as control
from torca.model import ItemState, PauseScope
from torca.store import Store

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[routes.gpu]

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"

[projects.ml]
repo = "https://example.org/acme/ml.git"
publisher = "github"
route = "gpu"

[projects.web]
repo = "https://example.org/acme/web.git"
publisher = "github"
"""


class Ctx:
    def __init__(self, config_path: str) -> None:
        self.config_path: str | None = config_path
        self.installation = "inst01"
        self.epoch = "e1"
        self.shared = frozenset({"state"})
        self.accepted: frozenset[str] = frozenset()

    def now(self) -> datetime:
        return datetime.now(UTC)


class Env:
    def __init__(self, home: Path, prefect: FakePrefectIO) -> None:
        self.path = home / "config" / "torca.toml"
        self.ctx = Ctx(str(self.path))
        self.prefect = prefect
        self.store = Store.in_data_dir()
        control.list_queues()  # the queues of the routes
        self.revs: dict[str, str] = {}

    def write(self, text: str) -> None:
        self.path.write_text(text, encoding="utf-8")
        self.ctx = Ctx(str(self.path))

    def records(self) -> dict[str, dict[str, Any]]:
        return {r.record_key(): r.model_dump() for r in TicketQueueCollector().collect(self.ctx)}

    def sync(self) -> dict[str, dict[str, Any] | None]:
        """What a sync would send now: changed records, and ``None`` for removed ones."""
        now = datetime.now(UTC)
        records: list[KindData] = list(TicketQueueCollector().collect(self.ctx))
        current = {r.record_key(): r.to_record(now) for r in records}
        sent: dict[str, dict[str, Any] | None] = {
            k: r.data for k, r in current.items() if self.revs.get(k) != r.rev
        }
        sent.update(dict.fromkeys(set(self.revs) - set(current)))
        self.revs = {k: r.rev for k, r in current.items()}
        return sent

    def ticket(self, project: str = "api", **kw: Any) -> int:
        ticket, _ = self.store.add_ticket(project=project, title="t", created_by="cli:x", **kw)
        return ticket.id

    def tickets(self) -> dict[int, dict[str, Any]]:
        return {int(r.record_key()): r.model_dump() for r in TicketCollector().collect(self.ctx)}

    def default_id(self) -> str:
        return next(q.id for q in control.list_queues(all_queues=True).queues if q.default)

    def route_id(self, route: str) -> str:
        return next(q.id for q in control.list_queues(all_queues=True).queues if q.route == route)


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG", str(folder / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    fake = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: fake)
    return Env(tmp_path, fake)


# tqueue -----------------------------------------------------------------------------------------


def test_the_record_has_the_tags_and_one_without_them_is_valid(env: Env) -> None:
    from torca.contracts.cloud.kinds.tqueue import TicketQueueData

    queue_id = control_queue("fast").queue.id
    assert env.records()[queue_id]["tags"] == []
    control.tag_queue(None, queue_id, add=["q1", "checkout"])
    sent = env.sync()[queue_id]
    assert sent is not None
    assert sent["tags"] == ["checkout", "q1"]
    old = {k: v for k, v in sent.items() if k != "tags"}
    assert TicketQueueData.model_validate(old).tags == []
    assert "tags" in allowlist.KIND_FIELDS["tqueue"]


def test_a_record_after_each_kind_of_change(env: Env) -> None:
    first = env.sync()
    assert {d["name"] for d in first.values() if d} == {
        "gpu"
    }  # the catch-all is left out while it has no ticket
    assert env.sync() == {}  # nothing changed: nothing is sent

    queue_id = control_queue("fast", weight=2).queue.id
    created = env.sync()
    # The other queues of its priority have a smaller share now, so they are sent too.
    assert set(created) == {*first, queue_id}
    made = created[queue_id]
    assert made is not None
    assert made["name"] == "fast"

    queue_store.rename_queue(control._open(None)[1], queue_id, "quick", actor="test")
    renamed = env.sync()[queue_id]
    assert renamed is not None
    assert renamed["name"] == "quick"
    assert list(renamed["old_names"]) == ["fast"]

    control.set_queue(None, queue_id, priority="high", max_running=3)
    changed = env.sync()
    data = changed[queue_id]
    assert data is not None
    assert (data["priority"], data["max_running"], data["share_pct"]) == ("high", 3, 100.0)

    pauses.pause(None, PauseScope("queue", queue_id))
    paused = env.sync()
    assert set(paused) == {queue_id}
    now_paused = paused[queue_id]
    assert now_paused is not None
    assert now_paused["paused"] is True
    assert env.sync() == {}

    control.delete_queue(None, queue_id)
    deleted = env.sync()[queue_id]
    assert deleted is not None
    assert deleted["deleted_at"] is not None
    assert deleted["share_pct"] == 0.0

    control.restore_queue(None, queue_id)
    restored = env.sync()[queue_id]
    assert restored is not None
    assert restored["deleted_at"] is None

    control.delete_queue(None, queue_id)
    assert env.sync()[queue_id] is not None
    over = (datetime.now(UTC) - timedelta(days=8)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    with sqlite3.connect(env.store.path) as db:
        db.execute("UPDATE queues SET deleted_at = ? WHERE id = ?", (over, queue_id))
    assert env.sync() == {queue_id: None}  # restore time over: removed
    assert env.sync() == {}


def test_counts_projects_and_the_share_inside_one_priority(env: Env) -> None:
    fast = control_queue("fast", weight=3).queue.id
    control_queue("top", priority="high", weight=5)
    control.assign(None, fast, projects=["web"])
    env.ticket("web", state=ItemState.READY)
    env.ticket("web", state=ItemState.HELD)

    records = env.records()
    # Normal: default 1, gpu 1, fast 3; high: top alone. The planner shares inside a priority.
    assert records[fast]["share_pct"] == 60.0
    assert records[env.route_id("gpu")]["share_pct"] == 20.0
    assert next(r for r in records.values() if r["name"] == "top")["share_pct"] == 100.0
    assert (records[fast]["ready"], records[fast]["held"], records[fast]["running"]) == (1, 1, 0)
    assert records[fast]["projects"] == ["web"]
    assert records[fast]["changed_by"].startswith("cli:")
    assert control.list_queues().queues[0].share_pct in {20.0, 60.0, 100.0}


def test_an_unchanged_queue_with_a_float_share_sends_nothing(env: Env) -> None:
    control_queue("third", weight=1)
    control_queue("fourth", weight=4)
    env.sync()
    shares = [r["share_pct"] for r in env.records().values()]
    assert any(s != int(s) for s in shares)  # 100/7 and the like
    assert env.sync() == {}
    assert env.sync() == {}


def test_a_field_left_out_of_the_allow_list_does_not_leave(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    pauses.pause(None, PauseScope("queue", env.route_id("gpu")))
    listed = dict(allowlist.KIND_FIELDS["tqueue"])
    assert env.records()[env.route_id("gpu")]["paused"] is True
    del listed["paused"]
    del listed["changed_by"]
    monkeypatch.setitem(allowlist.KIND_FIELDS, "tqueue", listed)

    record = env.records()[env.route_id("gpu")]
    assert record["paused"] is False
    assert record["changed_by"] is None


def test_every_field_of_the_new_records_is_listed() -> None:
    from torca.contracts.cloud.kinds.tqueue import TicketQueueData

    assert set(allowlist.KIND_FIELDS["tqueue"]) == set(TicketQueueData.model_fields)
    assert set(allowlist.KIND_FIELDS["tqueue"].values()) == {"state"}
    for field in ("queue", "band", "priority_set_by", "priority_set_at"):
        assert allowlist.KIND_FIELDS["ticket"][field] == "state"
    assert allowlist.KIND_FIELDS["project"]["queue"] == "state"


def test_prefect_down_keeps_the_last_queue_records(env: Env) -> None:
    from torca.cloud.collect._common import SourceUnavailable

    env.prefect.unavailable = True
    with pytest.raises(SourceUnavailable):
        env.records()


# ticket and project ------------------------------------------------------------------------------


def test_the_queue_of_a_ticket_for_each_of_the_four_ways(env: Env) -> None:
    fast = control_queue("fast").queue.id
    slow = control_queue("slow").queue.id
    control.assign(None, slow, projects=["web"])
    moved = env.ticket("api")
    control.assign(None, fast, tickets=[moved])
    by_project = env.ticket("web")
    by_route = env.ticket("ml")
    by_default = env.ticket("api")

    tickets = env.tickets()
    assert tickets[moved]["queue"] == fast  # a person moved it
    assert tickets[by_project]["queue"] == slow  # its project's stored queue
    assert tickets[by_route]["queue"] == env.route_id("gpu")  # the queue of its route
    assert tickets[by_default]["queue"] == env.default_id()  # the default queue
    for ticket_id, data in tickets.items():
        ticket = env.store.get_ticket(ticket_id)
        assert ticket is not None
        assert data["queue"] == queue_store.queue_of_ticket(env.store, ticket, load_config()).id

    projects = {r.record_key(): r.model_dump() for r in ProjectCollector().collect(env.ctx)}
    assert projects["web"]["queue"] == slow
    assert projects["ml"]["queue"] == env.route_id("gpu")
    assert projects["api"]["queue"] == env.default_id()


def test_band_with_and_without_urgent_priority(env: Env) -> None:
    ids = {p: env.ticket(priority=p) for p in (10, 50, 75, 95, 100)}
    bands = {p: env.tickets()[i]["band"] for p, i in ids.items()}
    assert bands == {10: "low", 50: "normal", 75: "high", 95: "high", 100: "urgent"}

    env.write(CONFIG + "\n[intake]\nurgent_priority = 90\n")
    bands = {p: env.tickets()[i]["band"] for p, i in ids.items()}
    assert bands == {10: "low", 50: "normal", 75: "high", 95: "urgent", 100: "urgent"}


def test_who_set_the_priority_is_sent(env: Env) -> None:
    from torca.control import tickets

    ticket_id = env.ticket(state=ItemState.READY)
    tickets.set_priority(None, ticket_id, "high", by="cloud:mem_1")
    data = env.tickets()[ticket_id]
    assert data["priority_set_by"] == "cloud:mem_1"
    assert data["priority_set_at"] is not None


def test_a_store_without_queues_sends_no_queue(tmp_path: Path, env: Env) -> None:
    with sqlite3.connect(env.store.path) as db:
        db.execute("DELETE FROM queues")
    ticket_id = env.ticket()
    assert env.tickets()[ticket_id]["queue"] is None
    assert env.records() == {}


def test_a_thousand_tickets_read_the_store_a_few_times(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = env.ticket("api"), env.ticket("web")
    with env.store.transaction() as db:
        columns = ", ".join(
            r["name"] for r in db.execute("PRAGMA table_info(tickets)") if r["name"] != "id"
        )
        for i in range(998):
            db.execute(
                f"INSERT INTO tickets ({columns}) SELECT {columns} FROM tickets WHERE id = ?",  # noqa: S608
                (first if i % 2 else second,),
            )
    reads = 0
    real_read = Store.read

    def counted(self: Store) -> Any:
        nonlocal reads
        reads += 1
        return real_read(self)

    monkeypatch.setattr(Store, "read", counted)
    assert len(env.tickets()) == 1000
    assert reads < 12
    reads = 0
    assert env.records()
    assert reads < 12
