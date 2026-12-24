"""The collectors of the push-only connector (R3-ONE-COLLECT)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca.cloud import allowlist
from torca.cloud.collect._common import SourceUnavailable, collect_all
from torca.cloud.collect.events import event_row, event_rows
from torca.cloud.registry import Collector, collectors
from torca.config.load import load_config
from torca.contracts.cloud.base import EventRow, KindData
from torca.contracts.cloud.kinds import all_kinds, parse_record
from torca.contracts.hostreport import GuardStatus, HostReport, RunnerStatus, RunningJob, SlotInfo
from torca.control import pauses
from torca.core.report import FINISHED_EVENT
from torca.model import ItemState, JobPhase
from torca.prefect_io import JOB_DEPLOYMENT, StateType
from torca.queue_store import ensure_route_queues
from torca.store import Event, Store, TicketEvent
from torca.testing.fake_prefect_io import FakePrefectIO

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
GITHUB_TOKEN = "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"
API_KEY = "sk-ant-" + "api03-planted0123456789abcdef"
SECRET_BOX = {GITHUB_TOKEN, API_KEY}

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"
"""


class Ctx:
    """A connector context (:class:`torca.cloud.registry.Context`) for tests."""

    def __init__(self, config_path: str, shared: set[str]) -> None:
        self.config_path: str | None = config_path
        self.installation = "inst01"
        self.epoch = "e1"
        self.shared = frozenset({"state", *shared})
        self.accepted = frozenset({"share"})

    def now(self) -> datetime:
        return NOW


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG", str(folder / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return tmp_path


@pytest.fixture
def prefect(home: Path, monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    monkeypatch.setattr(pauses, "connect", lambda _config: fake)
    return fake


@pytest.fixture
def store(home: Path) -> Store:
    return Store.in_data_dir(str(home / "data"))


def ctx(home: Path, *shared: str) -> Ctx:
    return Ctx(str(home / "config" / "torca.toml"), set(shared))


def report(host: str = "host-a", **changes: object) -> HostReport:
    base = HostReport(
        host=host,
        ts=NOW - timedelta(seconds=5),
        accepting=True,
        slots=SlotInfo(limit=2, used=0),
        runners={"claude": RunnerStatus(type="fake", available=True, authenticated=True)},
    )
    return base.model_copy(update=changes)


def kinds_of(records: list[KindData]) -> set[str]:
    return {r.KIND for r in records}


# ---------------------------------------------------------------------------------- the registry


def test_every_kind_has_a_collector() -> None:
    assert set(collectors()) == set(all_kinds()) - {"queue", "result", "notice", "sample"}
    assert {"host", "project", "ticket", "ticket_text", "run", "pause", "budget", "quota"} <= set(
        collectors()
    )
    for kind, cls in collectors().items():
        assert issubclass(cls, Collector)
        assert kind == cls.KIND
        assert kind in allowlist.KIND_FIELDS, f"{kind} has no allow-list"


def test_allowlist_names_only_real_fields() -> None:
    for kind, fields in allowlist.KIND_FIELDS.items():
        assert set(fields) <= set(all_kinds()[kind].model_fields), kind
        assert set(fields) == set(all_kinds()[kind].model_fields), f"{kind}: a field is unlisted"


def test_every_record_validates_against_the_protocol(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    ticket, _ = store.add_ticket(project="api", title="Do it", created_by="cli:x", body="Why")
    store.append_event(
        FINISHED_EVENT,
        job_key="torca:inst01:tickets:1:r1",
        ticket_id=ticket.id,
        data={"outcome": "success", "host": "host-a", "verify_ran": True, "verify_passed": True},
    )
    store.upsert_quota_windows("claude", [("five_hour", 0.5, NOW + timedelta(hours=1))], NOW)
    prefect.publish_host_report(report())
    pauses.pause("{}".format(home / "config" / "torca.toml"), _scope("project:api"))
    ensure_route_queues(store, load_config(str(home / "config" / "torca.toml")))

    result = collect_all(ctx(home, "tickets", "config"))

    assert not result.unavailable
    assert kinds_of(result.records) == {
        "host",
        "project",
        "tqueue",
        "ticket",
        "ticket_text",
        "run",
        "pause",
        "quota",
    }
    for data in result.records:
        record = data.to_record(NOW)
        parsed = parse_record(record)
        assert parsed == data
        assert record.key == data.record_key()
    [pause] = [d for d in result.records if d.KIND == "pause"]
    [held] = prefect.read_pauses().pauses
    assert pause.model_dump(mode="json")["changed_at"] == held.mark.isoformat().replace(
        "+00:00", "Z"
    )


def _scope(text: str):
    from torca.model import PauseScope

    return PauseScope.parse(text)


# ---------------------------------------------------------------------------------------- shares


def test_texts_absent_when_not_shared(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    ticket, _ = store.add_ticket(
        project="api", title="Secret plan", created_by="cli:x", body="the body"
    )
    store.append_event(
        FINISHED_EVENT, job_key="torca:inst01:tickets:1:r1", ticket_id=ticket.id,
        data={"outcome": "success", "summary_md": "agent summary", "branch": "torca/1"},
    )  # fmt: skip

    hidden = collect_all(ctx(home))
    shown = collect_all(ctx(home, "tickets"))

    assert "ticket_text" not in kinds_of(hidden.records)
    dumped = " ".join(r.model_dump_json() for r in hidden.records)
    for hidden_text in ("Secret plan", "the body", "agent summary", "torca/1"):
        assert hidden_text not in dumped
    (plain,) = [r for r in hidden.records if r.KIND == "ticket"]
    assert plain.model_dump()["title"] is None
    assert plain.model_dump()["digest"]
    (text,) = [r for r in shown.records if r.KIND == "ticket_text"]
    assert (text.model_dump()["body"], text.model_dump()["summary_md"]) == (
        "the body",
        "agent summary",
    )
    (full,) = [r for r in shown.records if r.KIND == "ticket"]
    assert full.model_dump()["title"] == "Secret plan"
    assert full.model_dump()["digest"] == text.model_dump()["digest"]


def test_unchanged_texts_are_not_redacted_again(
    home: Path, prefect: FakePrefectIO, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.cloud.collect import ticket_text

    one, _ = store.add_ticket(project="api", title="One", created_by="cli:x", body="first")
    two, _ = store.add_ticket(project="api", title="Two", created_by="cli:x", body="second")
    redacted: list[int] = []

    def restrict(data: Any, shared: Any) -> Any:
        redacted.append(data.ticket_id)
        return allowlist.restrict(data, shared)

    monkeypatch.setattr(ticket_text, "restrict", restrict)
    collector = ticket_text.TicketTextCollector()
    before = list(collector.collect(ctx(home, "tickets")))
    assert redacted == [one.id, two.id]
    assert list(collector.collect(ctx(home, "tickets"))) == before
    assert redacted == [one.id, two.id], "nothing changed: nothing is redacted"

    store.append_event(
        FINISHED_EVENT, job_key="k", ticket_id=two.id, data={"summary_md": "agent summary"}
    )
    after = {r.model_dump()["ticket_id"]: r for r in collector.collect(ctx(home, "tickets"))}
    assert redacted == [one.id, two.id, two.id], "only the ticket with a new summary"
    assert after[two.id].model_dump()["summary_md"] == "agent summary"
    assert after[one.id] == before[0]
    assert list(collector.collect(ctx(home))) == [], "not shared: nothing, kept or not"


def test_a_secret_registered_later_is_redacted_in_kept_texts(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    from torca.cloud.collect.ticket_text import TicketTextCollector
    from torca.redact import get_redactor

    planted = "planted-value-0123456789"
    store.add_ticket(project="api", title="t", created_by="cli:x", body=f"use {planted} here")
    collector = TicketTextCollector()
    (first,) = collector.collect(ctx(home, "tickets"))
    assert planted in first.model_dump()["body"]
    get_redactor().register(planted)
    (second,) = collector.collect(ctx(home, "tickets"))
    assert planted not in second.model_dump()["body"]


def test_project_details_need_config(home: Path, prefect: FakePrefectIO) -> None:
    (bare,) = [r for r in collect_all(ctx(home)).records if r.KIND == "project"]
    (full,) = [r for r in collect_all(ctx(home, "config")).records if r.KIND == "project"]
    assert bare.model_dump() == {
        "name": "api", "repo": None, "publisher": None, "base_branch": None, "weight": 1,
        "limits": None, "queue": None, "max_running": None, "running": 0, "ready": 0,
        "held": 0, "set_by": None, "set_at": None, "digest": bare.model_dump()["digest"],
    }  # fmt: skip
    assert len(bare.model_dump()["digest"]) == 64
    assert full.model_dump()["repo"] == "https://example.org/acme/api.git"


def test_project_sends_the_values_in_effect(home: Path, prefect: FakePrefectIO) -> None:
    from torca.control import projects

    projects.set_project(None, "api", weight=4, max_running=None, actor="cloud:mem_1")
    Store.in_data_dir().add_ticket(project="api", title="t", created_by="cli:me")
    (record,) = [r for r in collect_all(ctx(home)).records if r.KIND == "project"]
    data = record.model_dump()
    assert (data["weight"], data["max_running"], data["ready"]) == (4, None, 1)
    assert data["set_by"] == "cloud:mem_1"
    assert data["set_at"] is not None
    assert data["queue"] is not None


def test_project_never_sends_the_local_user_or_host(home: Path, prefect: FakePrefectIO) -> None:
    from torca.control import projects

    projects.set_project(None, "api", weight=4, actor="cli:octo@workstation")
    (record,) = [r for r in collect_all(ctx(home)).records if r.KIND == "project"]
    assert record.model_dump()["set_by"] == "cli"
    assert "octo" not in record.model_dump_json()
    assert "workstation" not in record.model_dump_json()


# ---------------------------------------------------------------------------------------- events


def _event(type_: str, **data: object) -> Event:
    return Event(
        id=7, ts=NOW, type=type_, job_key="torca:inst01:tickets:1:r1", ticket_id=1,
        dedup_key="secret-dedup", data=data,
    )  # fmt: skip


def test_unknown_event_is_reduced() -> None:
    row = event_row(
        _event("brand.new.thing", note="private", url="https://x.example"), {"state", "tickets"}
    )
    assert row.model_dump(mode="json", exclude_none=True) == {
        "table": "events", "id": 7, "time": "2026-12-17T12:00:00Z", "type": "brand.new.thing",
        "ticket_id": 1, "job_key": "torca:inst01:tickets:1:r1", "data": {},
    }  # fmt: skip


def test_known_event_keeps_only_allowed_fields() -> None:
    event = _event(
        FINISHED_EVENT, outcome="success", branch="torca/1", summary_md="done", claim_id="c-9",
        commit="abc",
    )  # fmt: skip
    assert event_row(event, {"state"}).data == {"outcome": "success"}
    assert event_row(event, {"state", "tickets"}).data == {
        "outcome": "success", "branch": "torca/1", "summary_md": "done",
    }  # fmt: skip


def test_ticket_event_text_needs_tickets() -> None:
    comment = TicketEvent(
        id=3, ticket_id=1, ts=NOW, kind="comment", body="a private remark", dedup_key="k", data={}
    )
    assert event_row(comment, {"state"}).data == {}
    assert event_row(comment, {"state", "tickets"}).data == {"body": "a private remark"}
    assert event_row(comment, {"state"}).table == "ticket_events"


def test_event_rows_validate() -> None:
    rows = event_rows([_event("watch.auth_failed", subject="host-a/claude", since="t")], {"state"})
    assert all(isinstance(r, EventRow) for r in rows)
    assert rows[0].data == {"subject": "host-a/claude", "since": "t"}


# ----------------------------------------------------------------------------------- the pool


def test_idle_pool_sends_no_records(
    home: Path, monkeypatch: pytest.MonkeyPatch, prefect: FakePrefectIO
) -> None:
    (home / "config" / "torca.toml").write_text(
        CONFIG.replace(
            '[projects.api]\nrepo = "https://example.org/acme/api.git"\npublisher = "github"',
            "",
        ),
        encoding="utf-8",
    )  # no project, no host, no ticket, no pause, no run

    result = collect_all(ctx(home, "tickets", "config"))

    assert result.records == []
    assert result.unavailable == {}


def test_host_and_run_phase(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    prefect.publish_host_report(
        report(
            running=[RunningJob(job_key="torca:inst01:tickets:1:r1", phase=JobPhase.AGENT_RUNNING)]
        )
    )
    first = report().model_copy(
        update={"host": "host-b", "version": "1.2", "capabilities": ["b", "a"]}
    )
    prefect.publish_host_report(first)

    hosts = [r for r in collect_all(ctx(home)).records if r.KIND == "host"]

    assert [h.record_key() for h in hosts] == ["host-a", "host-b"]
    data = hosts[1].model_dump()
    assert data["version"] == "1.2"
    assert data["capabilities"] == ["a", "b"]
    assert data["report_at"] == NOW - timedelta(seconds=5)  # a time, so it is stable


def test_host_load_facts_are_sent(home: Path, prefect: FakePrefectIO) -> None:
    # LOAD-SHOW: torca.cloud/1 receivers ignore fields they do not know, so they go out as they are.
    prefect.publish_host_report(
        report(
            slots=SlotInfo(limit=3, used=1, max=8),
            cpu_pct=72.5,
            mem_pct=40.0,
            busy=True,
            busy_reason="CPU 72 %",
        )
    )
    prefect.publish_host_report(report("host-old"))
    hosts = [r for r in collect_all(ctx(home)).records if r.KIND == "host"]
    new, old = (h.to_record(NOW).data for h in hosts)
    assert {k: new[k] for k in ("slots_limit", "slots_max", "cpu_pct", "mem_pct", "busy")} == {
        "slots_limit": 3,
        "slots_max": 8,
        "cpu_pct": 72.5,
        "mem_pct": 40.0,
        "busy": True,
    }
    assert new["busy_reason"] == "CPU 72 %"
    assert [old[k] for k in ("slots_max", "cpu_pct", "mem_pct", "busy", "busy_reason")] == [
        None
    ] * 5


def test_host_records_are_stable_between_syncs(home: Path, prefect: FakePrefectIO) -> None:
    prefect.publish_host_report(report())
    a = [r.to_record(NOW) for r in collect_all(ctx(home)).records]
    b = [r.to_record(NOW + timedelta(minutes=5)) for r in collect_all(ctx(home)).records]
    assert [x.rev for x in a] == [x.rev for x in b]


# ---------------------------------------------------------------------------------- prefect down


def test_prefect_down_still_sends_tickets(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    store.add_ticket(project="api", title="Still here", created_by="cli:x")
    store.upsert_quota_windows("claude", [("five_hour", 0.9, NOW + timedelta(hours=1))], NOW)
    prefect.unavailable = True

    result = collect_all(ctx(home, "tickets", "config"))

    assert {"ticket", "ticket_text", "project", "quota", "budget"} <= kinds_of(result.records) | {
        "budget"
    }
    assert kinds_of(result.records) == {"ticket", "ticket_text", "project", "quota"}
    assert set(result.unavailable) == {"host", "pause", "run"}
    assert all("prefect" in reason for reason in result.unavailable.values())
    quota = next(r for r in result.records if r.KIND == "quota")
    assert quota.model_dump()["status"] == "near"
    assert quota.model_dump()["used_pct"] == 90.0


def test_an_unreadable_source_is_not_an_empty_one(home: Path, prefect: FakePrefectIO) -> None:
    prefect.unavailable = True
    with pytest.raises(SourceUnavailable):
        collectors()["host"]().collect(ctx(home))


# ---------------------------------------------------------------------------------- the secrets


def test_planted_secrets_are_redacted(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    ticket, _ = store.add_ticket(
        project="api", title=f"Fix login {GITHUB_TOKEN}", created_by=f"cli:{API_KEY}",
        body=f"token {GITHUB_TOKEN} and Bearer abcdefghijklmnop1234",
    )  # fmt: skip
    store.add_ticket_event(ticket.id, "comment", body=f"my key is {API_KEY}", dedup_key="c1")
    store.append_event(
        FINISHED_EVENT, job_key="torca:inst01:tickets:1:r1", ticket_id=ticket.id,
        data={
            "outcome": "success",
            "summary_md": f"printed {API_KEY}",
            "branch": f"b/{GITHUB_TOKEN}",
        },
    )  # fmt: skip
    prefect.publish_host_report(
        report(
            guards=[GuardStatus(name="disk", ok=False, detail=f"leaked {GITHUB_TOKEN}")],
            capabilities=[f"cap {API_KEY}"],
        )
    )
    shared = {"tickets", "config"}

    records = collect_all(ctx(home, *shared)).records
    stored: list[Event | TicketEvent] = [*store.list_events(), *store.ticket_events(ticket.id)]
    rows = event_rows(stored, {"state", *shared})
    wire = " ".join(r.to_record(NOW).model_dump_json() for r in records)
    wire += " ".join(r.model_dump_json() for r in rows)

    for secret in SECRET_BOX:
        assert secret not in wire
    assert "[REDACTED]" in wire
    assert "abcdefghijklmnop1234" not in wire
    assert {"host", "ticket", "ticket_text", "run"} <= kinds_of(records)


def test_registered_secret_values_are_redacted(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    from torca.redact import get_redactor

    redactor = get_redactor()
    redactor.register("correct-horse-battery")
    try:
        store.add_ticket(project="api", title="uses correct-horse-battery", created_by="cli:x")
        (ticket,) = [r for r in collect_all(ctx(home, "tickets")).records if r.KIND == "ticket"]
        assert "correct-horse-battery" not in ticket.model_dump_json()
    finally:
        redactor.clear()


def test_ticket_states_are_plain_strings(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    store.add_ticket(project="api", title="t", created_by="cli:x", state=ItemState.HELD)
    (ticket,) = [r for r in collect_all(ctx(home)).records if r.KIND == "ticket"]
    assert ticket.model_dump()["state"] == "held"


def test_finished_runs_come_from_events_and_foreign_ones_are_left_out(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    for key, outcome in (
        ("torca:inst01:tickets:1:r2", "task_failed"),
        ("torca:other:tickets:9:r1", "success"),
    ):
        store.append_event(
            FINISHED_EVENT, job_key=key, ticket_id=1,
            data={"outcome": outcome, "host": "host-a", "cost_usd": 0.5, "verify_ran": False},
        )  # fmt: skip

    runs = [r for r in collect_all(ctx(home)).records if r.KIND == "run"]

    assert [r.record_key() for r in runs] == ["torca:inst01:tickets:1:r2"]
    data = runs[0].model_dump()
    assert (data["state"], data["outcome"], data["run_number"], data["verify"]) == (
        "finished", "task_failed", 2, "skipped",
    )  # fmt: skip


def test_digest_is_keyed_and_covers_redacted_parts(home: Path, store: Store) -> None:
    import dataclasses
    import stat as stat_mod

    from torca.cloud.collect._common import config_of
    from torca.cloud.collect._tickets import DIGEST_KEY_FILE, digest, digest_key

    config = config_of(ctx(home))
    key = digest_key(config)
    assert digest_key(config) == key  # stable across calls
    key_file = home / "data" / DIGEST_KEY_FILE
    assert stat_mod.S_IMODE(key_file.stat().st_mode) == 0o600
    assert key_file.read_text(encoding="utf-8").startswith("torca_dk_")
    from torca.redact import redact

    assert "torca_dk_" not in redact(key_file.read_text(encoding="utf-8"))

    ticket, _ = store.add_ticket(
        project="api",
        title="Rotate",
        created_by="cli:x",
        body="old key sk-ant-api03-AAAAAAAAAAAAAAAAAAAA",
    )
    changed = dataclasses.replace(ticket, body="old key sk-ant-api03-BBBBBBBBBBBBBBBBBBBB")
    # a change inside a part the redactor hides still changes the digest
    assert digest(ticket, key) != digest(changed, key)
    # without the key the digest cannot be recomputed (or used to test guesses)
    assert digest(ticket, key) != digest(ticket, b"\0" * 32)


def test_host_settings_are_sent_and_older_hosts_have_none(
    home: Path, prefect: FakePrefectIO
) -> None:
    from torca.contracts.hostreport import HostSettings

    settings = HostSettings(
        limit=8, slots_mode="auto", busy_above_pct=70, start_step=2, from_file=["limit"]
    )
    prefect.publish_host_report(report("host-new").model_copy(update={"settings": settings}))
    prefect.publish_host_report(report("host-old"))
    hosts = {
        h.record_key(): h.to_record(NOW).data
        for h in collect_all(ctx(home)).records
        if h.KIND == "host"
    }
    assert hosts["host-new"]["settings"]["from_file"] == ["limit"]
    assert hosts["host-new"]["settings"]["busy_above_pct"] == 70
    assert hosts["host-old"]["settings"] is None


def test_runs_carry_their_start_time(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    # RUN-STARTED: a running run has Prefect's start, a finished one the start its result recorded
    # (or, for an event from before that, the flow run's); a run that has not started has none.
    t = [NOW - timedelta(hours=3)]
    prefect.clock = lambda: t[0]
    running_key, old_key, new_key, waiting_key = (
        f"torca:inst01:tickets:{n}:r1" for n in (1, 2, 3, 4)
    )

    def flow(key: str) -> str:
        return prefect._create(
            JOB_DEPLOYMENT,
            parameters={},
            idempotency_key=key,
            name=key,
            tags=["torca", f"torca-key:{key}", "torca-ticket:tickets/1"],
            work_queue_name=None,
            scheduled_time=None,
        ).id

    prefect.deployments.add(JOB_DEPLOYMENT)
    running, old = flow(running_key), flow(old_key)
    flow(waiting_key)
    for run in (running, old):
        prefect.set_run_state(run, StateType.RUNNING)
    prefect.set_run_state(old, StateType.COMPLETED)
    started = t[0]
    for key, run in ((old_key, old),):
        store.append_event("job.submitted", job_key=key, ticket_id=1, data={"flow_run_id": run})
        store.append_event(FINISHED_EVENT, job_key=key, ticket_id=1, data={"outcome": "success"})
    new_start = NOW - timedelta(hours=2)
    store.append_event(
        FINISHED_EVENT, job_key=new_key, ticket_id=1,
        data={"outcome": "success", "started_at": new_start.isoformat()},
    )  # fmt: skip

    runs = {r.record_key(): r for r in collect_all(ctx(home)).records if r.KIND == "run"}

    assert runs[running_key].model_dump()["started_at"] == started
    assert runs[running_key].model_dump()["state"] == "running"
    assert runs[new_key].model_dump()["started_at"] == new_start
    assert runs[old_key].model_dump()["started_at"] == started
    assert runs[waiting_key].model_dump()["started_at"] is None


@pytest.mark.parametrize(
    ("code", "args", "text", "plain"),
    [
        (
            "overlap",
            {"ticket": "7", "path": "src/secret_plan.py"},
            "overlaps ticket 7: src/secret_plan.py",
            "overlaps ticket 7",
        ),
        ("other", {}, "cannot resolve: src/secret_plan.py", "not started"),
        ("made_later", {}, "src/secret_plan.py", "not started"),
        ("cap", {"limit": 2}, "pool at max_running_total 2", "pool at max_running_total 2"),
    ],
)
def test_waiting_reason_without_shared_tickets_has_no_path_or_error(
    home: Path,
    prefect: FakePrefectIO,
    store: Store,
    code: str,
    args: dict[str, Any],
    text: str,
    plain: str,
) -> None:
    ticket, _ = store.add_ticket(project="api", title="t", created_by="cli:x")
    store.replace_wait_reasons({ticket.id: (code, args, text)}, NOW)

    def sent(*shared: str) -> object:
        (record,) = [r for r in collect_all(ctx(home, *shared)).records if r.KIND == "ticket"]
        return record.model_dump()["waiting_reason"]

    assert sent() == plain
    assert sent("tickets") == text


def test_waiting_reason_is_sent_again_only_when_it_changes(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    import tomllib

    from torca.config.schema import TorcaConfig
    from torca.core.intake import IntakeDeps, intake_pass
    from torca.model import Pause, PauseReason
    from torca.queue_store import ensure_route_queues
    from torca.trackers.tickets import TicketsTracker

    store.add_ticket(project="api", title="t", created_by="cli:x")
    config = TorcaConfig.model_validate(tomllib.loads(CONFIG))
    ensure_route_queues(store, config)  # as a Bridge that has started once

    def a_pass(minutes: int) -> KindData:
        deps = IntakeDeps(
            config=config,
            tracker=TicketsTracker(store=store),
            prefect=prefect,
            store=store,
            clock=lambda: NOW + timedelta(minutes=minutes),
        )
        intake_pass(deps)
        (ticket,) = [r for r in collect_all(ctx(home)).records if r.KIND == "ticket"]
        return ticket

    first = a_pass(0)
    assert first.model_dump()["waiting_reason"] == "no host online for route default"
    second = a_pass(5)
    assert second.to_record(NOW).rev == first.to_record(NOW).rev

    pause = Pause.model_validate(
        {"scope": "project:api", "reason": PauseReason.MANUAL, "since": NOW, "set_by": "cli:x"}
    )
    prefect.update_pauses(lambda e: e.model_copy(update={"pauses": [pause]}))
    third = a_pass(10)
    assert third.model_dump()["waiting_reason"] == "paused: project:api until resumed"
    assert third.to_record(NOW).rev != first.to_record(NOW).rev
