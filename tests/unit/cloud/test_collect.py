"""The collectors of the push-only connector (R3-ONE-COLLECT)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from torca_testing.fake_prefect_io import FakePrefectIO

from torca.cloud import allowlist
from torca.cloud.collect import _event_tail
from torca.cloud.collect import run as run_mod
from torca.cloud.collect._common import SourceUnavailable, collect_all
from torca.cloud.collect.events import event_row, event_rows
from torca.cloud.collect.run import RunCollector
from torca.cloud.collect.ticket_text import TicketTextCollector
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
    # The merger's four kinds stay in the published contract as optional; nothing collects them.
    removed = {"merge_lane", "merge_entry", "merge_run", "merge_cause"}
    assert set(collectors()) == set(all_kinds()) - {"queue", "result", "notice", "sample"} - removed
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
    pauses.pause("{}".format(home / "config" / "torca.toml"), _scope("repo:api"))
    ensure_route_queues(store, load_config(str(home / "config" / "torca.toml")))

    result = collect_all(ctx(home, "tickets", "config"))

    assert not result.unavailable
    assert kinds_of(result.records) == {
        "host",
        "project",
        "repo",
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
        "name": "api", "repo": None, "publisher": None, "base_branch": None, "weight": None,
        "limits": None, "queue": None, "max_running": None, "running": 0, "ready": 0,
        "held": 0, "set_by": None, "set_at": None, "digest": None,
    }  # fmt: skip
    assert full.model_dump()["repo"] == "https://example.org/acme/api.git"


def _stored_before(project: str, **values: Any) -> None:
    """A weight or limit a person stored with an older version: kept, and still sent."""
    from torca import project_store, queue_store
    from torca.config.load import load_config

    store, config = Store.in_data_dir(), load_config(None)
    queue_store.ensure_route_queues(store, config)
    project_store.set_project(store, config, project, **values)


def test_project_keeps_its_fields_with_the_share_and_limit_not_set(
    home: Path, prefect: FakePrefectIO
) -> None:
    """A weight or limit stored before this version stays in the store, and is not sent."""
    _stored_before("api", weight=4, max_running=None, actor="cli:octo@workstation")
    Store.in_data_dir().add_ticket(project="api", title="t", created_by="cli:me")
    (record,) = [r for r in collect_all(ctx(home)).records if r.KIND == "project"]
    data = record.model_dump()
    assert (data["weight"], data["max_running"], data["ready"]) == (None, None, 1)
    assert (data["set_by"], data["set_at"], data["digest"]) == (None, None, None)
    assert data["queue"] is not None
    assert "octo" not in record.model_dump_json()
    assert "workstation" not in record.model_dump_json()


def test_repo_record_needs_config_for_its_details(home: Path, prefect: FakePrefectIO) -> None:
    Store.in_data_dir().add_ticket(project="api", title="t", created_by="cli:me")
    (bare,) = [r for r in collect_all(ctx(home)).records if r.KIND == "repo"]
    (full,) = [r for r in collect_all(ctx(home, "config")).records if r.KIND == "repo"]
    assert bare.model_dump() == {
        "name": "api", "address": None, "route": None, "base_branch": None, "publisher": None,
        "publisher_type": None, "running": 0, "ready": 1, "held": 0,
    }  # fmt: skip
    assert full.model_dump()["address"] == "https://example.org/acme/api.git"
    assert full.model_dump()["publisher_type"]
    assert full.model_dump()["base_branch"] == "main"


def test_repo_address_has_no_credentials() -> None:
    from torca.cloud.collect.repo import public_address

    assert public_address("https://user:tok3n@example.org/acme/api.git") == (
        "https://example.org/acme/api.git"
    )
    assert public_address("https://example.org/acme/api.git") == "https://example.org/acme/api.git"
    assert public_address("git@example.org:acme/api.git") == "git@example.org:acme/api.git"
    assert public_address("ssh://git:tok3n@example.org:22/acme/api.git") == (
        "ssh://example.org:22/acme/api.git"
    )
    assert public_address("octo@example.org:acme/api.git") == "example.org:acme/api.git"
    assert public_address("https://example.org/a/b.git?token=tok3n#x") == (
        "https://example.org/a/b.git"
    )


@pytest.mark.parametrize(
    "address",
    [
        "/srv/git/api.git", "./api.git", "../api", "~/api.git", "api", "C:/src/api", "C:\\src\\api",
        "file:///home/me/api.git", "FILE:///home/me/api.git", "file://worker-1/share/api.git",
    ],
)  # fmt: skip
def test_a_local_repository_path_is_not_sent(address: str) -> None:
    from torca.cloud.collect.repo import public_address

    assert public_address(address) is None


def test_ticket_and_run_name_their_repo_and_where_the_base_came_from(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    ticket, _ = store.add_ticket(project="api", title="Do it", created_by="cli:x", body="Why")
    store.append_event(
        FINISHED_EVENT,
        job_key="torca:inst01:tickets:1:r1",
        ticket_id=ticket.id,
        data={"outcome": "success", "project": "api", "verify_ran": False},
    )
    ensure_route_queues(store, load_config(str(home / "config" / "torca.toml")))
    records = collect_all(ctx(home)).records
    (t,) = [r.model_dump() for r in records if r.KIND == "ticket"]
    assert (t["repo"], t["project"], t["base_source"]) == ("api", "api", "project")
    runs = [r.model_dump() for r in records if r.KIND == "run"]
    assert [r["repo"] for r in runs] == ["api"]


def test_no_new_record_carries_a_credential_or_a_local_path(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    store.add_ticket(project="api", title="t", created_by="cli:me")
    config = home / "config" / "torca.toml"
    publisher = load_config(str(config)).projects["api"].publisher
    with config.open("a") as file:
        for name, address in (
            ("local", f"{home}/git/x.git"),
            ("url", f"file://{home}/y.git"),
        ):
            table = "projects" if "[projects." in config.read_text() else "repos"
            file.write(f'\n[{table}.{name}]\nrepo = "{address}"\npublisher = "{publisher}"\n')
            file.flush()
    ensure_route_queues(store, load_config(str(config)))
    records = collect_all(ctx(home, "state", "config", "tickets")).records
    assert {r.model_dump()["name"] for r in records if r.KIND == "repo"} == {
        "api",
        "local",
        "url",
    }
    text = " ".join(
        r.model_dump_json()
        for r in records
        if r.KIND in {"repo", "project", "ticket", "run", "tqueue"}
    )
    for forbidden in (str(home), "tok3n", "password", "@"):
        assert forbidden not in text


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


def test_a_finished_run_says_its_cause_but_not_the_paths() -> None:
    data = {"outcome": "failed", "cause": "merge_conflict", "cause_paths": ["src/private.py"]}
    row = event_row(_event("job.finished", **data), {"state", "tickets"})
    assert row.data == {"outcome": "failed", "cause": "merge_conflict"}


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
    assert kinds_of(result.records) == {"ticket", "ticket_text", "project", "repo", "quota"}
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
        (
            "push_to",
            {"ticket": "7", "branch": "secret-plan"},
            "waits for ticket 7, which pushes onto secret-plan",
            "waits for ticket 7",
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
        {"scope": "repo:api", "reason": PauseReason.MANUAL, "since": NOW, "set_by": "cli:x"}
    )
    prefect.update_pauses(lambda e: e.model_copy(update={"pauses": [pause]}))
    third = a_pass(10)
    assert third.model_dump()["waiting_reason"] == "paused: repo:api until resumed"
    assert third.to_record(NOW).rev != first.to_record(NOW).rev


# -------------------------------------------------- reading only new events (PERF-CONNECTOR-EVENTS)


def _both(c: Ctx) -> list[KindData]:
    return [*RunCollector().collect(c), *TicketTextCollector().collect(c)]


class _Counting:
    """Counts the event rows the store hands out."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.rows = 0
        real = Store.events_after

        def events_after(store: Store, after_id: int, limit: int) -> list[Event]:
            got = real(store, after_id, limit)
            self.rows += len(got)
            return got

        def list_events(store: Store, ticket_id: int | None = None) -> list[Event]:
            raise AssertionError("collectors read events in pages")

        monkeypatch.setattr(Store, "events_after", events_after)
        monkeypatch.setattr(Store, "list_events", list_events)


_EVENT = st.tuples(
    st.sampled_from(["job.submitted", FINISHED_EVENT, "job.other"]),
    st.integers(1, 4),  # job / ticket
    st.sampled_from([None, "s1", "s2", ""]),  # summary
    st.booleans(),  # with a flow run id
)


def _append(store: Store, events: list[tuple[str, int, str | None, bool]]) -> None:
    for kind, n, summary, with_run in events:
        data: dict[str, object] = {"outcome": "success"}
        if summary is not None:
            data["summary_md"] = summary
        if with_run:
            data["flow_run_id"] = f"flow-{n}-{summary}"
        store.append_event(kind, job_key=f"torca:inst01:tickets:{n}:r1", ticket_id=n, data=data)


@settings(
    max_examples=15, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(chunks=st.lists(st.lists(_EVENT, max_size=8), min_size=1, max_size=4))
def test_a_long_lived_collector_gives_what_a_new_one_gives(
    home: Path,
    prefect: FakePrefectIO,
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    chunks: list[list[tuple[str, int, str | None, bool]]],
) -> None:
    monkeypatch.setattr(_event_tail, "PAGE", 3)
    monkeypatch.setattr(run_mod, "MAX_FINISHED", 3)
    monkeypatch.setattr(run_mod, "MAX_PENDING", 2)
    for n in range(1, 5):
        if store.get_ticket(n) is None:
            store.add_ticket(project="api", title=f"t{n}", created_by="cli:x", body="b")
    c = ctx(home, "tickets")
    run, text = RunCollector(), TicketTextCollector()
    for chunk in chunks:
        _append(store, chunk)
        assert [*run.collect(c), *text.collect(c)] == _both(c)


def test_a_second_pass_reads_no_old_events(
    home: Path, prefect: FakePrefectIO, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_event_tail, "PAGE", 4)
    _append(store, [(FINISHED_EVENT, 1, "s", True)] * 10)
    counting = _Counting(monkeypatch)
    c = ctx(home, "tickets")
    run, text = RunCollector(), TicketTextCollector()
    first = [*run.collect(c), *text.collect(c)]
    assert counting.rows == 2 * 10
    counting.rows = 0
    assert [*run.collect(c), *text.collect(c)] == first
    assert counting.rows == 2, "each reads back only the last event it saw, to check it"
    _append(store, [(FINISHED_EVENT, 2, "new", True)] * 5)
    counting.rows = 0
    run.collect(c)
    assert counting.rows == 1 + 5


def test_a_new_epoch_or_no_tickets_share_reads_from_zero(
    home: Path, prefect: FakePrefectIO, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _append(store, [(FINISHED_EVENT, 1, "s", True)] * 3)
    counting = _Counting(monkeypatch)
    c = ctx(home, "tickets")
    text = TicketTextCollector()
    list(text.collect(c))
    assert text._summaries
    assert list(text.collect(ctx(home))) == []
    assert (text._summaries, text._kept) == ({}, {}), "not shared: nothing kept"
    counting.rows = 0
    list(text.collect(c))
    assert counting.rows == 3
    c.epoch = "e2"
    counting.rows = 0
    list(text.collect(c))
    assert counting.rows == 3


def _backup(store: Store, to: Path) -> None:
    import sqlite3

    with sqlite3.connect(store.path) as src, sqlite3.connect(to) as dst:
        src.backup(dst)


def _restore(store: Store, frm: Path) -> None:
    import sqlite3

    with sqlite3.connect(frm) as src, sqlite3.connect(store.path) as dst:
        src.backup(dst)


@pytest.mark.parametrize("same_count", [False, True])
def test_a_restored_store_gives_its_own_records(
    home: Path, prefect: FakePrefectIO, store: Store, same_count: bool
) -> None:
    for n in (1, 2):
        store.add_ticket(project="api", title=f"t{n}", created_by="cli:x", body="b")
    _append(store, [(FINISHED_EVENT, 1, "before", True)])
    saved = home / "saved.db"
    _backup(store, saved)
    _append(store, [("job.submitted", 2, None, True), (FINISHED_EVENT, 2, "lost", False)])
    c = ctx(home, "tickets")
    run, text = RunCollector(), TicketTextCollector()
    gone = [*run.collect(c), *text.collect(c)]
    assert "torca:inst01:tickets:2:r1" in {r.record_key() for r in gone if r.KIND == "run"}

    _restore(store, saved)
    if same_count:
        _append(store, [("job.other", 2, None, False), ("job.other", 2, None, False)])
    assert [*run.collect(c), *text.collect(c)] == _both(c)
    keys = {r.record_key() for r in run.collect(c)}
    assert keys == {"torca:inst01:tickets:1:r1"}
    summaries = {r.model_dump()["ticket_id"]: r.model_dump()["summary_md"] for r in text.collect(c)}
    assert summaries[2] is None


def test_more_finished_runs_than_kept_and_a_run_finished_in_a_later_pass(
    home: Path, prefect: FakePrefectIO, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_mod, "MAX_FINISHED", 3)
    monkeypatch.setattr(_event_tail, "PAGE", 2)
    c = ctx(home)
    run = RunCollector()
    key = "torca:inst01:tickets:9:r1"
    store.append_event("job.submitted", job_key=key, ticket_id=9, data={"flow_run_id": "flow-9"})
    assert list(run.collect(c)) == []
    _append(store, [(FINISHED_EVENT, n, None, False) for n in range(1, 6)])
    assert len(list(run.collect(c))) == 3
    store.append_event(FINISHED_EVENT, job_key=key, ticket_id=9, data={"outcome": "success"})
    runs = {r.record_key(): r.model_dump() for r in run.collect(c)}
    assert len(runs) == 3
    assert runs[key]["run_id"] == "flow-9", "submitted in an earlier pass"
    assert set(runs) == {key, "torca:inst01:tickets:4:r1", "torca:inst01:tickets:5:r1"}
    assert len(run._seen.finished) == 3
    assert set(run._seen.run_ids) <= {r for r in runs}
    assert list(run.collect(c)) == list(RunCollector().collect(c))


def test_a_pass_that_fails_part_way_loses_no_event(
    home: Path, prefect: FakePrefectIO, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_event_tail, "PAGE", 2)
    _append(store, [(FINISHED_EVENT, n, None, False) for n in range(1, 6)])
    c = ctx(home)
    run = RunCollector()
    real = Store.events_after
    calls = [0]

    def flaky(s: Store, after_id: int, limit: int) -> list[Event]:
        calls[0] += 1
        if calls[0] == 2:
            raise OSError("disk")
        return real(s, after_id, limit)

    monkeypatch.setattr(Store, "events_after", flaky)
    with pytest.raises(OSError, match="disk"):
        run.collect(c)
    assert list(run.collect(c)) == list(RunCollector().collect(c))
    assert len(list(run.collect(c))) == 5
