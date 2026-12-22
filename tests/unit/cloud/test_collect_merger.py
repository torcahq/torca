"""The merger's record kinds and their collectors (MERGER-CLOUD)."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca import merger_store
from torca.cloud import allowlist
from torca.cloud.collect._common import collect_all
from torca.cloud.collect._merger import Shown
from torca.cloud.collect.events import event_row
from torca.cloud.collect.merge_lane import lane_numbers
from torca.cloud.registry import collectors
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds import all_kinds, parse_record
from torca.contracts.cloud.kinds.merge_cause import MergeCauseData
from torca.contracts.cloud.kinds.merge_entry import MergeEntryData
from torca.contracts.cloud.kinds.merge_lane import MergeLaneData
from torca.contracts.cloud.kinds.merge_run import MergeRunData
from torca.control import merger as control
from torca.merger_model import (
    CauseClosedAs,
    CauseState,
    EntryKind,
    EntryState,
    LaneState,
    MergerEventType,
    RunKind,
    RunState,
)
from torca.merger_store import Cause, Entry, Lane, MergerEvent, Proof, Recent, Run
from torca.store import Store

T0 = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
SHA = "3f9c2e1" + "0" * 33
GITHUB_TOKEN = "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"
HOST = "planted-host-9"
PROOF_HOST = "proof-host-3"
PLANTED = f"{GITHUB_TOKEN} on {HOST}"
MERGER_KINDS = {"merge_lane", "merge_entry", "merge_run", "merge_cause"}

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"
base_branch = "develop"
{merger}
"""
MERGER_ON = "[projects.api.merger]\nenabled = true\n"


class Ctx:
    def __init__(self, config_path: str, shared: set[str], now: datetime) -> None:
        self.config_path: str | None = config_path
        self.installation = "inst01"
        self.epoch = "e1"
        self.shared = frozenset({"state", *shared})
        self.accepted = frozenset({"share"})
        self._now = now

    def now(self) -> datetime:
        return self._now


class Clock:
    def __init__(self) -> None:
        self.at = T0

    def __call__(self) -> datetime:
        return self.at


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG.format(merger=MERGER_ON), encoding="utf-8")
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG", str(folder / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return tmp_path


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(home: Path, clock: Clock) -> Store:
    return Store.in_data_dir(str(home / "data"), clock=clock)


def ctx(home: Path, *shared: str, now: datetime = T0) -> Ctx:
    return Ctx(str(home / "config" / "torca.toml"), set(shared), now)


def merger_records(home: Path, *shared: str, now: datetime = T0) -> list[KindData]:
    ours = {k: v for k, v in collectors().items() if k in MERGER_KINDS}
    result = collect_all(ctx(home, *shared, now=now), kinds=lambda: ours)
    assert not result.unavailable
    return result.records


_n = iter(range(1, 10_000))


def _ev(what: MergerEventType = MergerEventType.SEEN, **data: object) -> MergerEvent:
    return MergerEvent(what, discriminator=str(next(_n)), data=data)  # type: ignore[arg-type]


def _entry(number: int, text: str = "Add CSV export", proof_host: str = PROOF_HOST) -> Entry:
    return Entry(
        project="api",
        pr_number=number,
        pr_url=f"https://github.com/example-org/api/pull/{number}?{text}",
        title=text,
        author=text,
        kind=EntryKind.WORK,
        head_branch=f"torca/{number}-{text}",
        head_sha=SHA,
        base="develop",
        state=EntryState.WAITING,
        first_seen_at=T0,
        reason=text,
        ticket_id=40 + number,
        proof=Proof(
            job_key="torca:inst01:tickets:41:r1",
            commit=SHA,
            commands_digest="d1",
            passed=12,
            host=proof_host,
            at=T0,
        ),
    )


def _walk(store: Store, entry: Entry, *states: EntryState, **changes: object) -> Entry:
    saved = merger_store.save_entry(store, entry, _ev()).row
    for state in states:
        saved = merger_store.save_entry(store, replace(saved, state=state, **changes), _ev()).row  # type: ignore[arg-type]
    return saved


def _fill(store: Store, text: str = PLANTED) -> None:
    """A lane with one row of each kind, every text field holding ``text``."""
    merger_store.save_lane(
        store, Lane(project="api", state=LaneState.UNTESTED, head_sha=SHA), _ev()
    )
    control.pause(store, "api", by=f"cli:someone@{HOST}", reason=text)
    _walk(store, _entry(1, text), EntryState.READY)
    held = _walk(store, _entry(2, text))
    control.hold(store, "api", held.pr_number, by=f"cli:someone@{HOST}")
    run = merger_store.save_run(
        store,
        Run(
            project="api",
            kind=RunKind.HEAD,
            sha=SHA,
            state=RunState.QUEUED,
            queued_at=T0,
            host="host-a",
            signature=text,
            failing=(text, "tests/test_ok.py::test_ok"),
            output_tail=f"FAILED\n{text}\n",
        ),
        _ev(),
    ).row
    merger_store.save_cause(
        store,
        Cause(
            project="api",
            signature=text,
            state=CauseState.OPEN,
            opened_at=T0,
            first_run_id=run.id,
            needs_you_reason=text,
        ),
        _ev(),
    )


# ---------------------------------------------------------------------------------- the registry


def test_every_merger_kind_has_a_collector_and_a_full_allow_list() -> None:
    assert set(all_kinds()) >= MERGER_KINDS
    assert set(collectors()) >= MERGER_KINDS
    for kind in MERGER_KINDS:
        assert set(allowlist.KIND_FIELDS[kind]) == set(all_kinds()[kind].model_fields)
        assert "output_tail" not in {
            f for f, s in allowlist.KIND_FIELDS[kind].items() if s != "logs"
        }


def test_records_validate_and_have_their_keys(home: Path, store: Store) -> None:
    _fill(store, "Add CSV export")
    records = merger_records(home, "tickets", "logs", "config")
    assert {r.KIND for r in records} == MERGER_KINDS
    for data in records:
        record = data.to_record(T0)
        assert parse_record(record) == data
        assert record.key == data.record_key()
    keys = {(r.KIND, r.record_key()) for r in records}
    assert ("merge_lane", "api") in keys
    assert {("merge_entry", "api#1"), ("merge_entry", "api#2")} <= keys


# ---------------------------------------------------------------------------------- what leaves


def test_nothing_outside_the_allow_list_leaves(home: Path, store: Store) -> None:
    _fill(store)

    hidden = json.dumps([r.model_dump(mode="json") for r in merger_records(home)])
    for planted in (GITHUB_TOKEN, HOST, PROOF_HOST, "someone", "FAILED", "test_ok"):
        assert planted not in hidden, planted

    every = merger_records(home, "tickets", "logs", "config", "prefect")
    shown = json.dumps([r.model_dump(mode="json") for r in every])
    assert GITHUB_TOKEN not in shown  # redacted in every section
    assert PROOF_HOST not in shown  # a proof's host is never sent
    assert "someone" not in shown  # the local user of a pause or hold is never sent
    assert HOST in shown  # the planted text itself is sent with tickets, redacted


def test_texts_need_tickets_and_output_needs_logs(home: Path, store: Store) -> None:
    _fill(store, "Add CSV export")

    def first[K: KindData](cls: type[K], *shared: str) -> K:
        return next(r for r in merger_records(home, *shared) if isinstance(r, cls))

    entry = first(MergeEntryData)
    assert (entry.title, entry.head_branch, entry.pr_url, entry.author, entry.base) == (None,) * 5
    assert entry.head_sha == SHA
    assert entry.proof is not None
    run = first(MergeRunData)
    assert (run.output_tail, run.failing, run.signature) == (None, None, None)
    lane = first(MergeLaneData)
    assert lane.pause_reason is None
    assert lane.paused_by == "cli"

    assert first(MergeEntryData, "tickets").title == "Add CSV export"
    assert first(MergeEntryData, "tickets").head_branch == "torca/1-Add CSV export"
    run = first(MergeRunData, "tickets")
    assert (run.output_tail, run.failing, run.signature) == (None, None, None)
    cause = first(MergeCauseData, "tickets")
    assert (cause.signature, cause.needs_you_reason) == (None, "Add CSV export")

    assert first(MergeRunData, "logs").output_tail == "FAILED\nAdd CSV export\n"
    assert first(MergeRunData, "logs").signature == "Add CSV export"
    cause = first(MergeCauseData, "logs")
    assert (cause.signature, cause.needs_you_reason) == ("Add CSV export", None)
    assert first(MergeEntryData, "logs").title is None


def test_the_signature_of_a_merger_event_needs_logs() -> None:
    from torca.store import Event

    event = Event(
        id=1, ts=T0, type="merger.red", ticket_id=None, job_key=None,
        dedup_key="k", data={"project": "api", "signature": "$ secret-check\n[torca] exit 1"},
    )  # fmt: skip
    assert "signature" not in event_row(event, {"state", "tickets"}).data
    assert "signature" in event_row(event, {"state", "logs"}).data


def test_merger_event_never_sends_the_local_user() -> None:
    from torca.store import Event

    def row(by: str) -> object:
        event = Event(
            id=1, ts=T0, type="merger.paused", ticket_id=None, job_key=None,
            dedup_key="k", data={"by": by, "project": "api"},
        )  # fmt: skip
        return event_row(event, {"state"}).data["by"]

    assert row(f"cli:someone@{HOST}") == "cli"
    assert row("cloud:m_1") == "cloud:m_1"
    assert row(merger_store.BY_PERSON) == merger_store.BY_PERSON


# ---------------------------------------------------------------------------------- when


def test_nothing_is_sent_while_no_project_has_the_merger_on(home: Path, store: Store) -> None:
    _fill(store)
    (home / "config" / "torca.toml").write_text(CONFIG.format(merger=""), encoding="utf-8")
    assert merger_records(home, "tickets", "logs") == []


def test_no_store_is_opened_without_the_merger(tmp_path: Path, home: Path) -> None:
    (home / "config" / "torca.toml").write_text(CONFIG.format(merger=""), encoding="utf-8")
    assert merger_records(home) == []
    assert not (home / "data").exists()


def test_a_lane_before_its_first_pass_is_untested(home: Path, store: Store) -> None:
    (lane,) = merger_records(home)
    assert isinstance(lane, MergeLaneData)
    assert lane.state == "untested"
    assert lane.head_sha is None
    assert lane.settings["method"] == "merge"
    assert "never_merge_into" not in lane.settings


def test_final_records_stop_seven_days_after(home: Path, store: Store, clock: Clock) -> None:
    landed = _walk(
        store, _entry(1), EntryState.READY, EntryState.MERGING, EntryState.MERGED, merge_sha=SHA
    )
    landed = merger_store.save_entry(
        store, replace(landed, state=EntryState.LANDED, landed_at=T0), _ev()
    ).row
    _walk(store, _entry(2))  # not final: always sent
    queued = merger_store.save_run(
        store, Run(project="api", kind=RunKind.HEAD, sha=SHA, state=RunState.QUEUED, queued_at=T0),
        _ev(),
    ).row  # fmt: skip
    run = merger_store.save_run(
        store, replace(queued, state=RunState.PASSED, finished_at=T0), _ev()
    ).row
    cause = merger_store.save_cause(
        store,
        Cause(project="api", signature="s", state=CauseState.OPEN, opened_at=T0,
              first_run_id=run.id),
        _ev(),
    ).row  # fmt: skip
    merger_store.save_cause(
        store,
        replace(cause, state=CauseState.CLOSED, closed_as=CauseClosedAs.FLAKY, closed_at=T0),
        _ev(),
    )

    def keys(now: datetime) -> set[tuple[str, str]]:
        return {(r.KIND, r.record_key()) for r in merger_records(home, now=now)}

    soon = keys(T0 + timedelta(days=6, hours=23))
    assert {("merge_entry", "api#1"), ("merge_entry", "api#2")} <= soon
    assert ("merge_run", str(run.id)) in soon
    assert any(k == "merge_cause" for k, _ in soon)

    later = keys(T0 + timedelta(days=7, minutes=1))
    assert ("merge_entry", "api#1") not in later
    assert ("merge_entry", "api#2") in later
    assert not any(k in {"merge_run", "merge_cause"} for k, _ in later)
    assert ("merge_lane", "api") in later


# ---------------------------------------------------------------------------------- numbers


def test_lane_numbers_of_the_last_day() -> None:
    now = T0 + timedelta(hours=30)
    base = _entry(1)

    def merged(n: int, ready: datetime, at: datetime, *, proof: bool = True) -> Entry:
        return replace(
            base, id=n, pr_number=n, state=EntryState.MERGED, ready_at=ready, merged_at=at,
            proof=base.proof if proof else None,
        )  # fmt: skip

    def run(state: RunState, at: datetime) -> Run:
        return Run(project="api", kind=RunKind.HEAD, sha=SHA, state=state, queued_at=at,
                   finished_at=at)  # fmt: skip

    hour = timedelta(hours=1)
    rows = Recent(
        entries=[
            merged(1, now - 3 * hour, now - 2 * hour),  # waited an hour
            merged(2, now - 5 * hour, now - 2 * hour, proof=False),  # three hours
            merged(3, now - 4 * hour, now - 2 * hour),  # two hours
            merged(4, now - 40 * hour, now - 30 * hour),  # before the period
        ],
        runs=[
            run(RunState.PASSED, now - hour),
            run(RunState.FAILED, now - hour),
            run(RunState.FLAKY, now - hour),
            run(RunState.FAILED, now - 25 * hour),
        ],
        causes=[
            Cause(project="api", signature="a", state=CauseState.CLOSED, opened_at=now - 26 * hour,
                  closed_at=now - 23 * hour, closed_as=CauseClosedAs.FIXED),
            Cause(project="api", signature="b", state=CauseState.OPEN,
                  opened_at=now - hour - timedelta(seconds=30)),
            Cause(project="api", signature="c", state=CauseState.CLOSED, opened_at=now - 30 * hour,
                  closed_at=now - 29 * hour, closed_as=CauseClosedAs.FIXED),
        ],
    )  # fmt: skip
    numbers = lane_numbers(Shown("api", None, rows), now)
    assert numbers.period_s == 86400
    assert (numbers.wait_median_s, numbers.wait_n) == (7200, 3)
    assert (numbers.merged_n, numbers.merged_with_proof) == (3, 2)
    assert (numbers.runs_n, numbers.runs_failed, numbers.runs_flaky) == (3, 1, 1)
    # One hour of the first cause, one hour and 30 s of the open one, in whole minutes.
    assert (numbers.red_s, numbers.red_n) == (2 * 3600 + 0, 2)


def test_the_merger_publisher_is_not_sent(home: Path, store: Store) -> None:
    """``[projects.<p>.merger] publisher`` names a local table: no section sends it."""
    path = home / "config" / "torca.toml"
    path.write_text(
        CONFIG.format(merger=MERGER_ON + 'publisher = "merging-app"\n')
        + '[publishers.merging-app]\ntype = "github"\n',
        encoding="utf-8",
    )
    _fill(store, "Add CSV export")
    every = merger_records(home, "tickets", "logs", "config", "prefect")
    assert "merging-app" not in json.dumps([r.model_dump(mode="json") for r in every])
