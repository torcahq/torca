"""The merger in ``torca metrics`` and ``torca doctor`` (none of it without the merger)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from torca import doctor, merger_stats, merger_store, metrics
from torca.config.schema import TorcaConfig
from torca.merger_model import EntryKind, EntryState, LaneState, MergerEventType
from torca.merger_store import Entry, Lane, MergerEvent
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO

T0 = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
REPO = "https://github.com/example-org/app.git"


def config(*, on: bool = True, runner: bool = True, **merger: Any) -> TorcaConfig:
    runners = {"merge": {"type": "merge"}} if runner else {}
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "runners": runners,
            "projects": {
                "app": {
                    "repo": REPO,
                    "publisher": "github",
                    "base_branch": "develop",
                    "merger": {"enabled": on, **merger},
                }
            },
        }
    )


def names(found: list[metrics.Metric]) -> set[str]:
    return {m.name for m in found}


def test_no_merger_metrics_without_the_merger(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME, clock=lambda: T0)
    found = metrics.collect(
        config(on=False), store, FakePrefectIO(installation="inst01"), clock=lambda: T0
    )
    assert not any(n.startswith("torca_merger_") for n in names(found))


def test_merger_metrics(tmp_path: Path) -> None:
    clock = [T0]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    lane = merger_store.save_lane(
        store,
        Lane(project="app", state=LaneState.GREEN, head_sha="a" * 40, api_remaining=4200),
        MergerEvent(MergerEventType.HEAD, "a", subject="lane"),
    ).row
    for i, state in enumerate((LaneState.UNTESTED, LaneState.TESTING, LaneState.RED)):
        clock[0] += timedelta(minutes=10)
        lane = merger_store.save_lane(
            store,
            Lane(**{**{n: getattr(lane, n) for n in lane.__slots__}, "state": state}),
            MergerEvent(MergerEventType.HEAD, f"s{i}", subject="lane"),
        ).row
    entry = merger_store.save_entry(
        store,
        Entry(
            project="app",
            pr_number=7,
            pr_url="https://github.com/example-org/app/pull/7",
            title="Fix 7",
            author="someone",
            kind=EntryKind.WORK,
            head_branch="torca/7-fix/r1",
            head_sha="b" * 40,
            base="develop",
            state=EntryState.WAITING,
            first_seen_at=T0,
        ),
        MergerEvent(MergerEventType.SEEN, "s"),
    ).row
    ready = Entry(
        **{
            **{n: getattr(entry, n) for n in entry.__slots__},
            "state": EntryState.READY,
            "ready_at": T0,
        }
    )
    merger_store.save_entry(store, ready, MergerEvent(MergerEventType.READY, "s"))
    now = T0 + timedelta(hours=1)
    found = {
        m.name: m
        for m in metrics.collect(
            config(), store, FakePrefectIO(installation="inst01"), clock=lambda: now
        )
    }

    def value(name: str, **labels: str) -> float:
        want = tuple(sorted(labels.items()))
        (hit,) = [s.value for s in found[name].samples if tuple(sorted(s.labels)) == want]
        return hit

    assert value("torca_merger_entries", project="app", state="ready") == 1
    assert value("torca_merger_oldest_ready_seconds", project="app") == 3600
    assert value("torca_merger_lane_state", project="app", state="red") == 1
    assert value("torca_merger_lane_state", project="app", state="green") == 0
    # Red since T0 + 30 minutes.
    assert value("torca_merger_red_seconds_total", project="app") == 1800
    assert value("torca_merger_merges_total", project="app") == 0
    assert value("torca_merger_api_remaining", project="app") == 4200
    assert found["torca_merger_runs_total"].samples == ()
    # An event of the lane that is no change of its state ends no red period.
    store.append_event(
        "merger.needs_you",
        dedup_key="merger:app:lane:not_testable:day",
        data={"project": "app", "state": "not_testable"},
    )
    assert merger_stats.red_total(store, "app", now) == 1800
    for since, seen in ((T0, 4), (T0 + timedelta(minutes=25), 2), (now, 1)):
        changes = merger_stats.lane_changes(store, "app", since)
        assert len(changes) == seen
        assert changes[-1].state == "red"
    late = T0 + timedelta(minutes=45)
    periods = merger_stats.red_periods(merger_stats.lane_changes(store, "app", late), now, late)
    assert merger_stats.red_seconds(periods) == 900
    assert "torca_merger_red_seconds_total" in metrics.render(found.values())


def test_doctor_merger_rows() -> None:
    assert doctor.check_merge_runner(config()).ok
    missing = doctor.check_merge_runner(config(runner=False))
    assert not missing.ok
    assert 'type = "merge"' in missing.detail
    assert doctor.check_merger_base(config(), "app").ok
    # The config refuses a production base; the check says so again for a list it adds to.
    cfg = config()
    narrowed = cfg.model_copy(
        update={
            "projects": {
                "app": cfg.projects["app"].model_copy(update={"base_branch": "release/2.0"})
            }
        }
    )
    refused = doctor.check_merger_base(narrowed, "app")
    assert not refused.ok
    assert "release/*" in refused.detail


def test_doctor_has_no_merger_rows_without_the_merger() -> None:
    assert doctor._merger_rows(config(on=False)) == []


def test_merger_metrics_documented(tmp_path: Path) -> None:
    doc = (Path(__file__).resolve().parents[2] / "docs" / "metrics.md").read_text("utf-8")
    store = Store(tmp_path / DB_NAME, clock=lambda: T0)
    families = metrics.collect(
        config(), store, FakePrefectIO(installation="inst01"), clock=lambda: T0
    )
    for family in families:
        if family.name.startswith("torca_merger_"):
            row = next(line for line in doc.splitlines() if line.startswith(f"| `{family.name}` |"))
            assert f"| {family.type} |" in row
