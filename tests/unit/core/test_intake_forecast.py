"""The intake pass stores what starts next, and where, after its submits (QUEUES-FORECAST)."""

from __future__ import annotations

import dataclasses
import logging
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core.test_intake import INSTALLATION, NOW, Env
from torca.cloud.collect.plan import PlanCollector
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.core import intake
from torca.core.intake import intake_pass
from torca.plan import Plan
from torca.store import ForecastRow, Store


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    env = Env(tmp_path, monkeypatch)
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
            },
            "intake": {"lookahead": 1},
        }
    )
    return env


def _history(env: Env, seconds: float, n: int = 3) -> None:
    for i in range(n):
        started = NOW - timedelta(hours=2) + timedelta(minutes=i)
        env.store.append_event(
            "job.finished",
            job_key=f"old-{i}",
            data={
                "project": "api",
                "started_at": started.isoformat(),
                "decided_at": (started + timedelta(seconds=seconds)).isoformat(),
            },
        )


def _pass(env: Env, at: datetime = NOW) -> Plan:
    return intake_pass(dataclasses.replace(env.deps(), clock=lambda: at))


def test_finished_run_times_keep_the_last_runs(env: Env) -> None:
    _history(env, 600, n=25)
    by_project, pool = env.store.finished_run_times(20)
    assert by_project == {"api": [600.0] * 20}
    assert pool == [600.0] * 20


def test_the_pass_stores_the_forecast(env: Env) -> None:
    _history(env, 600)
    env.host(limit=1)
    refs = [env.add(f"t{i}", priority=90 - i) for i in range(4)]
    done = intake_pass(env.deps())
    # t0 takes the slot, t1 the look-ahead; t2 and t3 wait.
    assert [c.item.ref for c in done.selected] == refs[:2]

    facts, rows = env.store.forecast()
    assert facts is not None
    assert (facts.at, facts.horizon_s, facts.lookahead, facts.cut, facts.old) == (
        NOW,
        4 * 3600,
        1,
        False,
        False,
    )
    # t0 starts now on the free slot and ends in 10 minutes; t1 follows it, then t2 and t3.
    assert rows == [
        ForecastRow(int(refs[2].id), 1, "host-a", 3, 1200.0),
        ForecastRow(int(refs[3].id), 2, "host-a", 4, 1800.0),
    ]
    assert facts.placed == 2
    # The reasons of the same pass are kept next to it.
    assert set(env.store.wait_reasons()) == {int(refs[2].id), int(refs[3].id)}


def test_no_history_gives_positions_only(env: Env) -> None:
    env.host(limit=1)
    refs = [env.add(f"t{i}", priority=90 - i) for i in range(3)]
    intake_pass(env.deps())
    _, rows = env.store.forecast()
    assert [(r.ticket_id, r.position, r.eta_s) for r in rows] == [(int(refs[2].id), 1, None)]


def test_a_forecast_that_raises_does_not_stop_the_submits(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    env.host(limit=1)
    env.add("t0")
    env.add("t1")
    env.add("t2")
    assert len(_pass(env).selected) == 2
    assert env.store.forecast()[0] is not None

    def broken(_: Any) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(intake, "forecast", broken)
    env.add("t3")
    last = env.add("t4", priority=1)
    env.host(name="host-b", limit=1)
    later = NOW + timedelta(seconds=10)
    with caplog.at_level(logging.ERROR, logger="torca.core.intake"):
        done = _pass(env, later)
    assert done.selected  # the pass still submitted
    assert "could not work out what starts next" in caplog.text
    facts, _ = env.store.forecast()
    assert facts is not None
    assert facts.old
    record = env.store.forecast_record()
    assert record is not None
    assert record["old"] is True
    # The reasons of this pass, not the first one's, are still stored.
    assert env.store.wait_pass_at() == later
    assert int(last.id) in env.store.wait_reasons()


@pytest.mark.parametrize("where", ["save", "rows"])
def test_a_forecast_that_cannot_be_saved_keeps_the_reasons(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, where: str
) -> None:
    env.host(limit=1)
    for i in range(3):
        env.add(f"t{i}", priority=90 - i)
    _pass(env)
    before = env.store.forecast()[1]
    assert before

    def broken(*_: Any, **__: Any) -> None:
        raise RuntimeError("boom")

    if where == "save":
        real = Store._write_forecast

        def half(db: sqlite3.Connection, *args: Any) -> None:
            real(db, *args)
            raise RuntimeError("boom")

        monkeypatch.setattr(Store, "_write_forecast", staticmethod(half))
    else:
        monkeypatch.setattr(intake, "ForecastPass", broken)
    last = env.add("t3", priority=1)
    later = NOW + timedelta(seconds=10)
    with caplog.at_level(logging.ERROR):
        _pass(env, later)
    assert "the stored" in caplog.text
    assert env.store.wait_pass_at() == later
    assert int(last.id) in env.store.wait_reasons()
    facts, rows = env.store.forecast()
    assert facts is not None
    assert (facts.at, facts.old) == (NOW, True)
    assert rows == before  # nothing of the failed save is left
    record = env.store.forecast_record()
    assert record is not None
    assert record["old"] is True


def _collect(env: Env, monkeypatch: pytest.MonkeyPatch) -> list[KindData]:
    monkeypatch.setattr("torca.cloud.collect.plan.config_of", lambda _: env.config)
    monkeypatch.setattr("torca.cloud.collect.plan.open_store", lambda _: env.store)

    class Ctx:
        config_path = None
        shared = frozenset({"state"})

        def now(self) -> datetime:
            return NOW

    return list(PlanCollector().collect(Ctx()))  # type: ignore[arg-type]


def test_an_unchanged_plan_sends_no_cloud_record(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    _history(env, 600)
    env.host(limit=1)
    for i in range(4):
        env.add(f"t{i}", priority=90 - i)
    _pass(env)
    first = [d.to_record(NOW) for d in _collect(env, monkeypatch)]
    assert len(first) == 1
    assert first[0].kind == "plan"
    assert first[0].key == "current"
    assert [t["position"] for t in first[0].data["tickets"]] == [1, 2]

    # A later pass with the same picture: the stored record is the first pass's, same rev.
    _pass(env, NOW + timedelta(seconds=10))
    again = [d.to_record(NOW) for d in _collect(env, monkeypatch)]
    assert again[0].rev == first[0].rev
    assert again[0].data["at"] == first[0].data["at"]
    facts, _ = env.store.forecast()
    assert facts is not None
    assert facts.at == NOW + timedelta(seconds=10)

    # A new ticket changes the picture, so the record changes.
    env.add("t4", priority=10)
    _pass(env, NOW + timedelta(seconds=20))
    changed = [d.to_record(NOW) for d in _collect(env, monkeypatch)]
    assert changed[0].rev != first[0].rev
    assert len(changed[0].data["tickets"]) == 3
