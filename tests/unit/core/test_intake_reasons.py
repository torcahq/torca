"""The intake pass stores why each ready ticket waits: code, arguments, text and since."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core.test_intake import INSTALLATION, NOW, Env
from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.core.intake import intake_pass
from torca.model import ItemState, Pause, PauseReason
from torca.prefect_io import StateType
from torca.store import WaitReasonRow


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    return Env(tmp_path, monkeypatch)


def _config(project: dict[str, Any] | None = None, **top: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {
                    "repo": "https://example.org/acme/api.git",
                    "publisher": "github",
                    **(project or {}),
                },
            },
            **top,
        }
    )


def _row(env: Env, ref: ItemRef) -> WaitReasonRow:
    return env.store.wait_reasons()[int(ref.id)]


def _pause(scope: str, reason: PauseReason = PauseReason.MANUAL, **more: Any) -> Pause:
    return Pause.model_validate(
        {"scope": scope, "reason": reason, "since": NOW, "set_by": "cli:FAKE", **more}
    )


def _set_pauses(env: Env, *pauses: Pause) -> None:
    env.prefect.update_pauses(lambda e: e.model_copy(update={"pauses": list(pauses)}))


def _fill(env: Env) -> None:
    """A host with no free slot whose look-ahead (2) the jobs of two earlier tickets fill."""
    env.host(limit=0)
    env.add("earlier one")
    env.add("earlier two")
    assert len(intake_pass(env.deps()).selected) == 2


# ------------------------------------------------------------------------------- one per code


def test_full_first_in_line(env: Env) -> None:
    _fill(env)
    ref = env.add()
    intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args, row.text) == (
        "full",
        {"position": "first", "route": "default"},
        "look-ahead full",
    )
    assert row.since == NOW
    assert env.store.wait_pass_at() == NOW


def test_full_behind_own_project(env: Env) -> None:
    env.host(limit=0)
    env.add("first", priority=90)
    env.add("second", priority=80)
    third = env.add("third", priority=50)
    done = intake_pass(env.deps())
    assert len(done.selected) == 2
    assert list(env.store.wait_reasons()) == [int(third.id)]
    row = _row(env, third)
    assert row.code == "full"
    assert row.args == {"position": "behind_own_project", "project": "api", "route": "default"}
    assert row.text == done.waiting[third] == "look-ahead full"


def test_full_behind_another_queue_by_share(env: Env) -> None:
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
            },
            "intake": {"lookahead": 1},
        }
    )
    queue_store.ensure_route_queues(env.store, env.config)
    queue_store.add_queue(env.store, "web-q", actor="cli:test")
    queue_store.assign_queue(env.store, "web-q", projects=["web"], actor="cli:test")
    env.host(limit=0)
    running = env.add("running", priority=10)
    assert intake_pass(env.deps()).selected
    run = env.prefect.run_by_key(f"torca:{INSTALLATION}:tickets:{running.id}:r1")
    assert run is not None
    env.prefect.set_run_state(run.id, StateType.RUNNING)
    # default (api) runs one job, so web-q is furthest behind and takes the look-ahead place.
    api = env.add("api", priority=90)
    web = env.add("web", project="web", priority=50)
    done = intake_pass(env.deps())
    assert [c.item.ref for c in done.selected] == [web]
    row = _row(env, api)
    assert (row.code, row.args) == ("full", {"position": "behind_queue", "queue": "web-q"})
    assert row.text == "behind queue web-q"


def test_no_machine(env: Env) -> None:
    ref = env.add()
    intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args, row.text) == (
        "no_machine",
        {"route": "default", "runner": None},
        "no host online for route default",
    )


def test_paused(env: Env) -> None:
    env.host()
    ref = env.add()
    until = NOW + timedelta(hours=1)
    _set_pauses(env, _pause("repo:api", until=until))
    intake_pass(env.deps())
    row = _row(env, ref)
    assert row.code == "paused"
    assert row.args == {"scope": "repo", "value": "api", "until": until.isoformat()}
    assert row.text == f"paused: repo:api until {until.isoformat()}"


def test_cap(env: Env) -> None:
    env.config = _config({})
    queue_store.ensure_route_queues(env.store, env.config)
    queue_store.add_queue(env.store, "api-q", max_running=1, actor="cli:test")
    queue_store.assign_queue(env.store, "api-q", projects=["api"], actor="cli:test")
    env.host(limit=3)
    first = env.add("first", priority=90)
    second = env.add("second", priority=50)
    done = intake_pass(env.deps())
    assert [c.item.ref for c in done.selected] == [first]
    row = _row(env, second)
    assert (row.code, row.args) == ("cap", {"scope": "queue", "name": "api-q", "limit": 1})
    assert row.text == "queue api-q is at its limit of 1"


def test_budget(env: Env) -> None:
    env.host()
    ref = env.add()
    until = NOW + timedelta(hours=12)
    note = "queue api is over its day budget; resumes tomorrow"
    pause = _pause("repo:api", PauseReason.BUDGET, until=until, note=note)
    _set_pauses(env, pause.model_copy(update={"set_by": "budget"}))
    intake_pass(env.deps())
    row = _row(env, ref)
    assert row.code == "budget"
    assert row.args == {
        "scope": "repo",
        "value": "api",
        "until": until.isoformat(),
        "budget": "queue api is over its day budget",
    }
    assert row.text == (
        f"queue api is over its day budget; paused: repo:api until {until.isoformat()}"
    )


def test_quota(env: Env) -> None:
    env.host()
    ref = env.add()
    resets = NOW + timedelta(hours=2)
    env.store.upsert_quota_windows("anthropic/main", [("five_hour", 0.85, resets)], seen_at=NOW)
    env.config = env.config.model_copy(
        update={"quota": env.config.quota.model_copy(update={"reserve": 0.8})}
    )
    intake_pass(env.deps())
    row = _row(env, ref)
    assert row.code == "quota"
    assert row.args == {
        "account": "anthropic/main",
        "window": "five_hour",
        "utilization": 0.85,
        "reserve": 0.8,
        "until": resets.isoformat(),
    }


def test_overlap(env: Env) -> None:
    env.host(limit=3)
    running = env.add("running", touches=["src/app/"])
    assert env.tracker.claim(env.item(running), "c1", 1).ok
    ref = env.add("overlapping", touches=["src/app/x.py"])
    intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args) == ("overlap", {"ticket": running.id, "path": "src/app/x.py"})
    assert row.text == f"overlaps ticket {running.id}: src/app/x.py"


def test_max_claims(env: Env) -> None:
    env.config = _config(intake={"max_claims_per_pass": 1})
    env.host(limit=3)
    env.add("first", priority=90)
    ref = env.add("second", priority=50)
    intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args, row.text) == ("max_claims", {"limit": 1}, "max claims per pass")


def test_no_project(env: Env) -> None:
    env.host()
    ref = env.add(project="nowhere")
    intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args, row.text) == ("no_project", {}, "no project matches")


def test_other_for_a_failed_start(env: Env) -> None:
    env.host()
    ref = env.add()
    env.tracker.lose_confirm = True
    done = intake_pass(env.deps())
    row = _row(env, ref)
    assert (row.code, row.args) == ("other", {})
    assert row.text == done.waiting[ref]
    assert row.text.startswith("lost claim")


def test_after_names_the_unfinished_prerequisites(env: Env) -> None:
    env.host()
    first = env.add("first")
    done_one = env.add("done")
    with env.store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (ItemState.DONE.value, done_one.id))
    later = env.add("later", after=[int(first.id), int(done_one.id)])
    intake_pass(env.deps())
    row = _row(env, later)
    assert (row.code, row.args) == ("after", {"tickets": [int(first.id)]})
    assert row.text == f"waits for ticket {first.id}"
    assert int(first.id) not in env.store.wait_reasons()  # it started


# ---------------------------------------------------------------------------- since and rows


def test_since_stays_while_the_reason_stays_and_moves_when_it_changes(env: Env) -> None:
    ref = env.add()
    intake_pass(env.deps())
    assert _row(env, ref).since == NOW

    later = NOW + timedelta(minutes=5)
    intake_pass(_at(env, later))
    assert _row(env, ref).since == NOW
    assert env.store.wait_pass_at() == later

    _set_pauses(env, _pause("repo:api"))
    latest = NOW + timedelta(minutes=10)
    intake_pass(_at(env, latest))
    row = _row(env, ref)
    assert row.code == "paused"
    assert row.since == latest


def test_a_started_ticket_has_no_row(env: Env) -> None:
    ref = env.add()
    intake_pass(env.deps())
    assert int(ref.id) in env.store.wait_reasons()
    env.host()
    assert intake_pass(env.deps()).selected
    assert env.store.wait_reasons() == {}


def test_a_skipped_pass_keeps_the_old_rows(env: Env) -> None:
    ref = env.add()
    intake_pass(env.deps())
    env.tracker.unavailable = True
    intake_pass(_at(env, NOW + timedelta(minutes=5)))
    assert _row(env, ref).code == "no_machine"
    assert env.store.wait_pass_at() == NOW


def test_dry_run_stores_nothing(env: Env) -> None:
    env.add()
    intake_pass(env.deps(), dry_run=True)
    assert env.store.wait_reasons() == {}
    assert env.store.wait_pass_at() is None


def test_a_store_that_fails_on_the_reasons_still_starts_the_ticket(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    env.host()
    ref = env.add()

    def fail(*_args: object, **_kwargs: object) -> bool:
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(env.store, "replace_wait_reasons", fail)
    done = intake_pass(env.deps())
    assert [c.item.ref for c in done.selected] == [ref]
    assert env.item(ref).state is ItemState.CLAIMED
    assert "could not store why the ready tickets wait" in caplog.text


def test_unchanged_reasons_are_not_rewritten(env: Env) -> None:
    ref = env.add()
    intake_pass(env.deps())
    assert (
        env.store.replace_wait_reasons(
            {
                int(ref.id): (
                    "no_machine",
                    {"route": "default", "runner": None},
                    "no host online for route default",
                )
            },
            NOW + timedelta(minutes=1),
        )
        is False
    )
    assert env.store.wait_pass_at() == NOW + timedelta(minutes=1)


def _at(env: Env, when: datetime) -> Any:
    deps = env.deps()
    return type(deps)(
        config=deps.config,
        tracker=deps.tracker,
        prefect=deps.prefect,
        store=deps.store,
        clock=lambda: when,
    )


def _finish(env: Env, ticket_id: int, verdict: str | None) -> None:
    with env.store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (ItemState.DONE.value, ticket_id))
        env.store.set_verdict(db, ticket_id, verdict)


@pytest.mark.parametrize(
    ("state", "verdict", "text"),
    [
        (None, None, "waits for ticket {n} to pass"),
        ("done", "block", "waits for ticket {n} to pass; it said BLOCK"),
        ("done", None, "waits for ticket {n} to pass; it gave no verdict"),
    ],
)
def test_after_pass_says_what_the_review_said(
    env: Env, state: str | None, verdict: str | None, text: str
) -> None:
    env.host()
    review = env.add("review")
    with env.store.transaction() as db:
        db.execute("UPDATE tickets SET delivers = 'review' WHERE id = ?", (int(review.id),))
    later = env.add("later")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET after_json = ?, after_pass_json = ? WHERE id = ?",
            (f"[{review.id}]", f"[{review.id}]", int(later.id)),
        )
    if state == "done":
        _finish(env, int(review.id), verdict)
    else:
        with env.store.transaction() as db:
            db.execute("UPDATE tickets SET state = 'running' WHERE id = ?", (int(review.id),))
    intake_pass(env.deps())
    row = _row(env, later)
    assert (row.code, row.args) == ("after_pass", {"tickets": [int(review.id)]})
    assert row.text == text.format(n=review.id)
