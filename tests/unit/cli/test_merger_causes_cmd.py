"""``torca merger causes``, ``cause``, ``retry`` and ``close`` (MERGER-CAUSES-CLI): text and JSON
for no cause, one being fixed, one that needs a person, a closed one and an unknown id."""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.unit.cli.test_merger_cmd import (
    GREEN,
    SHA,
    as_json,
    data,
    entry,
    invoke,
    lane,
    now,
    store,
    write_config,
)
from torca import merger_store
from torca.cli.main import ExitCode
from torca.control import merger as control
from torca.core import merger_causes
from torca.core.merger import Reason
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
from torca.merger_store import Cause, MergerEvent, Run
from torca.store import Store

__all__ = ["data", "store"]  # keeps the imported fixtures from looking unused

SIGNATURE = "$ make test\nFAILED tests/test_x.py::test_y"


def failed_run(store: Store, key: str, cause_id: int, **fields: Any) -> Run:
    row = merger_store.save_run(
        store,
        Run(
            project="app",
            kind=RunKind.HEAD,
            sha=hashlib.sha1(key.encode()).hexdigest(),  # noqa: S324 - a test commit
            state=RunState.QUEUED,
            queued_at=now(),
            job_key=key,
            cause_id=cause_id,
            **fields,
        ),
        MergerEvent(MergerEventType.RUN_QUEUED, key),
    ).row
    for state in (RunState.RUNNING, RunState.FAILED):
        row = merger_store.save_run(
            store,
            replace(row, state=state),
            MergerEvent(MergerEventType.RUN_FINISHED, f"{key}:{state}"),
        ).row
    return row


def cause(
    store: Store,
    state: CauseState,
    *,
    signature: str = SIGNATURE,
    attempts: int = 2,
    ticket: bool = True,
    reason: str | None = None,
) -> Cause:
    """A cause of ``app`` in ``state``, with a failed run that covers pull request 5 (a fix)."""
    merged = merger_store.entry_by_pr(store, "app", 5)
    if merged is None:
        merged = merger_store.save_entry(
            store,
            replace(entry(store, 5), state=EntryState.MERGED, kind=EntryKind.FIX, merge_sha=SHA),
            MergerEvent(MergerEventType.MERGED, "seed", {"by": "person"}),
        ).row
    opened = merger_store.save_cause(
        store,
        Cause(
            project="app",
            signature=signature,
            state=CauseState.OPEN,
            opened_at=now() - timedelta(hours=1),
            red_sha=SHA,
            green_sha=GREEN,
        ),
        MergerEvent(MergerEventType.CAUSE_OPENED, signature),
    ).row
    assert opened.id is not None
    run = failed_run(
        store,
        f"key-{opened.id}",
        opened.id,
        green_sha=GREEN,
        entry_ids=(merged.id or 0,),
        signature=signature,
    )
    fix_id = None
    if ticket:
        made, _ = store.add_ticket(
            project="app",
            title="Make develop pass",
            created_by="merger",
            external_ref=merger_causes.fix_ref("app", opened.id, attempts),
        )
        fix_id = made.id
    closed = state is CauseState.CLOSED
    row = replace(
        opened,
        state=state,
        first_run_id=run.id,
        fix_attempts=attempts,
        fix_ticket_id=fix_id,
        needs_you_reason=reason,
        closed_as=CauseClosedAs.FIXED if closed else None,
        closed_at=now() if closed else None,
    )
    return merger_store.save_cause(store, row, MergerEvent(MergerEventType.NEEDS_YOU, "seed")).row


def fix_tickets(store: Store) -> list[Any]:
    found = store.list_tickets()
    return [t for t in found if (t.external_ref or "").startswith(merger_causes.FIX_PREFIX)]


def code(*args: str) -> int:
    return int(invoke(*args).exit_code)


# --------------------------------------------------------------------------------- no cause


def test_no_cause(store: Store) -> None:
    lane(store)
    assert invoke("causes").stdout == "no causes\n"
    assert as_json("causes") == {"causes": []}
    assert as_json("causes", "--all") == {"causes": []}
    assert as_json("status", "app")["lanes"][0]["causes"] == []
    assert "cause" not in invoke("status").stdout


@pytest.mark.parametrize("args", [["cause", "9"], ["retry", "9"], ["close", "9"]])
def test_an_unknown_id_is_not_found(store: Store, args: list[str]) -> None:
    lane(store)
    for extra in ([], ["--json"]):
        result = invoke(*args, *extra)
        assert result.exit_code == ExitCode.NOT_FOUND, result.output
        assert "no cause 9" in result.output


def test_an_unknown_project(store: Store) -> None:
    assert code("causes", "nope") == ExitCode.NOT_FOUND


# ------------------------------------------------------------------------------ being fixed


def test_a_cause_being_fixed(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.FIXING)
    c = cause(store, CauseState.FIXING)

    text = invoke("causes").stdout
    assert text.splitlines()[0].split() == [
        "ID", "PROJECT", "STATE", "FAILING", "ATTEMPTS", "FIX", "TICKET", "SINCE"
    ]  # fmt: skip
    assert f"{c.id}   app      fixing  $ make test FAILED" in text
    (line,) = as_json("causes", "app")["causes"]
    assert (line["state"], line["attempts"], line["fix_ticket_id"]) == (
        "fixing",
        2,
        c.fix_ticket_id,
    )
    assert line["failing"] == "$ make test FAILED tests/test_x.py::test_y"
    assert line["next"] == [f"torca merger cause {c.id}"]

    shown = as_json("cause", str(c.id))
    assert (shown["green_sha"], shown["red_sha"]) == (GREEN, SHA)
    assert [(p["pr_number"], p["kind"]) for p in shown["pulls"]] == [(5, "fix")]
    assert [r["state"] for r in shown["runs"]] == ["failed"]
    assert shown["fix_ticket"]["external_ref"] == merger_causes.fix_ref("app", c.id or 0, 2)
    text = invoke("cause", str(c.id)).stdout
    assert f"cause {c.id} of app: fixing" in text
    assert "app#5 (fix)  merged" in text
    assert f"fix ticket: {c.fix_ticket_id} (" in text

    status = invoke("status").stdout
    assert f"cause {c.id}: fixing, attempt 2, fix ticket {c.fix_ticket_id}" in status

    result = invoke("retry", str(c.id))
    assert result.exit_code == 1
    assert "only one that needs a person" in result.output
    assert len(fix_tickets(store)) == 1


# ------------------------------------------------------------------------- needs a person


def test_a_cause_that_needs_a_person(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU, reason="2 fix attempts failed")
    retry, close = f"torca merger retry {c.id}", f"torca merger close {c.id} --reason TEXT"

    (line,) = as_json("causes")["causes"]
    assert line["next"] == [retry, close]
    assert line["needs_you_reason"] == "2 fix attempts failed"
    status = invoke("status").stdout
    assert f"cause {c.id} needs you: 2 fix attempts failed. Next: {retry}" in status
    assert as_json("status")["lanes"][0]["causes"][0]["next"] == [retry, close]
    text = invoke("cause", str(c.id)).stdout
    assert "needs you: 2 fix attempts failed" in text
    assert f"next:     {retry} or {close}" in text


def test_retry_makes_exactly_one_ticket(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU)
    before = len(fix_tickets(store))

    done = as_json("retry", str(c.id))
    assert done["changed"] is True
    assert (done["cause"]["state"], done["cause"]["attempts"]) == ("fixing", 3)
    made = [t for t in fix_tickets(store) if t.id == done["cause"]["fix_ticket_id"]]
    assert [t.external_ref for t in made] == [merger_causes.fix_ref("app", c.id or 0, 3)]
    assert len(fix_tickets(store)) == before + 1
    lane_row = merger_store.get_lane(store, "app")
    assert lane_row is not None
    assert lane_row.state is LaneState.UNTESTED

    again = invoke("retry", str(c.id))
    assert again.exit_code == 1
    assert "is fixing: only one that needs a person" in again.output
    assert len(fix_tickets(store)) == before + 1


def test_retry_in_text(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU)
    text = invoke("retry", str(c.id)).stdout
    assert text.startswith(f"cause {c.id}: fix attempt 3, ticket ")
    assert "the head of app is tested again" in text


@pytest.mark.parametrize(
    ("setting", "words"),
    [
        ("enabled = false", "torca merger close"),
        ("dry_run = true", "dry_run = false"),
        ("paused", "torca merger resume app"),
    ],
)
def test_retry_is_refused_when_the_merger_cannot_fix(
    config_folder: Path, data: Path, store: Store, setting: str, words: str
) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU)
    if setting == "paused":
        control.pause(store, "app", by="t")
    else:
        text = (config_folder / "torca.toml").read_text(encoding="utf-8")
        (config_folder / "torca.toml").write_text(
            text.replace("enabled = true", setting if "enabled" in setting else
                         f"enabled = true\n{setting}"),
            encoding="utf-8",
        )  # fmt: skip
    before = len(fix_tickets(store))
    for extra in ([], ["--json"]):
        result = invoke("retry", str(c.id), *extra)
        assert result.exit_code == 1, result.output
        assert words in result.output
    assert len(fix_tickets(store)) == before
    row = merger_store.get_cause(store, c.id or 0)
    assert row is not None
    assert row.state is CauseState.NEEDS_YOU


def test_close_twice(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU)
    done = as_json("close", str(c.id), "--reason", "reverted by hand")
    assert done["changed"] is True
    assert (done["cause"]["state"], done["cause"]["closed_as"]) == ("closed", "by_person")
    assert done["cause"]["next"] == []
    lane_row = merger_store.get_lane(store, "app")
    assert lane_row is not None
    assert lane_row.state is LaneState.UNTESTED

    again = invoke("close", str(c.id))
    assert again.exit_code == 0
    assert again.stdout.startswith(f"cause {c.id} was closed already (by_person at ")
    assert as_json("close", str(c.id))["changed"] is False
    assert as_json("causes") == {"causes": []}
    # A closed cause is not tried again either.
    assert code("retry", str(c.id)) == 1


def test_close_in_text(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.FIXING)
    c = cause(store, CauseState.FIXING)
    text = invoke("close", str(c.id)).stdout
    (ticket,) = fix_tickets(store)  # it is left as it is, and the answer says so
    assert text == (
        f"cause {c.id}: closed by a person; the head of app is tested again\n"
        f"its fix ticket {ticket.id} ({ticket.state.value}) goes on: closing does not stop it\n"
    )
    again = as_json("close", str(c.id))
    assert (again["fix_ticket"]["id"], again["fix_ticket"]["state"]) == (
        ticket.id,
        ticket.state.value,
    )


def test_close_without_a_fix_ticket_says_nothing_of_one(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED)
    c = cause(store, CauseState.OPEN, ticket=False)
    assert "fix ticket" not in invoke("close", str(c.id)).stdout


@pytest.mark.parametrize("command", ["retry", "close"])
def test_a_pass_that_ran_in_between_is_a_clear_refusal(
    store: Store, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(store, CauseState.NEEDS_YOU)
    before = len(fix_tickets(store))

    def stale(*_args: object, **_kwargs: object) -> None:
        raise merger_store.StaleRowError("merger cause was changed since it was read")

    monkeypatch.setattr(merger_store, "write_cause", stale)
    result = invoke(command, str(c.id))
    assert result.exit_code == 1
    assert "changed while you ran this" in result.output
    assert len(fix_tickets(store)) == before


# ----------------------------------------------------------------------------------- closed


def test_a_closed_cause(store: Store) -> None:
    lane(store)
    c = cause(store, CauseState.CLOSED)
    assert invoke("causes").stdout == "no causes\n"
    (line,) = as_json("causes", "--all")["causes"]
    assert (line["id"], line["closed_as"], line["next"]) == (c.id, "fixed", [])
    assert "closed (fixed)" in invoke("causes", "--all").stdout
    text = invoke("cause", str(c.id)).stdout
    assert f"cause {c.id} of app: closed (fixed)" in text
    assert "next:" not in text
    assert as_json("cause", str(c.id))["closed_at"] is not None


def test_reads_are_bounded_with_many_closed_causes(store: Store) -> None:
    lane(store)
    ids = []
    for i in range(control.CLOSED_LISTED + 10):
        made = cause(store, CauseState.CLOSED, signature=f"step {i}", ticket=False)
        ids.append(made.id)
    shown = [c["id"] for c in as_json("causes", "--all")["causes"]]
    assert shown == list(reversed(ids))[: control.CLOSED_LISTED]
    assert as_json("causes") == {"causes": []}

    newest = ids[-1] or 0
    for i in range(control.CAUSE_RUNS + 5):
        failed_run(store, f"more-{i}", newest)
    assert len(as_json("cause", str(newest))["runs"]) == control.CAUSE_RUNS


# ------------------------------------------------------------------------------ outside text


def test_text_from_outside_has_no_control_characters(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED, LaneState.NEEDS_YOU)
    c = cause(
        store,
        CauseState.NEEDS_YOU,
        signature="$ make\x1b[31m test\x9b2J\x85x\x07",
        reason="checks \x9dfailed\x00",
    )
    for args in (["causes"], ["cause", str(c.id)], ["status"]):
        for extra in ([], ["--json"]):
            out = invoke(*args, *extra).stdout
            assert not any(0x80 <= ord(ch) <= 0x9F for ch in out), (args, out)
            assert not any(ord(ch) < 0x20 and ch not in "\n" for ch in out), (args, out)
            if extra:
                assert "\\u009b" not in out
                assert "\\u001b" not in out
                json.loads(out)


# ------------------------------------------------------------------------------ fix entries


def test_fix_pull_requests_are_marked(store: Store) -> None:
    lane(store)
    entry(store, 7)
    fix = entry(store, 8)
    merger_store.save_entry(
        store, replace(fix, kind=EntryKind.FIX), MergerEvent(MergerEventType.WAITING, "fix")
    )
    lines = invoke("list").stdout.splitlines()
    assert any(line.startswith("app#8 (fix)") for line in lines)
    assert any(line.startswith("app#7 ") for line in lines)
    assert "(a fix pull request of the merger)" in invoke("show", "app#8").stdout
    assert "(a fix pull request" not in invoke("show", "app#7").stdout


# ----------------------------------------------------------------------------------- words


def test_every_reason_has_words() -> None:
    reasons = {v for k, v in vars(Reason).items() if k.isupper() and isinstance(v, str)}
    missing = sorted(reasons - set(control._WORDS))
    assert missing == [], f"add words to _WORDS in control/merger.py for {missing}"


def test_no_merger_project(config_folder: Path, data: Path) -> None:
    write_config(config_folder, data, on=False)
    assert invoke("causes").stdout == "no causes\n"
