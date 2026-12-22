"""Pause operations (SPEC §4.8, R31): merge on add, expiry and the four scopes."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.model import Pause, PauseReason, PauseScope
from torca.pauses import add_pause, covers, expire, merge

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
FIXTURE = Path(__file__).resolve().parents[1] / "contracts" / "v1" / "jobspec.json"


@pytest.fixture
def spec() -> JobSpec:
    # project "web", runner "claude"
    return JobSpec.model_validate(json.loads(FIXTURE.read_text(encoding="utf-8")))


def _pause(
    scope: str,
    *,
    until: datetime | None = None,
    auto_resume: bool = True,
    reason: PauseReason = PauseReason.QUOTA,
    since: datetime = NOW,
    note: str = "",
) -> Pause:
    return Pause(
        scope=PauseScope.parse(scope),
        reason=reason,
        since=since,
        until=until,
        set_by="report",
        auto_resume=auto_resume,
        note=note,
    )


H1 = timedelta(hours=1)


@pytest.mark.parametrize(
    ("scope", "host", "expected"),
    [
        ("all", "worker-1", True),
        ("project:web", "worker-1", True),
        ("project:api", "worker-1", False),
        ("host:worker-1", "worker-1", True),
        ("host:worker-2", "worker-1", False),
        ("runner:claude", "worker-1", True),
        ("runner:codex", "worker-1", False),
    ],
)
def test_pause_merge_and_covers(spec: JobSpec, scope: str, host: str, expected: bool) -> None:
    pause = _pause(scope, until=NOW + H1)
    assert covers(pause, spec, host) is expected

    # Adding the same scope again merges into one pause that holds as long as either.
    longer = _pause(scope, until=NOW + 3 * H1, since=NOW + H1, note="second")
    merged = add_pause(add_pause([], pause), longer)
    assert len(merged) == 1
    assert merged[0].scope == pause.scope
    assert merged[0].since == NOW
    assert merged[0].until == NOW + 3 * H1
    assert merged[0].note == "second"
    assert covers(merged[0], spec, host) is expected

    # A shorter repeat never shortens the pause.
    shorter = add_pause(merged, _pause(scope, until=NOW + H1, note="short"))
    assert len(shorter) == 1
    assert shorter[0].until == NOW + 3 * H1
    assert shorter[0].note == "second"


def test_add_pause_keeps_other_scopes_in_order() -> None:
    a = _pause("runner:claude", until=NOW + H1)
    b = _pause("project:web", until=None, auto_resume=False, reason=PauseReason.AUTH)
    c = _pause("host:worker-1", until=NOW + H1, reason=PauseReason.MANUAL)
    pauses = add_pause(add_pause(add_pause([], a), b), c)
    assert [str(p.scope) for p in pauses] == ["runner:claude", "project:web", "host:worker-1"]
    again = add_pause(pauses, _pause("project:web", until=NOW + H1))
    assert [str(p.scope) for p in again] == ["runner:claude", "project:web", "host:worker-1"]
    # The input list is not changed.
    assert pauses[1] is b


def test_merge_with_manual_stays_manual() -> None:
    manual = _pause("all", until=None, auto_resume=False, reason=PauseReason.MANUAL)
    quota = _pause("all", until=NOW + H1)
    for merged in (merge(manual, quota), merge(quota, manual)):
        assert merged.until is None
        assert merged.auto_resume is False
        assert merged.reason is PauseReason.MANUAL


def test_merge_rejects_other_scope() -> None:
    with pytest.raises(ValueError, match="cannot merge"):
        merge(_pause("all"), _pause("runner:claude"))


def test_expire_only_auto_resume_after_until() -> None:
    due = _pause("runner:claude", until=NOW)
    later = _pause("runner:codex", until=NOW + H1)
    kept, expired = expire([due, later], NOW)
    assert expired == [due]
    assert kept == [later]
    kept, expired = expire([due, later], NOW + H1)
    assert kept == []
    assert expired == [due, later]


def test_manual_pause_never_expires() -> None:
    manual = _pause("all", until=None, auto_resume=False, reason=PauseReason.MANUAL)
    timed_manual = _pause("host:worker-1", until=NOW, auto_resume=False, reason=PauseReason.MANUAL)
    publisher = _pause("project:web", until=None, auto_resume=False, reason=PauseReason.AUTH)
    # An auto_resume pause without an end has nothing to wait for either.
    open_ended = _pause("runner:claude", until=None, auto_resume=True)
    pauses = [manual, timed_manual, publisher, open_ended]
    for when in (NOW, NOW + 1000 * H1):
        kept, expired = expire(pauses, when)
        assert kept == pauses
        assert expired == []


def test_a_shorter_later_pause_changes_the_mark() -> None:
    """A pause without an end, then one of the same scope for two hours: the first still decides
    how long it holds, but the merged pause no longer has the first one's mark."""
    first = _pause("host:w1", auto_resume=False, reason=PauseReason.MANUAL)
    later = _pause(
        "host:w1", since=NOW + H1, until=NOW + 3 * H1, auto_resume=False, reason=PauseReason.MANUAL
    )
    merged = merge(first, later)
    assert (merged.since, merged.until) == (first.since, None)
    assert first.mark == NOW
    assert merged.changed_at == later.since
    assert merged.mark != first.mark
    # Another newer pause moves it on again, though it ends sooner and changes nothing else.
    newest = _pause("host:w1", since=NOW + 2 * H1, until=NOW + 3 * H1, auto_resume=False)
    again = merge(merged, newest)
    assert again.mark == newest.since
    assert again.model_copy(update={"changed_at": merged.changed_at}) == merged


def test_a_replayed_pause_keeps_the_mark() -> None:
    pause = _pause("runner:claude", until=NOW + H1)
    assert merge(pause, pause) == pause
    merged = merge(pause, _pause("runner:claude", since=NOW + H1, until=NOW + 2 * H1))
    assert merge(merged, merged.model_copy(update={"changed_at": None})) == merged


@pytest.mark.parametrize("hours", [1, 3])  # it ends before, or after, the pause it is merged into
def test_a_pause_merged_in_before_changes_nothing_when_it_comes_again(hours: int) -> None:
    """A worker's result can be read twice: a resume with the mark from between must still pass."""
    held = _pause("runner:claude", until=NOW + 2 * H1)
    new = _pause("runner:claude", since=NOW + H1 / 2, until=NOW + hours * H1)
    merged = merge(held, new)
    assert merged.mark != held.mark
    assert merge(merged, new) == merged


def test_an_envelope_of_the_version_before_reads_merges_and_is_written_back() -> None:
    stored = {
        "schema": "torca.pauses/1",
        "installation": "inst01",
        "pauses": [
            {
                "scope": "host:w1",
                "reason": "manual",
                "since": "2026-12-16T10:00:00Z",
                "until": None,
                "set_by": "cloud:mem_1",
                "auto_resume": False,
                "note": "",
            }
        ],
    }
    envelope = PausesEnvelope.model_validate(stored)
    [old] = envelope.pauses
    assert old.changed_at is None  # missing: never merged
    assert old.mark == NOW
    # Untouched, it is written back as it was read.
    assert envelope.model_dump(mode="json", by_alias=True)["pauses"] == stored["pauses"]

    later = _pause("host:w1", since=NOW + H1, until=NOW + 2 * H1, auto_resume=False)
    written = envelope.model_copy(update={"pauses": add_pause(envelope.pauses, later)})
    wire = written.model_dump(mode="json", by_alias=True)
    assert wire["pauses"][0]["changed_at"] == "2026-12-16T11:00:00Z"
    [back] = PausesEnvelope.model_validate(wire).pauses
    assert (back.mark, back.until) == (NOW + H1, None)

    # A worker of the version before reads it with this same model minus the field: its
    # ``extra="ignore"`` drops ``changed_at``.
    assert Pause.model_config.get("extra") == "ignore"
