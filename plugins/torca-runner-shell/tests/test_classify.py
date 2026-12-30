"""Outcome classification for command-line runners (M1-E5-S1): rules, patterns, reset times."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from torca_runner_shell import classify as cli
from torca_runner_shell.classify import (
    PatternError,
    PatternTable,
    classify,
    load_patterns,
    parse_patterns,
    parse_reset,
)

from torca.model import Outcome

ROOT = Path(__file__).resolve().parents[1]
PATTERNS = ROOT / "src" / "torca_runner_shell" / "patterns"
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output"
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)

TABLE = parse_patterns(
    {
        "version": 1,
        "auth": [{"id": "a", "regex": "AUTHFAIL"}],
        "quota": [{"id": "q", "regex": "QUOTAHIT"}],
        "infra": [{"id": "i", "regex": "INFRADOWN"}],
    }
)
EVERYTHING = "AUTHFAIL QUOTAHIT INFRADOWN"


def test_rule_order() -> None:
    # timeout wins over everything, even exit 0 and every pattern
    assert classify(0, True, EVERYTHING, TABLE)[0] is Outcome.TIMEOUT
    assert classify(None, True, EVERYTHING, TABLE)[0] is Outcome.TIMEOUT
    # then auth > quota > infra
    assert classify(1, False, EVERYTHING, TABLE)[0] is Outcome.AUTH_EXPIRED
    assert classify(1, False, "QUOTAHIT INFRADOWN", TABLE)[0] is Outcome.QUOTA_EXHAUSTED
    assert classify(1, False, "INFRADOWN", TABLE)[0] is Outcome.INFRA_FAILURE
    # then the exit code
    assert classify(2, False, "nothing known", TABLE) == (
        Outcome.TASK_FAILED,
        "the agent command exited with 2",
    )
    assert classify(0, False, "", TABLE)[0] is Outcome.SUCCESS
    # patterns are matched case-insensitively and only on failure
    assert classify(1, False, "authfail", TABLE)[0] is Outcome.AUTH_EXPIRED
    assert classify(0, False, EVERYTHING, TABLE)[0] is Outcome.SUCCESS
    # a command that could not run, or a foreign signal, is infra
    assert classify(127, False, "", TABLE)[0] is Outcome.INFRA_FAILURE
    assert classify(126, False, "", TABLE)[0] is Outcome.INFRA_FAILURE
    assert classify(None, False, "", TABLE)[0] is Outcome.INFRA_FAILURE
    # only the end of the output counts
    old = "AUTHFAIL\n" + "x" * cli.MATCH_CHARS
    assert classify(1, False, old, TABLE)[0] is Outcome.TASK_FAILED
    # the detail names the pattern
    assert "'q'" in classify(1, False, "QUOTAHIT", TABLE)[1]


def _shipped() -> list[str]:
    return sorted(p.stem for p in PATTERNS.glob("*.toml"))


def test_shipped_tables_load() -> None:
    assert "shell" in _shipped()
    for type_ in _shipped():
        table = load_patterns(type_)
        assert table.ids(), type_


def test_every_pattern_has_fixture() -> None:
    missing = []
    for type_ in _shipped():
        table = load_patterns(type_)
        for kind, pid in table.ids():
            path = FIXTURES / type_ / f"{pid}.txt"
            if not path.is_file():
                missing.append(str(path.relative_to(ROOT)))
                continue
            # The fixture is classified by its own pattern, not an earlier one.
            assert cli.match(path.read_text(encoding="utf-8"), table) == (kind, pid), path
    assert missing == []


def test_shipped_patterns_leave_plain_failures_alone() -> None:
    table = load_patterns("shell")
    text = "Traceback (most recent call last):\nAssertionError: expected 3, got 4\n"
    assert classify(1, False, text, table)[0] is Outcome.TASK_FAILED


def test_reset_time_parsers() -> None:
    assert parse_reset("limit resets at 2026-12-17T18:30:00Z", NOW) == datetime(
        2026, 12, 17, 18, 30, tzinfo=UTC
    )
    assert parse_reset("resets 2026-12-17 14:00:00+01:00", NOW) == datetime(
        2026, 12, 17, 13, 0, tzinfo=UTC
    )
    # a timestamp without an offset is UTC; one in the past (a log prefix) is skipped
    assert parse_reset("2026-12-17T11:00:00 error; resets 2026-12-17T13:00", NOW) == datetime(
        2026, 12, 17, 13, 0, tzinfo=UTC
    )
    assert parse_reset("Retry-After: 120", NOW) == NOW + timedelta(seconds=120)
    assert parse_reset("retry_after=5", NOW) == NOW + timedelta(seconds=5)
    assert parse_reset("Please try again in 45 minutes.", NOW) == NOW + timedelta(minutes=45)
    assert parse_reset("try again in 2 hours", NOW) == NOW + timedelta(hours=2)
    assert parse_reset("try again in 30s", NOW) == NOW + timedelta(seconds=30)
    assert parse_reset("rate limited", NOW) is None
    assert parse_reset("try again later", NOW) is None
    # a naive now is read as UTC
    assert parse_reset("Retry-After: 1", NOW.replace(tzinfo=None)) == NOW + timedelta(seconds=1)


@pytest.mark.parametrize(
    "data",
    [
        {"version": 2},
        {"version": 1, "extra": []},
        {"version": 1, "auth": {"id": "a", "regex": "x"}},
        {"version": 1, "auth": [{"id": "a"}]},
        {"version": 1, "auth": [{"id": "A-1", "regex": "x"}]},
        {"version": 1, "auth": [{"id": "a", "regex": "("}]},
        {"version": 1, "auth": [{"id": "a", "regex": "x"}], "infra": [{"id": "a", "regex": "y"}]},
    ],
)
def test_bad_tables_are_refused(data: dict[str, object]) -> None:
    with pytest.raises(PatternError):
        parse_patterns(data)


def test_unknown_type() -> None:
    with pytest.raises(PatternError, match="no pattern table"):
        load_patterns("no_such_runner")
    with pytest.raises(PatternError, match="invalid"):
        load_patterns("../shell")


def test_empty_table() -> None:
    assert parse_patterns({"version": 1}) == PatternTable(version=1)
