"""Outcome classification for runners that start a command-line agent (SPEC §5.2).

A command-line agent gives torca only an exit code, a timeout flag and its output. :func:`classify`
turns those into an :class:`~torca.plugins.Outcome` by fixed rules, in this order:

1. ``timeout``: torca stopped the process at the time limit.
2. ``auth_expired``: the output matches an ``[[auth]]`` pattern.
3. ``quota_exhausted``: the output matches a ``[[quota]]`` pattern.
4. ``infra_failure``: the output matches an ``[[infra]]`` pattern, the command could not be run
   (exit 126 or 127), or the process was ended by a signal that was not torca's timeout.
5. ``task_failed``: any other exit code but 0.
6. ``success``: exit code 0.

Patterns are only tried when the command failed (exit code not 0), so that an agent that prints,
say, the text of a rate-limit error while working does not turn a good run into a pause. They are
tried on the last :data:`MATCH_CHARS` characters of the output.

The patterns of runner type ``<type>`` are in ``torca_runner_shell/patterns/<type>.toml``::

    version = 1

    [[auth]]
    id = "not_logged_in"
    regex = "not logged in"

Each of ``[[auth]]``, ``[[quota]]`` and ``[[infra]]`` is a list of tables with an ``id`` (unique in
the file) and a ``regex`` (Python syntax, matched case-insensitively, ``^``/``$`` per line).

:func:`parse_reset` reads when a provider limit lifts from free text.
"""

from __future__ import annotations

import functools
import re
import tomllib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib import resources
from typing import Any

from torca.plugins import Outcome

__all__ = [
    "MATCH_CHARS",
    "Pattern",
    "PatternError",
    "PatternTable",
    "classify",
    "load_patterns",
    "parse_reset",
]

MATCH_CHARS = 8 * 1024
"""Patterns are matched against this many characters at the end of the output."""

_KINDS = ("auth", "quota", "infra")
_TYPE = re.compile(r"[a-z][a-z0-9_]*")
_ID = re.compile(r"[a-z][a-z0-9_]*")
_NOT_RUN_EXIT = (126, 127)
"""Shell exit codes for "found but not executable" and "command not found"."""


class PatternError(ValueError):
    """A pattern table is missing or malformed."""


@dataclass(frozen=True)
class Pattern:
    """One named regular expression of a pattern table."""

    id: str
    regex: re.Pattern[str]


@dataclass(frozen=True)
class PatternTable:
    """The patterns of one runner type, by kind."""

    version: int
    auth: tuple[Pattern, ...] = ()
    quota: tuple[Pattern, ...] = ()
    infra: tuple[Pattern, ...] = ()

    def ids(self) -> list[tuple[str, str]]:
        """Every ``(kind, id)`` in the table, in file order."""
        return [(kind, p.id) for kind in _KINDS for p in getattr(self, kind)]


EMPTY = PatternTable(version=1)


@functools.cache
def load_patterns(type: str) -> PatternTable:
    """Read and compile ``torca_runner_shell/patterns/<type>.toml``.

    Raises :class:`PatternError` when the file is missing or malformed (unknown keys, a duplicate
    ``id``, an invalid regex).
    """
    if not _TYPE.fullmatch(type):
        raise PatternError(f"invalid runner type {type!r}")
    ref = resources.files("torca_runner_shell").joinpath("patterns", f"{type}.toml")
    try:
        data = tomllib.loads(ref.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise PatternError(f"no pattern table for runner type {type!r}") from None
    except tomllib.TOMLDecodeError as exc:
        raise PatternError(f"patterns/{type}.toml: {exc}") from None
    return parse_patterns(data, source=f"patterns/{type}.toml")


def parse_patterns(data: dict[str, Any], *, source: str = "patterns") -> PatternTable:
    """Build a :class:`PatternTable` from a parsed TOML document."""
    unknown = set(data) - {"version", *_KINDS}
    if unknown:
        raise PatternError(f"{source}: unknown keys {', '.join(sorted(unknown))}")
    version = data.get("version")
    if version != 1:
        raise PatternError(f"{source}: version must be 1, not {version!r}")
    seen: set[str] = set()
    tables: dict[str, tuple[Pattern, ...]] = {}
    for kind in _KINDS:
        entries = data.get(kind, [])
        if not isinstance(entries, list):
            raise PatternError(f"{source}: {kind} must be a list of tables ([[{kind}]])")
        compiled: list[Pattern] = []
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) != {"id", "regex"}:
                raise PatternError(f"{source}: each [[{kind}]] needs exactly id and regex")
            pid, regex = entry["id"], entry["regex"]
            if not isinstance(pid, str) or not _ID.fullmatch(pid):
                raise PatternError(f"{source}: invalid id {pid!r} in [[{kind}]]")
            if pid in seen:
                raise PatternError(f"{source}: duplicate id {pid!r}")
            seen.add(pid)
            if not isinstance(regex, str) or not regex:
                raise PatternError(f"{source}: [[{kind}]] {pid}: regex must be a non-empty string")
            try:
                compiled.append(Pattern(pid, re.compile(regex, re.IGNORECASE | re.MULTILINE)))
            except re.error as exc:
                raise PatternError(f"{source}: [[{kind}]] {pid}: {exc}") from None
        tables[kind] = tuple(compiled)
    return PatternTable(version=1, **tables)


def match(output_tail: str, patterns: PatternTable) -> tuple[str, str] | None:
    """The first ``(kind, id)`` whose pattern matches the end of ``output_tail``, in rule order."""
    text = output_tail[-MATCH_CHARS:]
    for kind in _KINDS:
        for p in getattr(patterns, kind):
            if p.regex.search(text):
                return kind, p.id
    return None


_BY_KIND = {
    "auth": Outcome.AUTH_EXPIRED,
    "quota": Outcome.QUOTA_EXHAUSTED,
    "infra": Outcome.INFRA_FAILURE,
}


def classify(
    exit_code: int | None,
    timed_out: bool,
    output_tail: str,
    patterns: PatternTable,
) -> tuple[Outcome, str]:
    """The outcome and a one-line detail for a finished command, by the fixed rules above.

    ``exit_code`` is ``None`` when the process was ended by a signal.
    """
    if timed_out:
        return Outcome.TIMEOUT, "the agent command was stopped at the time limit"
    if exit_code == 0:
        return Outcome.SUCCESS, "the agent command exited with 0"
    found = match(output_tail, patterns)
    if found is not None:
        kind, pid = found
        return _BY_KIND[kind], f"the agent output matched the {kind} pattern {pid!r}"
    if exit_code is None:
        return Outcome.INFRA_FAILURE, "the agent command was ended by a signal"
    if exit_code in _NOT_RUN_EXIT:
        return Outcome.INFRA_FAILURE, f"the agent command could not be run (exit {exit_code})"
    return Outcome.TASK_FAILED, f"the agent command exited with {exit_code}"


# ------------------------------------------------------------------------------------ reset time

_ISO = re.compile(
    r"\b(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)(?![\w:])"
)
_RETRY_AFTER = re.compile(r"\bretry[-_ ]after\s*[:=]\s*(\d+)\b", re.IGNORECASE)
_TRY_AGAIN = re.compile(
    r"\btry\s+again\s+in\s+(\d+(?:\.\d+)?)\s*"
    r"(s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?)\b",
    re.IGNORECASE,
)
_UNIT_S = {"s": 1, "m": 60, "h": 3600}


def parse_reset(text: str, now: datetime) -> datetime | None:
    """When a provider limit lifts, read from ``text``; ``None`` if it does not say.

    Understands, in this order: an ISO 8601 timestamp later than ``now`` (a timestamp without an
    offset is UTC), ``retry-after: N`` (seconds) and ``try again in N seconds|minutes|hours``.
    """
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    for m in _ISO.finditer(text):
        try:
            value = datetime.fromisoformat(m.group(1).replace(" ", "T"))
        except ValueError:
            continue
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        if value > now:
            return value
    retry = _RETRY_AFTER.search(text)
    if retry:
        return now + timedelta(seconds=int(retry.group(1)))
    again = _TRY_AGAIN.search(text)
    if again:
        factor = _UNIT_S[again.group(2)[0].lower()]
        return now + timedelta(seconds=float(again.group(1)) * factor)
    return None
