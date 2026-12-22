"""The merger's decisions (``docs/merger.md``): pure functions of the rows, the snapshot and the
clock. The reconcile step :mod:`torca.core.steps.merger` reads, calls these, writes and calls the
forge; nothing here reads the store or the forge.

- :func:`find_proof`: a ticket's test proof of exactly the pull request's head commit, from its
  ``job.finished`` events.
- :func:`judge`: the state an entry should have now (``waiting`` with the first reason it waits,
  ``ready`` or ``conflict``), checking the requirements in a fixed order.
- :func:`merge_order`, :func:`round_open`, :func:`merge_message`: which ready entries merge in
  this pass, and the merge commit's text.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from torca.config.schema import MergerConfig
from torca.forges import in_prefix, outside_text
from torca.landing import glob_matches
from torca.merger_model import EntryKind, EntryState, LaneState
from torca.merger_store import Entry, Lane, Proof
from torca.plugins import OpenPull

__all__ = [
    "APPROVED_LABEL",
    "HEAD_TESTS",
    "RED_STATES",
    "Judged",
    "PathsCheck",
    "ProofCheck",
    "Reason",
    "TicketView",
    "commands_digest",
    "find_proof",
    "held_detail",
    "held_files",
    "judge",
    "merge_message",
    "merge_order",
    "round_open",
    "untested",
]

APPROVED_LABEL = "approved"
"""The label that counts as an approval (as the batch train's)."""

HEAD_TESTS = True
"""Whether the base head is tested, so that merged entries get a verdict and ``max_untested`` is
in force."""

RED_STATES = frozenset({LaneState.RED, LaneState.BISECTING, LaneState.FIXING})
"""Lane states in which the head is red."""


class Reason:
    """The reasons an entry waits, in the order they are checked."""

    PAUSED = "paused"
    HELD = "held by a person"
    WRONG_BASE = "wrong base"
    DRAFT_FAILED = "draft: verify failed"
    DRAFT = "draft"
    VERIFY_FAILED = "verify failed for this head"
    NO_TICKET = "no ticket"
    NO_PROOF = "no test proof for this head"
    OLD_PROOF = "the last verify names no commit (older torca): run the ticket again"
    CHECKS_PENDING = "checks pending"
    CHECKS_FAILED = "checks failed"
    CHECKS_UNKNOWN = "checks unknown"
    NOT_APPROVED = "not approved"
    CONFLICT = "conflict"
    MERGEABLE_UNKNOWN = "mergeable not known yet"
    UNKNOWN_AUTHOR = "commit by an unknown author"
    AUTHORS_UNKNOWN = "commit authors not known"
    BASE_RED = "base is red"
    MAX_UNTESTED = "max_untested reached"
    NEXT_ROUND = "waits for the next round"
    HEAD_MOVED = "head moved before the merge: proof void"
    WORKFLOW = "changes workflow files: merge it by hand"
    HELD_PATHS = "changes held paths"
    FILES_UNKNOWN = "changed files not known"
    LEFT = "no longer open"
    NOT_IN_BASE = "merged, but the base branch went back: it is not in it any more"
    NEW_HEAD = "new head"


@dataclass(frozen=True)
class TicketView:
    """The ``in_review`` torca ticket of a head branch, with what its newest run proved."""

    id: int
    proof: ProofCheck
    fix: bool = False
    """A fix ticket of the merger: its pull request merges while the base is red, first."""


@dataclass(frozen=True)
class ProofCheck:
    """What the newest ``job.finished`` of a branch says about one head commit.

    ``proof`` set: verify ran and passed on exactly that commit. ``failed``: verify ran and
    failed on it (never merged). Neither: no run of this commit, or verify did not run.
    ``unnamed``: the newest run does not say which commit it tested (torca before the merger); a
    failed one still counts as failed, a passed one proves nothing."""

    proof: Proof | None = None
    failed: bool = False
    unnamed: bool = False


@dataclass(frozen=True)
class Judged:
    """What an entry should be now."""

    state: EntryState
    reason: str = ""
    kind: EntryKind = EntryKind.FOREIGN
    ticket_id: int | None = None
    proof: Proof | None = None
    detail: str = ""
    """More about the reason (the held files)."""
    ask: bool = False
    """A person is told: nothing but a release lets it go (:class:`PathsCheck`)."""


@dataclass(frozen=True)
class PathsCheck:
    """Whether the changed files of a head let it merge without a person (``hold_paths``).

    ``reason`` empty: free (no held file, or a person released this head). ``ask``: only a
    person can let it go, so one is told; False for a read that is tried again."""

    reason: str = ""
    detail: str = ""
    ask: bool = False


HELD_SHOWN = 5
"""Held files named in an entry's detail."""


def held_files(paths: Iterable[str], patterns: Sequence[str]) -> list[str]:
    """The files of ``paths`` that ``patterns`` hold, in their order and without duplicates.

    For each file the last pattern that matches it decides: a plain one holds it, one that starts
    with ``!`` takes it out again. Patterns are :func:`torca.landing.glob_matches` globs."""
    rules = [(p.startswith("!"), p.removeprefix("!").lstrip("/")) for p in patterns]
    held: list[str] = []
    for path in dict.fromkeys(paths):
        verdict = False
        for negated, glob in rules:
            if glob_matches(glob, path):
                verdict = not negated
        if verdict:
            held.append(path)
    return held


def held_detail(held: Sequence[str]) -> str:
    """The first :data:`HELD_SHOWN` held files, for an entry's detail."""
    shown = ", ".join(held[:HELD_SHOWN])
    more = len(held) - HELD_SHOWN
    return outside_text(f"{shown} (+{more} more)" if more > 0 else shown, 300)


def commands_digest(commands: Sequence[str]) -> str:
    """A short digest of the verify commands a proof was made with."""
    return hashlib.sha256("\n".join(commands).encode()).hexdigest()[:16]


def find_proof(
    events: Iterable[tuple[str | None, datetime, dict[str, object]]],
    branch: str,
    head_sha: str,
    commands: Sequence[str],
) -> ProofCheck:
    """The proof of ``head_sha`` from a ticket's ``job.finished`` events ``(job_key, ts, data)``,
    oldest first. Only the newest event of ``branch`` counts: a later run supersedes an earlier
    proof, and a head that moved since has none."""
    newest = None
    for job_key, ts, data in events:
        if data.get("branch") == branch:
            newest = (job_key, ts, data)
    if newest is None:
        return ProofCheck()
    job_key, ts, data = newest
    if not data.get("commit") and data.get("verify_ran"):
        return ProofCheck(failed=not data.get("verify_passed"), unnamed=True)
    if not head_sha or data.get("commit") != head_sha or not data.get("verify_ran"):
        return ProofCheck()
    if not data.get("verify_passed"):
        return ProofCheck(failed=True)
    proof = Proof(
        job_key=job_key or "",
        commit=head_sha,
        commands_digest=commands_digest(commands),
        passed=len(commands),
        host=outside_text(str(data.get("host") or ""), 100),
        at=ts,
    )
    return ProofCheck(proof=proof)


def untested(entries: Iterable[Entry]) -> int:
    """Merged entries that are in the base branch and have no verdict yet."""
    return sum(1 for e in entries if e.state is EntryState.MERGED and not e.reason)


def round_open(lane: Lane | None, interval_s: int, now: datetime) -> bool:
    """Whether a merge round may start now (``interval`` since the last one)."""
    if interval_s <= 0 or lane is None or lane.last_round_at is None:
        return True
    return now - lane.last_round_at >= timedelta(seconds=interval_s)


def judge(
    pull: OpenPull,
    *,
    settings: MergerConfig,
    branch_prefix: str,
    lane: Lane | None,
    ticket: TicketView | None,
    authors_ok: Callable[[], bool | None] | None,
    untested_count: int,
    round_is_open: bool,
    base_red: bool | None = None,
    paths: Callable[[], PathsCheck] | None = None,
) -> Judged:
    """The state of the entry of ``pull`` (whose base is the lane's) now. Pure.

    The first failed requirement is the reason: paused · draft (verify failed) · a failed verify
    of this head · no ticket · no proof · checks · approval · conflict · commit authors · base red ·
    ``max_untested`` · the next round. A conflict is the state ``conflict``, not a reason, so the
    landing actions can take it over. ``authors_ok`` is called last of the checks of the pull
    request itself, only when every earlier one passed (it may read git): None means it could
    not tell. A failed verify of this head is never merged, whatever ``require`` says.

    The pull request of a fix ticket skips the last three (base red, ``max_untested``, the
    round): it is what makes the base pass. ``base_red``: whether the base is red now (None: the
    lane's state says).

    ``paths`` (with ``hold_paths``) is called last, only for a pull request that would be ready
    otherwise: it may read the changed files from the forge.
    """
    work = ticket is not None and in_prefix(pull.head, branch_prefix)
    fix = work and ticket is not None and ticket.fix
    kind = EntryKind.FIX if fix else EntryKind.WORK if work else EntryKind.FOREIGN
    tid = ticket.id if ticket is not None and work else None
    check = ticket.proof if ticket is not None and work else ProofCheck()

    def waiting(reason: str) -> Judged:
        return Judged(EntryState.WAITING, reason, kind, tid, check.proof)

    require = set(settings.require)
    if lane is not None and lane.paused:
        return waiting(Reason.PAUSED)
    if pull.draft:
        # A result that names no commit may be of an older head: no reason to rebuild for it.
        failed = check.failed and not check.unnamed
        return waiting(Reason.DRAFT_FAILED if failed else Reason.DRAFT)
    if check.failed:
        return waiting(Reason.OLD_PROOF if check.unnamed else Reason.VERIFY_FAILED)
    if "ticket" in require and tid is None:
        return waiting(Reason.NO_TICKET)
    if "proof" in require and check.proof is None:
        return waiting(Reason.OLD_PROOF if check.unnamed else Reason.NO_PROOF)
    if "checks" in require and pull.checks != "green":
        reason = {
            "red": Reason.CHECKS_FAILED,
            "pending": Reason.CHECKS_PENDING,
            "none": Reason.CHECKS_PENDING,
        }.get(pull.checks, Reason.CHECKS_UNKNOWN)
        return waiting(reason)
    if "approved" in require and not (
        APPROVED_LABEL in pull.labels or pull.review_decision == "approved"
    ):
        return waiting(Reason.NOT_APPROVED)
    if pull.mergeable == "conflict":
        return Judged(EntryState.CONFLICT, Reason.CONFLICT, kind, tid, check.proof)
    if pull.mergeable != "clean":
        return waiting(Reason.MERGEABLE_UNKNOWN)
    if authors_ok is not None:
        ok = authors_ok()
        if ok is None:
            return waiting(Reason.AUTHORS_UNKNOWN)
        if not ok:
            return waiting(Reason.UNKNOWN_AUTHOR)

    def ready() -> Judged:
        if paths is not None:
            held = paths()
            if held.reason:
                return Judged(
                    EntryState.WAITING, held.reason, kind, tid, check.proof, held.detail, held.ask
                )
        return Judged(EntryState.READY, "", kind, tid, check.proof)

    if fix:
        return ready()
    red = base_red if base_red is not None else lane is not None and lane.state in RED_STATES
    if settings.while_red == "hold" and red:
        return waiting(Reason.BASE_RED)
    if HEAD_TESTS and untested_count >= settings.max_untested:
        return waiting(Reason.MAX_UNTESTED)
    if not round_is_open:
        return waiting(Reason.NEXT_ROUND)
    return ready()


def merge_order(entries: Iterable[Entry]) -> list[Entry]:
    """Ready entries: fixes first, then oldest first (first seen, then pull request number)."""
    ready = [e for e in entries if e.state is EntryState.READY]
    return sorted(ready, key=lambda e: (e.kind is not EntryKind.FIX, e.first_seen_at, e.pr_number))


def merge_message(entry: Entry) -> tuple[str, str]:
    """The merge commit's title and message. The message carries the proof, so every merged pull
    request says what tested it."""
    title = outside_text(f"Merge pull request #{entry.pr_number}: {entry.title}")
    proof = entry.proof
    if proof is None:
        return title, "Merged by torca without a test proof (not required for this project)."
    noun = "command" if proof.passed == 1 else "commands"
    when = proof.at.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    return title, (
        f"Verified by torca: {proof.passed} {noun} passed at {proof.commit[:7]}"
        f" (job {proof.job_key}, {when})"
    )
