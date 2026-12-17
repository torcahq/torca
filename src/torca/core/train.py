"""The batch landing train: land every approved result with one test run per batch.

See ``docs/gate.md``.

A gate in ``mode = "batch"`` does not merge results one at a time. Each pass of :class:`Train`:

1. takes the approved results whose head has not already failed (failures are remembered by head
   commit, event ``gate.batch_red``, so a new push is tried again), in order: priority (highest
   first), then age, then ticket id; at most ``max_batch`` of them;
2. drops a result whose commits carry an e-mail outside the project's ``allowed_emails`` (the
   identity guard; remembered like a failure);
3. builds the **candidate**: the base plus every result as a ``--no-ff`` merge commit, in order. A
   result that conflicts is left out; the rest go on. When it also conflicts built alone on the
   base, it is handed to the landing actions (R2-LAND-ACT) as a ``landing.conflict``; when it
   conflicts only with another result of the batch, it waits for the next pass;
4. tests the candidate once. Green: the base is fast-forwarded to it (never forced) and each
   result reaches ``done`` through the normal reconcile path. Red: the set is split in halves,
   both halves are tested at once, and the search recurses into the red halves until the failing
   results are found; they stay in review with the failure. The largest passing set lands after
   one confirming run of it;
5. if the base moved meanwhile (or the push is refused as not a fast-forward), the candidate is
   rebuilt on the new tip and tested again, at most :data:`MAX_REBUILDS` times per pass.

Test results are remembered by **candidate key**, a digest of the project, the base commit and the
``(ticket, head)`` pairs, so a pass is a pure function of the queue, the base and the results known
so far. With a tester that answers later (a job on a worker, :mod:`torca.core.train_jobs`), a pass
submits what it needs, returns ``pending``, and a later pass carries on where it stopped; a test
is never run twice for the same candidate.

Events: ``gate.batch_started``, ``gate.batch_landed`` and ``gate.batch_failed`` (with the ticket
ids), ``gate.batch_red`` per failed result and head, ``gate.batch_submitted`` and
``gate.batch_tested`` per candidate, ``gate.batch_test_lost`` per test run that ended without a
verdict (it is started again, at most :data:`TEST_TRIES` times).
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol

from torca.contracts.jobresult import JobResult
from torca.model import Outcome
from torca.store import Store

__all__ = [
    "FAILED_EVENT",
    "LANDED_EVENT",
    "LOST_EVENT",
    "MAX_REBUILDS",
    "RED_EVENT",
    "STARTED_EVENT",
    "SUBMITTED_EVENT",
    "TESTED_EVENT",
    "TEST_TRIES",
    "TRAIN_TRACKER",
    "Build",
    "Candidate",
    "Result",
    "Tester",
    "Train",
    "TrainGit",
    "TrainOutcome",
    "candidate_key",
    "candidate_order",
    "failed_heads",
    "record_lost",
    "record_report",
    "record_tested",
    "tested",
]

_log = logging.getLogger(__name__)

STARTED_EVENT = "gate.batch_started"
"""A candidate was built and its test started (``data``: ``tickets``, ``base``, ``key``)."""
LANDED_EVENT = "gate.batch_landed"
"""The base was fast-forwarded to a tested candidate (``data``: ``tickets``, ``commit``)."""
FAILED_EVENT = "gate.batch_failed"
"""The train found failing results (``data``: ``tickets``, ``base``)."""
RED_EVENT = "gate.batch_red"
"""One result failed at this head (``data``: ``head``, ``reason``); skipped until a new push."""
SUBMITTED_EVENT = "gate.batch_submitted"
"""The test of one candidate was started (``data``: ``key``, ``commit``, ``branch``)."""
TESTED_EVENT = "gate.batch_tested"
"""The test result of one candidate (``data``: ``key``, ``passed``, ``detail``)."""

LOST_EVENT = "gate.batch_test_lost"
"""A test run of one candidate ended without a verdict (``data``: ``key``, ``run``)."""

TRAIN_TRACKER = "train"
"""The tracker part of a test job's key (``torca:<installation>:train:<project>.<key>:r<n>``)."""

MAX_REBUILDS = 3
"""How often one pass rebuilds the candidate on a base that moved."""
TEST_TRIES = 3
"""How often the test of one candidate is started before it counts as failed."""


@dataclass(frozen=True)
class Result:
    """One approved result waiting for the train."""

    ticket: int
    branch: str
    head: str
    """The commit the result branch points at."""
    priority: int = 50
    since: datetime | None = None
    """When it became ready to land (its promotion, else the ticket's creation)."""


@dataclass(frozen=True)
class Build:
    """A built candidate: ``ok`` with its ``branch`` and ``commit``, or the ticket that conflicts
    (``conflict_ticket``) and the conflicting ``files``."""

    ok: bool
    branch: str | None = None
    commit: str | None = None
    conflict_ticket: int | None = None
    files: tuple[str, ...] = ()


@dataclass(frozen=True)
class Candidate:
    """A set of results on one base, under its key."""

    key: str
    base: str
    results: tuple[Result, ...]

    @property
    def tickets(self) -> list[int]:
        return [r.ticket for r in self.results]


class TrainGit(Protocol):
    """The git side of the train (:mod:`torca.core.train_jobs` for torca repos)."""

    def base_head(self) -> str:
        """Fetch the base branch and return its commit."""
        ...

    def build(self, name: str, base: str, results: Sequence[Result]) -> Build:
        """Merge ``results`` in order onto ``base`` as the candidate branch ``name``."""
        ...

    def refused_commits(self, base: str, result: Result) -> int:
        """How many commits of ``result`` carry an e-mail outside ``allowed_emails``."""
        ...

    def push(self, base: str, commit: str) -> bool:
        """Fast-forward the base from ``base`` to ``commit``; False when the base moved."""
        ...


class Tester(Protocol):
    """Runs the test commands on a candidate. The result is read from the store
    (:func:`tested`); a tester may answer at once or in a later pass."""

    def submit(self, candidate: Candidate, build: Build, run: int) -> None:
        """Start test run ``run`` of ``build``; :func:`record_tested` records its result (or
        :func:`record_lost` a run without one)."""
        ...


@dataclass
class TrainOutcome:
    """What one pass did."""

    state: Literal["idle", "pending", "landed", "failed", "base_moved"] = "idle"
    landed: list[int] = field(default_factory=list)
    failed: list[int] = field(default_factory=list)
    left_out: list[int] = field(default_factory=list)
    """Left out for a conflict with the base and handed to the landing actions."""
    deferred: list[int] = field(default_factory=list)
    """Left out for a conflict with another result of the batch only; tried in the next pass."""
    refused: list[int] = field(default_factory=list)
    commit: str | None = None


def candidate_order(results: Sequence[Result]) -> list[Result]:
    """Highest priority first, then oldest, then lowest ticket id."""
    return sorted(
        results,
        key=lambda r: (-r.priority, r.since.timestamp() if r.since else 0.0, r.ticket),
    )


def candidate_key(project: str, base: str, results: Sequence[Result]) -> str:
    """The key test results are remembered by: the project, the base and every result's head."""
    text = "\n".join([project, base, *(f"{r.ticket}:{r.head}" for r in results)])
    return hashlib.sha256(text.encode()).hexdigest()[:20]


def _tested_key(project: str, key: str) -> str:
    return f"{TESTED_EVENT}:{project}:{key}"


def tested(store: Store, project: str, key: str) -> bool | None:
    """The recorded test result of candidate ``key``; None when there is none yet."""
    with store.read() as db:
        row = db.execute(
            "SELECT json_extract(data_json, '$.passed') FROM events WHERE dedup_key = ?",
            (_tested_key(project, key),),
        ).fetchone()
    return None if row is None else bool(row[0])


def record_tested(store: Store, project: str, key: str, passed: bool, detail: str = "") -> bool:
    """Record the test result of candidate ``key`` (once); True when it is new."""
    return store.append_event(
        TESTED_EVENT,
        dedup_key=_tested_key(project, key),
        data={"project": project, "key": key, "passed": passed, "detail": detail[:2000]},
    )


def _submitted(store: Store, project: str, key: str) -> dict[str, Any] | None:
    """The data of the latest ``gate.batch_submitted`` of candidate ``key`` (with its ``run``)."""
    with store.read() as db:
        row = db.execute(
            "SELECT data_json FROM events WHERE type = ? AND dedup_key LIKE ? ORDER BY id DESC",
            (SUBMITTED_EVENT, f"{SUBMITTED_EVENT}:{project}:{key}:r%"),
        ).fetchone()
    if row is None:
        return None
    data = json.loads(row[0] or "{}")
    return data if isinstance(data, dict) else {}


def record_lost(store: Store, project: str, key: str, run: int, detail: str = "") -> bool:
    """Record that test run ``run`` of candidate ``key`` ended without a verdict (declined, lost,
    an infrastructure failure); the next pass starts it again, up to :data:`TEST_TRIES` times."""
    return store.append_event(
        LOST_EVENT,
        dedup_key=f"{LOST_EVENT}:{project}:{key}:r{run}",
        data={"project": project, "key": key, "run": run, "detail": detail[:2000]},
    )


def _lost(store: Store, project: str, key: str) -> int:
    with store.read() as db:
        row = db.execute(
            "SELECT COUNT(*) FROM events WHERE type = ? AND dedup_key LIKE ?",
            (LOST_EVENT, f"{LOST_EVENT}:{project}:{key}:r%"),
        ).fetchone()
    return int(row[0])


VERIFY_FAILED_DETAIL = "verify failed"
"""The detail of a job whose verify failed with ``on_fail = "fail"``
(:func:`torca.core.job.publish`)."""


def _verdict(result: JobResult) -> bool | None:
    """Green, red, or None for a run without a verdict (see :func:`record_report`)."""
    if result.outcome is Outcome.SUCCESS:
        return True
    if result.outcome is Outcome.TIMEOUT:
        return False
    if result.outcome is Outcome.TASK_FAILED and (
        result.detail == VERIFY_FAILED_DETAIL or (result.verify.ran and not result.verify.passed)
    ):
        return False
    return None


def record_report(store: Store, item_id: str, run: int, result: JobResult) -> None:
    """Record the result of a test job (``item_id`` is ``<project>.<key>``).

    ``success`` is green; ``timeout`` and a ``task_failed`` whose verify failed (the test) are red.
    Any other outcome is a run without a verdict, started again by the next pass: that includes a
    ``task_failed`` that is not a test failure (a deny-glob or identity refusal, a refused
    workflow push, a merge-runner failure), which says nothing about the results.
    """
    project, _, key = item_id.rpartition(".")
    if not project or not key:
        _log.warning("train: test job %s has no project and key", result.job_key)
        return
    verdict = _verdict(result)
    if verdict is None:
        record_lost(store, project, key, run, f"{result.outcome.value}: {result.detail}")
    else:
        record_tested(store, project, key, verdict, result.detail)


def failed_heads(store: Store, tickets: Sequence[int]) -> set[tuple[int, str]]:
    """``(ticket, head)`` of each result the train found failing (event ``gate.batch_red``)."""
    found: set[tuple[int, str]] = set()
    for ticket in tickets:
        for event in store.list_events(ticket):
            if event.type == RED_EVENT:
                found.add((ticket, str(event.data.get("head"))))
    return found


class Train:
    """One project's train. ``on_red(result, reason)`` tells the ticket it failed;
    ``on_conflict(result, base, files)`` hands a left-out result to the landing actions."""

    def __init__(
        self,
        project: str,
        git: TrainGit,
        tester: Tester,
        store: Store,
        *,
        max_batch: int = 12,
        on_red: Callable[[Result, str], None] | None = None,
        on_conflict: Callable[[Result, str, Sequence[str]], None] | None = None,
    ) -> None:
        self.project = project
        self.git = git
        self.tester = tester
        self.store = store
        self.max_batch = max_batch
        self.on_red = on_red or (lambda _r, _why: None)
        self.on_conflict = on_conflict or (lambda _r, _b, _f: None)
        self.tests = 0
        """How many tests this object started."""
        self._known: dict[str, Candidate] = {}

    # ------------------------------------------------------------------------------------ pass

    def run(self, results: Sequence[Result]) -> TrainOutcome:
        """One pass over ``results`` (the approved ones); see the module docstring."""
        out = TrainOutcome()
        red = failed_heads(self.store, [r.ticket for r in results])
        queue = [r for r in candidate_order(results) if (r.ticket, r.head) not in red]
        for _ in range(MAX_REBUILDS + 1):
            if not queue:
                return out
            base = self.git.base_head()
            queue = self._guard(base, queue, out)
            included = self._build_candidate(base, queue[: self.max_batch], out)
            queue = [r for r in queue if r.ticket not in out.left_out + out.deferred]
            if not included:
                return out
            top = self._candidate(base, included)
            self.store.append_event(
                STARTED_EVENT,
                dedup_key=f"{STARTED_EVENT}:{self.project}:{top.key}",
                data={
                    "project": self.project,
                    "tickets": top.tickets,
                    "base": base,
                    "key": top.key,
                },
            )
            found = self._find(top)
            if found is None:
                out.state = "pending"
                return out
            good, bad = found
            if bad:
                self._red(base, bad, "the batch test failed with this result", out)
                queue = [r for r in queue if r not in bad]
            land = self._land_set(base, top, good)
            if land is None:
                out.state = "pending"
                return out
            if not land.results:
                out.state = "failed"
                return out
            commit = self._commit_of(land)
            if self.git.base_head() != base or commit is None or not self.git.push(base, commit):
                _log.info("train %s: the base moved during the test; rebuilding", self.project)
                out.state = "base_moved"
                continue
            out.state, out.commit, out.landed = "landed", commit, land.tickets
            self.store.append_event(
                LANDED_EVENT,
                dedup_key=f"{LANDED_EVENT}:{self.project}:{land.key}",
                data={
                    "project": self.project,
                    "tickets": land.tickets,
                    "commit": commit,
                    "base": base,
                },
            )
            _log.info("train %s: landed %s at %s", self.project, land.tickets, commit)
            return out
        return out

    # --------------------------------------------------------------------------------- helpers

    def _candidate(self, base: str, results: Sequence[Result]) -> Candidate:
        key = candidate_key(self.project, base, results)
        cand = self._known.setdefault(key, Candidate(key, base, tuple(results)))
        return cand

    def _guard(self, base: str, queue: list[Result], out: TrainOutcome) -> list[Result]:
        kept = []
        for r in queue:
            refused = self.git.refused_commits(base, r)
            if not refused:
                kept.append(r)
                continue
            reason = f"{refused} commit(s) by an e-mail outside allowed_emails"
            self._remember(r, base, reason)
            out.refused.append(r.ticket)
        return kept

    def _build_candidate(self, base: str, results: list[Result], out: TrainOutcome) -> list[Result]:
        """``results`` without the ones that conflict, each left-out one handed on."""
        included = list(results)
        while included:
            cand = self._candidate(base, included)
            build = self.git.build(_branch_name(cand), base, included)
            if build.ok:
                return included
            bad = next((r for r in included if r.ticket == build.conflict_ticket), None)
            if bad is None:
                raise RuntimeError(f"the build named an unknown ticket {build.conflict_ticket}")
            first = included[0] is bad  # merged first: it conflicts with the base itself
            included.remove(bad)
            if not first:
                alone = self.git.build(
                    f"train-{candidate_key(self.project, base, [bad])}", base, [bad]
                )
                if alone.ok:
                    # It conflicts only with another result of this batch: not a conflict with
                    # the base, so it waits for the next pass instead of the landing actions.
                    out.deferred.append(bad.ticket)
                    _log.info(
                        "train %s: ticket %s conflicts with the batch; next pass",
                        self.project,
                        bad.ticket,
                    )
                    continue
            out.left_out.append(bad.ticket)
            _log.info("train %s: ticket %s conflicts; left out", self.project, bad.ticket)
            self.on_conflict(bad, base, build.files)
        return included

    def _test(self, cand: Candidate) -> bool | None:
        """The result of ``cand``'s test; starts it when it was never started."""
        result = tested(self.store, self.project, cand.key)
        if result is not None:
            return result
        sent = _submitted(self.store, self.project, cand.key)
        run = 1
        if sent is not None:
            lost = _lost(self.store, self.project, cand.key)
            if lost < int(sent.get("run", 1)):
                return None  # still running
            if lost >= TEST_TRIES:
                detail = f"the test did not finish in {lost} tries"
                record_tested(self.store, self.project, cand.key, False, detail)
                return False
            run = lost + 1
        build = self.git.build(_branch_name(cand), cand.base, cand.results)
        if not build.ok:  # a subset of a clean candidate that does not merge on its own
            record_tested(self.store, self.project, cand.key, False, "the subset does not merge")
            return False
        self.store.append_event(
            SUBMITTED_EVENT,
            dedup_key=f"{SUBMITTED_EVENT}:{self.project}:{cand.key}:r{run}",
            data={
                "project": self.project,
                "key": cand.key,
                "run": run,
                "commit": build.commit,
                "branch": build.branch,
                "base": cand.base,
                "tickets": cand.tickets,
            },
        )
        self.tests += 1
        self.tester.submit(cand, build, run)
        return tested(self.store, self.project, cand.key)

    def _find(self, cand: Candidate) -> tuple[list[Result], list[Result]] | None:
        """``(passing, failing)`` results of ``cand`` by halving; None while a test is pending."""
        passed = self._test(cand)
        if passed is None:
            return None
        if passed:
            return list(cand.results), []
        if len(cand.results) == 1:
            return [], list(cand.results)
        mid = (len(cand.results) + 1) // 2
        halves = [
            self._candidate(cand.base, cand.results[:mid]),
            self._candidate(cand.base, cand.results[mid:]),
        ]
        for half in halves:  # both halves start before either result is awaited
            self._test(half)
        found = [self._find(half) for half in halves]
        if found[0] is None or found[1] is None:
            return None
        return found[0][0] + found[1][0], found[0][1] + found[1][1]

    def _land_set(self, base: str, top: Candidate, good: list[Result]) -> Candidate | None:
        """The set to land: ``good`` after one confirming run, else the largest set already
        tested green on this base. None while the confirming run is pending."""
        if not good:
            return Candidate("", base, ())
        cand = self._candidate(base, good)
        passed = self._test(cand)
        if passed is None:
            return None
        if passed:
            return cand
        greens = [
            c
            for c in self._known.values()
            if c.base == base and c.results and tested(self.store, self.project, c.key)
        ]
        order = [r.ticket for r in top.results]
        best = max(
            greens,
            key=lambda c: (len(c.results), -order.index(c.results[0].ticket)),
            default=None,
        )
        return best or Candidate("", base, ())

    def _commit_of(self, cand: Candidate) -> str | None:
        data = _submitted(self.store, self.project, cand.key)
        commit = data.get("commit") if data else None
        return str(commit) if commit else None

    def _red(self, base: str, bad: list[Result], reason: str, out: TrainOutcome) -> None:
        tickets = [r.ticket for r in bad]
        self.store.append_event(
            FAILED_EVENT,
            dedup_key=f"{FAILED_EVENT}:{self.project}:{base}:"
            + ",".join(f"{r.ticket}@{r.head}" for r in bad),
            data={"project": self.project, "tickets": tickets, "base": base},
        )
        for r in bad:
            self._remember(r, base, reason)
        out.failed.extend(tickets)

    def _remember(self, result: Result, base: str, reason: str) -> None:
        new = self.store.append_event(
            RED_EVENT,
            dedup_key=f"{RED_EVENT}:{result.ticket}:{result.head}",
            ticket_id=result.ticket,
            data={"head": result.head, "branch": result.branch, "base": base, "reason": reason},
        )
        if new:
            _log.warning("train %s: ticket %s failed: %s", self.project, result.ticket, reason)
            self.on_red(result, reason)


def _branch_name(cand: Candidate) -> str:
    """The batch name of a candidate (``<prefix>/batch/train-<key>``)."""
    return f"train-{cand.key}"
