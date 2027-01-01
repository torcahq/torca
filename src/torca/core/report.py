"""The report pass: write one finished job back to its ticket, the store and the notices.

The thin Prefect flow is
:func:`torca.flows.report.report`; everything it does is here, with its I/O passed in as
:class:`ReportDeps`, so it runs the same against the real services and their doubles.

**Exactly once, even when replayed.** The report run's idempotency key is ``report:<job_key>``,
but a flow retry or a second report for the same key (the reconciler's J11) still runs this pass
again. So:

* the decision is made once and stored as the ``job.finished`` event of the job key; a replay reads
  it back instead of deciding again (the ticket's counters have moved on by then, and the clock
  has too, so deciding again could give another answer);
* every write is idempotent on its own: the comment and the stored result have a dedup key, the
  release only acts while the run's claim still holds the ticket, the requeue claims with a claim
  id derived from the job key and submits under the next job key, a pause of the same scope is
  merged, flags and events have dedup keys, and per-run notices are sent once per key;
* the order is chosen so that a crash at any point leaves a state the next attempt can finish.

**An item still ``claimed``** (the job flow does not report T2 in Release 1): when the outcome's
edge does not start at ``claimed`` (:attr:`torca.policy.Decision.allowed` is False), T2
``claimed → running`` is applied first. ``declined`` therefore ends ``claimed`` again with the next
run number (``running → retry → claimed``), submitted after ``decline_delay_s``.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol, cast  # noqa: TID251 - existing cast; remove with the type it narrows

from pydantic import ValidationError

from torca.bases import known_base, shown_base
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.base import TRUNCATION_MARKER
from torca.contracts.jobresult import DECLINE_PAUSED, DECLINE_SCOPE_HOST, JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.control import machines as machines_control
from torca.core import verify_pause
from torca.core.verdict import Verdict
from torca.core.verdict import parse_verdict as parse_verdict
from torca.events import (
    EventDataError,
    EventKind,
    EventPayload,
    ItemChange,
    ItemClaimed,
    JobFinished,
    JobSubmitted,
    PauseSet,
    StoredPlan,
    append,
    payload,
    payloads,
    require,
)
from torca.model import (
    ITEM_TRANSITIONS,
    LANDED_TRANSITION,
    Counted,
    Delivers,
    ItemState,
    Outcome,
    Pause,
    WorkItem,
    job_key,
)
from torca.notify import notify
from torca.pauses import add_pause
from torca.plugins import ItemRef, Notification, Notifier, TrackerAdapter
from torca.policy import (
    CommentKind,
    NoticeKind,
    ReleaseTo,
    decide,
    has_no_token,
    is_base_missing,
    is_paused,
    is_workflow_push_refused,
)
from torca.prefect_io import INTAKE_DEPLOYMENT, PrefectError, RunInfo, key_tag
from torca.queue_store import queue_id_of_item
from torca.redact import redact
from torca.store import Event, Store
from torca.trackers.tickets import TicketsTracker

__all__ = [
    "FLAG_PREFIXES",
    "INTAKE_DEPLOYMENT",
    "MAX_FLAGS",
    "JobKey",
    "PrefectPort",
    "ReportDeps",
    "ReportOutcome",
    "StoredPlanError",
    "changed_files",
    "extract_flags",
    "parse_job_key",
    "report_pass",
    "requeue_claim_id",
]

FLAG_PREFIXES = ("DECIDE:", "GAP:")
"""A summary line that starts with one of these is a flag for a person to judge (F16)."""

BLOCK_FLAG = "VERDICT: BLOCK"
"""The flag line of a review that says BLOCK: the ticket shows in ``--attention``."""

MAX_FLAGS = 10
"""At most this many flags are taken from one result."""

FINISHED_EVENT = EventKind.JOB_FINISHED
"""The event that records the decision of one job key (its dedup key is ``report:<job_key>``)."""


class StoredPlanError(RuntimeError):
    """The stored decision of a job key does not fit :class:`~torca.events.StoredPlan` (a newer
    version wrote a value this one does not know, or the row is damaged). Retrying does not help,
    so :func:`report_pass` does not raise it: it stops for that job key and says why in
    :attr:`ReportOutcome.error`; the other tickets go on."""


_log = logging.getLogger(__name__)

_CountedLit = Literal["attempt", "infra", "none"]
_COUNTED_LIT: Mapping[Counted, _CountedLit] = {
    Counted.ATTEMPT: "attempt",
    Counted.INFRA: "infra",
    Counted.NONE: "none",
}
_utc_now: Callable[[], datetime] = lambda: datetime.now(UTC)  # noqa: E731 - a default clock


# ------------------------------------------------------------------------------------ ports


class PrefectPort(Protocol):
    """What the report needs from :mod:`torca.prefect_io` (or its double)."""

    def submit_job(
        self,
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo: ...

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope: ...

    def trigger(self, deployment: str) -> RunInfo: ...

    def find_runs(self, tags: Iterable[str]) -> list[RunInfo]: ...


@dataclass(frozen=True)
class ReportDeps:
    """The report pass's I/O. ``notifiers`` replaces the channels built from ``[notify]``."""

    config: TorcaConfig
    tracker: TrackerAdapter
    store: Store
    prefect: PrefectPort
    clock: Callable[[], datetime] = _utc_now
    notifiers: Mapping[str, Notifier] | None = None
    intake_deployment: str = INTAKE_DEPLOYMENT


@dataclass(frozen=True)
class ReportOutcome:
    """What one report pass did (returned by the flow, for logs and tests)."""

    job_key: str
    outcome: Outcome
    state: ItemState | None
    """The ticket's state at the end of the pass (``None`` if the ticket does not exist)."""
    next_job_key: str | None = None
    flags: tuple[str, ...] = ()
    replayed: bool = False
    notices: tuple[str, ...] = ()
    error: str | None = None
    """Why the pass stopped early (:class:`StoredPlanError`); ``None`` when it did its work."""

    def as_dict(self) -> dict[str, Any]:
        """A JSON-ready form."""
        return {
            "job_key": self.job_key,
            "outcome": self.outcome.value,
            "state": None if self.state is None else self.state.value,
            "next_job_key": self.next_job_key,
            "flags": list(self.flags),
            "replayed": self.replayed,
            "notices": list(self.notices),
            "error": self.error,
        }


# ---------------------------------------------------------------------------------- helpers


@dataclass(frozen=True, slots=True)
class JobKey:
    """The parts of ``torca:<installation>:<tracker>:<id>:r<run>``."""

    installation: str
    tracker: str
    id: str
    run: int

    def with_run(self, run: int) -> str:
        """The job key of another run of the same item."""
        return job_key(self.installation, self.tracker, self.id, run)


def parse_job_key(key: str) -> JobKey:
    """Split a job key; raise ``ValueError`` for anything else (the item id may contain ``:``)."""
    prefix, sep, rest = key.partition(":")
    parts = rest.split(":", 2)
    if prefix != "torca" or not sep or len(parts) != 3:
        raise ValueError(f"not a job key: {key!r}")
    installation, tracker, tail = parts
    item_id, sep, run_part = tail.rpartition(":")
    digits = run_part[1:]
    if not sep or not run_part.startswith("r") or not digits.isascii() or not digits.isdigit():
        raise ValueError(f"not a job key: {key!r}")
    parsed = JobKey(installation, tracker, item_id, int(digits))
    if parsed.with_run(parsed.run) != key:
        raise ValueError(f"not a job key: {key!r}")
    return parsed


def requeue_claim_id(job_key: str) -> str:
    """The claim id the report of ``job_key`` uses to claim the next run (stable for replays)."""
    return f"requeue:{job_key}"


def extract_flags(summary_md: str) -> list[str]:
    """The lines of ``summary_md`` that start with ``DECIDE:`` or ``GAP:`` (F16).

    Only lines that start with the marker count (no indent, no list bullet). Repeated lines are
    taken once, at most :data:`MAX_FLAGS`, in order.
    """
    found: list[str] = []
    for raw in summary_md.splitlines():
        line = raw.rstrip()
        if line.startswith(FLAG_PREFIXES) and line not in found:
            found.append(line)
            if len(found) == MAX_FLAGS:
                break
    return found


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def _edge_allowed(src: ItemState, dst: ItemState) -> bool:
    """Whether a job result may take ``src → dst``; never the landing edge (T17)."""
    return any(
        t.src == src and t.dst == dst and t.id != LANDED_TRANSITION for t in ITEM_TRANSITIONS
    )


def _ticket_id(ref: ItemRef) -> int | None:
    """The row of a torca tickets ticket in the Bridge store, or ``None`` for another tracker."""
    text = ref.id
    return int(text) if text.isascii() and text.isdigit() and str(int(text)) == text else None


class _OncePerKey:
    """Dedup for notices of one run: a key is sent once, whatever the cooldown."""

    def __init__(self, store: Store) -> None:
        self._store = store

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        del cooldown
        return self._store.should_notify(dedup_key, timedelta.max, now)

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self._store.mark_notified(dedup_key, now)


# ------------------------------------------------------------------------------------ plan


@dataclass(frozen=True)
class _Plan:
    """A :class:`~torca.policy.Decision` with its times fixed, as stored in ``job.finished``."""

    outcome: Outcome
    target: ItemState | None
    release_to: ReleaseTo | None
    counted: Counted
    requeue: bool
    scheduled_at: datetime | None
    pause: Pause | None
    notify_kinds: tuple[NoticeKind, ...]
    comment_kind: CommentKind | None
    decided_at: datetime
    runner: str
    project: str
    account: str = ""
    """The runner's quota account key (``<provider>/<label>``); empty in a spec without one."""
    verdict: Verdict | None = None
    """The verdict of a finished review."""

    def to_data(self, result: JobResult) -> JobFinished:
        return JobFinished(
            outcome=result.outcome.value,
            detail=result.detail,
            decided=self.outcome.value,
            decline_reason=result.decline_reason,
            decline_scope=result.decline_scope,
            cause=None if result.cause is None else result.cause.value,
            cause_paths=list(result.cause_paths),
            target=None if self.target is None else self.target.value,
            release_to=self.release_to,
            counted=self.counted.value,
            requeue=self.requeue,
            scheduled_at=self.scheduled_at,
            pause=None if self.pause is None else self.pause.model_dump(mode="json"),
            notify=list(self.notify_kinds),
            comment=self.comment_kind,
            decided_at=self.decided_at,
            runner=self.runner,
            project=self.project,
            account=self.account,
            host=result.host,
            started_at=result.started_at,
            cost_usd=result.usage.cost_usd,
            pr_url=result.pr_url,
            branch=result.branch,
            commit=result.commit,
            verify_ran=result.verify.ran,
            verify_passed=result.verify.passed,
            base_commit=result.base_commit,
            changed_files=result.changed_files,
            verify_signature=verify_pause.signature(result.verify),
            summary_md=result.summary_md,
            verdict=self.verdict,
        )

    @classmethod
    def from_event(cls, event: Event) -> _Plan:
        """The decision stored in ``event``; :class:`StoredPlanError` if it does not fit."""
        try:
            data = require(event, StoredPlan)
        except EventDataError as exc:
            raise StoredPlanError(
                f"report {event.job_key}: cannot replay the stored decision: {exc}"
            ) from None
        return cls(
            outcome=data.decided,
            target=data.target,
            release_to=data.release_to,
            counted=data.counted,
            requeue=data.requeue,
            scheduled_at=data.scheduled_at,
            pause=data.pause,
            notify_kinds=data.notify,
            comment_kind=data.comment,
            decided_at=data.decided_at,
            runner=data.runner or "",
            project=data.project or "",
            account=data.account or "",
            verdict=data.verdict,
        )


def _recorded(events: list[Event], key: str) -> Event | None:
    return next((e for e in events if e.dedup_key == key), None)


def changed_files(store: Store, ticket_id: int) -> list[str]:
    """The files the ticket's latest reported run changed (``JobResult.changed_files``).

    The latest run is the one with the highest run number, so a late report of an older run does
    not replace it. Empty when no run was reported, when the latest one pushed no commit, or when
    its event does not fit its model (an older run does not stand in for it).
    """
    finished = [e for e in store.list_events(ticket_id) if e.type == FINISHED_EVENT]
    if not finished:
        return []
    latest = payload(max(finished, key=lambda e: parse_job_key(e.job_key or "").run), JobFinished)
    return [] if latest is None else list(latest.changed_files)


def _declines_before(events: list[Event], job_key: str) -> int:
    """Declines of this ticket in a row just before ``job_key`` (for ``max_declines``).

    Declines because of a pause are skipped: they neither add to the row nor end it. So is an
    event that does not fit its model (it is logged once).
    """
    count = 0
    for event, data in reversed(payloads(events, FINISHED_EVENT, JobFinished)):
        if event.job_key == job_key or data.decline_reason == DECLINE_PAUSED:
            continue
        if data.outcome != Outcome.DECLINED.value:
            break
        count += 1
    return count


def _current_spec(
    result: JobResult, item: WorkItem, deps: ReportDeps, key: JobKey, project: str | None
) -> JobSpec:
    """The JobSpec the run was submitted with (its job run's parameters), else resolved again."""
    for run in deps.prefect.find_runs([key_tag(result.job_key)]):
        raw = run.parameters.get("spec")
        if isinstance(raw, Mapping):
            try:
                spec = JobSpec.model_validate(raw)
            except ValidationError as exc:
                # A Bridge of an older release submitted it and this JobSpec contract cannot read
                # it: a break of docs/upgrade.md, "Version compatibility".
                _log.warning(
                    "cannot read the JobSpec of %s, resolving it again: %s",
                    result.job_key,
                    # Not the exception itself: its text repeats the spec, prompt included.
                    exc.errors(include_input=False, include_url=False, include_context=False),
                )
                continue
            if spec.job_key == result.job_key:
                return spec
    if project is None:
        raise ResolveError(f"ticket {item.ref} belongs to no configured project")
    return resolve_job(item, project, deps.config, key.run, key.installation)


def _store_windows(plan: _Plan, result: JobResult, deps: ReportDeps) -> None:
    """Keep the usage windows the run saw, for ``[quota] reserve``; idempotent on replay.

    The account is the runner's account key (``<provider>/<label>``); a spec without one (written
    before the key existed) keeps the runner's config name.
    """
    account = plan.account or plan.runner
    if not result.windows or not account:
        return
    deps.store.upsert_quota_windows(
        account,
        [(w.window, w.utilization, w.resets_at) for w in result.windows],
        seen_at=result.ended_at or deps.clock(),
    )


REMOVED_MERGER_TRACKER = "merger"
"""The tracker name in the job keys of the merger's old test runs."""

REMOVED_TRAIN_TRACKER = "train"
"""The tracker name in the job keys of the batch train's old test runs."""

REMOVED_TRACKERS = (REMOVED_MERGER_TRACKER, REMOVED_TRAIN_TRACKER)


# ------------------------------------------------------------------------------- the pass


def report_pass(result: JobResult, deps: ReportDeps) -> ReportOutcome:
    """Carry out what follows ``result`` exactly once; safe to call again.

    Raises :class:`~torca.plugins.TrackerUnavailable` (and Prefect's ``PrefectUnavailable``) so
    that the flow retries; nothing is half done in a way a retry cannot finish.
    """
    key = parse_job_key(result.job_key)
    if key.tracker in REMOVED_TRACKERS:
        # A test run of the merger or of the batch train, which left torca (docs/merger.md,
        # docs/removed-gate.md): a result that arrives late has no ticket and nothing to record.
        _log.info("report %s: that part is no longer part of torca; ignored", result.job_key)
        return ReportOutcome(result.job_key, result.outcome, None)
    ref = ItemRef(tracker=key.tracker, id=key.id)
    item = deps.tracker.get(ref)
    if item is None:
        _log.warning("report %s: ticket %s does not exist; nothing to do", result.job_key, ref)
        return ReportOutcome(result.job_key, result.outcome, None)
    ticket_id = _ticket_id(item.ref)
    cfg = deps.config
    project = project_for(item, cfg)
    events = deps.store.list_events(ticket_id) if ticket_id is not None else []
    record_key = f"report:{result.job_key}"

    # 1. The decision: read back, or made now and stored before anything else is written.
    found = _recorded(events, record_key)
    replayed = found is not None
    if found is not None:
        try:
            plan = _Plan.from_event(found)
        except StoredPlanError as exc:
            return _unreplayable(exc, result, item, ticket_id, deps)
    else:
        now = deps.clock()
        spec = _current_spec(result, item, deps, key, project)
        declines = _declines_before(events, result.job_key)
        on_no_changes = (
            cfg.projects[project].on_no_changes if project in cfg.projects else "blocked"
        )
        decision = decide(
            result,
            item,
            spec,
            cfg.retry,
            cfg.quota,
            now,
            on_no_changes=on_no_changes,
            declines=declines,
        )
        scheduled = now + timedelta(seconds=decision.backoff_s) if decision.backoff_s else None
        plan = _Plan(
            outcome=decision.outcome,
            target=decision.target,
            release_to=decision.release_to,
            counted=decision.counted,
            requeue=decision.requeue,
            scheduled_at=scheduled,
            pause=decision.pause,
            notify_kinds=decision.notify_kinds,
            comment_kind=decision.comment_kind,
            decided_at=now,
            runner=spec.runner.name,
            project=spec.project,
            account=spec.runner.account_key or "",
            verdict=decision.verdict,
        )
        if ticket_id is not None and not append(
            deps.store,
            FINISHED_EVENT,
            dedup_key=record_key,
            job_key=result.job_key,
            ticket_id=ticket_id,
            data=plan.to_data(result),
        ):
            # A concurrent pass stored its decision first: use that one.
            again = _recorded(deps.store.list_events(ticket_id), record_key)
            if again is not None:
                try:
                    plan, replayed = _Plan.from_event(again), True
                except StoredPlanError as exc:
                    return _unreplayable(exc, result, item, ticket_id, deps)

    # 1b. The same verify failure on the same base commit in enough tickets sends one notice and
    # pauses nothing (idempotent, so a replay runs it again to finish a crashed pass).
    verify_pause.check(
        deps.store,
        plan.project,
        result.base_commit,
        verify_pause.signature(result.verify),
        notify_cfg=cfg.notify,
        now=deps.clock(),
        notifiers=deps.notifiers,
        base=item.base or known_base(cfg.projects[plan.project])
        if plan.project in cfg.projects
        else None,
        project_base=shown_base(cfg.projects[plan.project])
        if plan.project in cfg.projects
        else None,
    )

    # 2. Facts of the run: the summary comment, the result branch, the cost and the pull request.
    deps.tracker.comment(item.ref, _comment(plan, result, key), f"result:{result.job_key}")
    if ticket_id is not None:
        deps.store.set_result(
            ticket_id,
            dedup_key=result.job_key,
            branch=result.branch,
            cost_usd=result.usage.cost_usd,
        )
    if result.pr_url:
        deps.tracker.link_pr(item.ref, result.pr_url)
    _store_windows(plan, result, deps)

    # 3. The pause (merged with one of the same scope, so a replay changes nothing), before the
    # ticket goes back to ``ready``: else an intake pass in between claims the next run, which
    # the worker then declines because of the pause.
    if plan.pause is not None:
        pause = plan.pause
        deps.prefect.update_pauses(
            lambda env: env.model_copy(update={"pauses": add_pause(env.pauses, pause)})
        )
        _event(
            deps, ticket_id, EventKind.PAUSE_SET, result.job_key, PauseSet(scope=str(pause.scope))
        )

    # 3b. What a report or review said, one row per job key. A late answer of an older run is
    # not kept: a newer run has the ticket.
    newer_run = item.runs > key.run
    if (
        ticket_id is not None
        and not newer_run
        and item.delivers in (Delivers.REPORT, Delivers.REVIEW)
    ):
        _store_report(plan, result, item, ticket_id, deps)

    # 4. The ticket's state, while this run's claim still holds it.
    _apply_transition(plan, result, key, deps)

    # 5. Requeue (T7, and the next run of a decline).
    next_key = _requeue(plan, result, key, project, deps) if plan.requeue else None

    # 6. Flag lines, after the state change so that the ticket shows as needing attention.
    flags = extract_flags(result.summary_md)
    if plan.verdict == "block" and not newer_run and BLOCK_FLAG not in flags:
        flags.append(BLOCK_FLAG)
    if ticket_id is not None:
        for line in flags:
            deps.store.add_ticket_event(
                ticket_id,
                "flag",
                body=line,
                dedup_key=f"flag:{result.job_key}:{_digest(line)}",
                data={"job_key": result.job_key},
            )

    # 7. Notices.
    sent = _notices(plan, result, key, item, flags, deps)

    # 8. Freed slot: run intake now instead of at its next poll (best effort).
    # Not after a decline for a pause: a host may not have reported its pause yet, and an
    # immediate pass would offer the run to it again at once. The next poll is soon enough.
    paused = plan.outcome is Outcome.DECLINED and is_paused(result)
    try:
        if not paused:
            deps.prefect.trigger(deps.intake_deployment)
    except PrefectError as exc:
        _log.warning("report %s: cannot trigger intake: %s", result.job_key, redact(str(exc)))

    final = deps.tracker.get(item.ref)
    return ReportOutcome(
        job_key=result.job_key,
        outcome=plan.outcome,
        state=None if final is None else final.state,
        next_job_key=next_key,
        flags=tuple(flags),
        replayed=replayed,
        notices=tuple(sent),
    )


def _store_report(
    plan: _Plan, result: JobResult, item: WorkItem, ticket_id: int, deps: ReportDeps
) -> None:
    """Keep the answer of a report or review (idempotent: one row per job key)."""
    # A review with an answer but no single verdict ends blocked; its answer is kept, no verdict.
    kept = plan.target is ItemState.DONE or plan.comment_kind == "no_verdict"
    if not kept or not result.summary_md.strip():
        return
    deps.store.add_report(
        ticket_id,
        job_key=result.job_key,
        run=parse_job_key(result.job_key).run,
        commit=result.base_commit,
        from_ref=item.from_ref,
        verdict=plan.verdict,
        truncated=result.summary_md.endswith(TRUNCATION_MARKER),
        text=result.summary_md,
    )


def _unreplayable(
    exc: StoredPlanError,
    result: JobResult,
    item: WorkItem,
    ticket_id: int | None,
    deps: ReportDeps,
) -> ReportOutcome:
    """End the pass of a job key whose stored decision does not fit: nothing more is done for it.

    Not raised, so the flow does not retry (a retry reads the same row); the error is logged and
    shown on the ticket as a flag for a person, and the other tickets are not affected.
    """
    message = str(exc)
    _log.error("%s", message)
    if ticket_id is not None:
        deps.store.add_ticket_event(
            ticket_id,
            "flag",
            body=f"GAP: {message}",
            dedup_key=f"flag:{result.job_key}:stored-plan",
            data={"job_key": result.job_key},
        )
    return ReportOutcome(
        job_key=result.job_key,
        outcome=result.outcome,
        state=item.state,
        replayed=True,
        error=message,
    )


def _holds(item: WorkItem | None, run: int) -> str | None:
    """The claim id if run ``run`` still holds ``item``, else ``None``.

    The claim outlives a ``set_state`` to ``in_review`` or ``done`` until the release that
    follows it, so a pass that stopped in between still finds it.
    """
    if item is None or item.runs != run:
        return None
    claim = item.extra.get("claim_id")
    return claim if isinstance(claim, str) and claim else None


def _apply_transition(plan: _Plan, result: JobResult, key: JobKey, deps: ReportDeps) -> None:
    tracker = deps.tracker
    ref = ItemRef(tracker=key.tracker, id=key.id)
    item = tracker.get(ref)
    claim = _holds(item, key.run)
    target = plan.target
    if item is None or claim is None or target is None:
        return
    counted: _CountedLit = _COUNTED_LIT[plan.counted]
    note = f"run r{key.run}: {plan.outcome.value}"
    # T2 first when the outcome's edge does not start at `claimed`.
    if item.state is ItemState.CLAIMED and not _edge_allowed(ItemState.CLAIMED, target):
        tracker.set_state(ref, ItemState.RUNNING, f"run r{key.run} accepted")
    ticket_id = _ticket_id(ref)
    match target:
        case ItemState.IN_REVIEW | ItemState.DONE:
            if item.state in (ItemState.CLAIMED, ItemState.RUNNING):
                if isinstance(tracker, TicketsTracker) and target is ItemState.DONE:
                    # The verdict is set in the same transaction as the move.
                    tracker.set_state(ref, target, note, verdict=plan.verdict)
                else:
                    tracker.set_state(ref, target, note)
            if target is ItemState.DONE and plan.verdict is not None and ticket_id is not None:
                _keep_verdict(deps.store, ticket_id, plan.verdict)
            # The state is settled, so the release only ends the claim and counts the run.
            tracker.release(ref, claim, "ready", note, counted)
            kind = EventKind.ITEM_DONE if target is ItemState.DONE else EventKind.ITEM_IN_REVIEW
        case ItemState.BLOCKED | ItemState.READY | ItemState.RETRY:
            to = cast("Literal['ready', 'blocked', 'retry']", target.value)
            tracker.release(ref, claim, to, note, counted)
            kind = (
                EventKind.ITEM_BLOCKED if target is ItemState.BLOCKED else EventKind.ITEM_RELEASED
            )
        case ItemState.CANCELLED:
            tracker.set_state(ref, ItemState.CANCELLED, note)
            kind = EventKind.ITEM_CANCELLED
        case _:  # pragma: no cover - the policy never asks for another state
            raise AssertionError(f"unexpected target {target}")
    _event(deps, ticket_id, kind, result.job_key, ItemChange(to=target.value, counted=counted))


def _keep_verdict(store: Store, ticket_id: int, verdict: Verdict) -> None:
    """Set the ticket's verdict if a crashed pass left it unset (a replay)."""
    with store.transaction() as db:
        store.set_verdict(db, ticket_id, verdict)


def _requeue(
    plan: _Plan, result: JobResult, key: JobKey, project: str | None, deps: ReportDeps
) -> str | None:
    """Claim the next run (if this run's release left the ticket in ``retry``) and submit it."""
    tracker = deps.tracker
    ref = ItemRef(tracker=key.tracker, id=key.id)
    next_run = key.run + 1
    next_key = key.with_run(next_run)
    claim_id = requeue_claim_id(result.job_key)
    item = tracker.get(ref)
    if item is None:
        return None
    if item.state is ItemState.RETRY and item.runs == key.run:
        claimed = tracker.claim(item, claim_id, next_run)
        if not claimed.ok:
            _log.warning(
                "report %s: cannot claim run %d: %s", result.job_key, next_run, claimed.reason
            )
            return None
        item = tracker.get(ref)
    if item is None or item.runs != next_run or item.extra.get("claim_id") != claim_id:
        return None  # Not ours (cancelled, or claimed by someone else meanwhile).
    if project is None:
        raise ResolveError(f"ticket {ref} belongs to no configured project")
    cfg = deps.config
    spec = resolve_job(item, project, cfg, next_run, key.installation)
    ticket_id = _ticket_id(ref)
    queue = queue_id_of_item(deps.store, cfg, ticket_id, spec.project, spec.route)
    run = deps.prefect.submit_job(
        spec,
        scheduled_time=plan.scheduled_at,
        queue=queue,
        machines=machines_control.marker(deps.prefect, deps.store, queue),
    )
    _event(
        deps,
        ticket_id,
        EventKind.ITEM_CLAIMED,
        next_key,
        ItemClaimed(claim_id=claim_id, run=next_run, project=spec.project),
    )
    submit = JobSubmitted(
        run_id=run.id,
        scheduled_at=None if plan.scheduled_at is None else plan.scheduled_at.isoformat(),
        runner=spec.runner.name,
    )
    _event(deps, ticket_id, EventKind.JOB_SUBMITTED, next_key, submit)
    return next_key


def _event(
    deps: ReportDeps, ticket_id: int | None, kind: EventKind, job_key: str, data: EventPayload
) -> None:
    append(
        deps.store,
        kind,
        data,
        dedup_key=f"{kind.value}:{job_key}",
        job_key=job_key,
        ticket_id=ticket_id,
    )


# ---------------------------------------------------------------------------------- words


def _when(moment: datetime | None) -> str:
    return "a manual `torca resume`" if moment is None else moment.strftime("%Y-%m-%d %H:%M UTC")


def _comment(plan: _Plan, result: JobResult, key: JobKey) -> str:
    run, outcome = f"r{key.run}", f"`{plan.outcome.value}`"
    nxt = f"r{key.run + 1}"
    later = "" if plan.scheduled_at is None else f" at {_when(plan.scheduled_at)}"
    pause_until = _when(plan.pause.until) if plan.pause is not None else ""
    match plan.comment_kind:
        case "summary":
            head = f"Run {run} succeeded."
        case "verify_failed":
            head = f"Run {run} finished, but verify failed: the pull request is a draft."
        case "no_changes":
            head = f"Run {run} finished without changes."
        case "reported":
            head = f"Run {run} reported."
        case "reviewed":
            says = "PASS" if plan.verdict == "pass" else "BLOCK"
            head = f"Run {run}: the review says {says}."
        case "no_answer":
            head = (
                f"Run {run} ended with {outcome}: the agent gave no answer. The ticket is blocked."
            )
        case "no_verdict":
            head = (
                f"Run {run} ended with {outcome}: the review has no VERDICT line. "
                "The ticket is blocked."
            )
        case "retry":
            head = f"Run {run} ended with {outcome}; torca retries it as run {nxt}{later}."
        case "blocked" if is_base_missing(result):
            _, named = result.why()
            branch = named[0] if named else "the base branch"
            head = (
                f"Run {run}: the base branch `{branch}` does not exist on the remote, so the "
                f"ticket is blocked and is not retried. Create the branch, then `torca ticket "
                f"requeue {key.id}`; or change the queue's base, then `torca ticket requeue "
                f"--reset {key.id}` (without --reset it keeps the base it started with)."
            )
        case "blocked" if is_workflow_push_refused(result):
            head = (
                f"Run {run}: this change edits CI workflows; a maintainer must publish it with a "
                "token that has the Workflows permission. The ticket is blocked; the branch is in "
                "the run's kept workspace on the worker."
            )
        case "blocked":
            head = (
                f"Run {run} ended with {outcome} and torca gave up: the ticket is blocked. "
                f"Fix the cause, then `torca ticket requeue {key.id}`."
            )
        case "budget_stop":
            head = f"Run {run} was stopped by its budget; the ticket is blocked."
        case "quota_pause":
            head = (
                f"Run {run} hit a provider limit. Runner `{plan.runner}` is paused until "
                f"{pause_until}; the ticket is back in the queue."
            )
        case "auth_expired":
            host = result.host or "its host"
            head = (
                f"Run {run}: the agent's login was rejected on {host}. Log in again there and run "
                "`torca worker check --probe`; the ticket is back in the queue."
            )
        case "publisher_auth":
            what = (
                "the worker had no token for the publisher"
                if has_no_token(result)
                else "the publisher rejected its token"
            )
            head = (
                f"Run {run}: {what}. Project `{plan.project}` is paused "
                f"until {pause_until}; the ticket is back in the queue."
            )
        case None if (
            plan.outcome is Outcome.DECLINED
            and is_paused(result)
            and result.decline_scope == DECLINE_SCOPE_HOST
        ):
            head = (
                f"Run {run} was declined because {result.host or 'its host'} is paused; it does "
                f"not count. Run {nxt} follows{later}, on another host of the route or after the "
                "pause."
            )
        case None if plan.outcome is Outcome.DECLINED and is_paused(result):
            head = (
                f"Run {run} was declined because of a pause; it does not count. The ticket "
                "starts again when the pause is lifted."
            )
        case None if plan.outcome is Outcome.DECLINED:
            head = (
                f"Run {run} was declined by {result.host or 'its host'}; run {nxt} follows{later}."
            )
        case None:
            head = f"Run {run} ended with {outcome}."
    parts = [head]
    if result.outcome is Outcome.SUCCESS and plan.comment_kind in (
        "reported",
        "reviewed",
        "no_answer",
        "no_verdict",
    ):
        parts.append("The agent made commits; nothing was pushed and the workspace is deleted.")
    if result.pr_url:
        parts.append(f"Pull request: {result.pr_url}")
    elif result.branch and plan.outcome is Outcome.SUCCESS:
        parts.append(f"Branch: `{result.branch}`")
    if result.detail:
        parts.append(f"Detail: {result.detail}")
    if plan.comment_kind == "verify_failed" and result.verify.tail:
        parts.append(f"Verify output (tail):\n\n```\n{result.verify.tail}\n```")
    if result.summary_md:
        parts.append(f"Summary:\n\n{result.summary_md}")
    return "\n\n".join(parts)


def _notices(
    plan: _Plan,
    result: JobResult,
    key: JobKey,
    item: WorkItem,
    flags: list[str],
    deps: ReportDeps,
) -> list[str]:
    """Send the decision's notices and one ``flag`` notice for a result with flags."""
    title_item = f"ticket {item.ref.id} ({item.title})"
    facts = {"job_key": result.job_key, "project": plan.project, "host": result.host}
    once = _OncePerKey(deps.store)
    sent: list[str] = []
    todo: list[tuple[Notification, bool]] = []
    for kind in plan.notify_kinds:
        match kind:
            case "blocked":
                n = Notification(
                    kind="blocked",
                    severity="warning",
                    title=f"{title_item} is blocked",
                    body_md=f"Run r{key.run} ended with `{plan.outcome.value}`. {result.detail}",
                    dedup_key=f"blocked:{result.job_key}",
                    facts=facts,
                )
                todo.append((n, True))
            case "quota_pause":
                pause = plan.pause
                scope = str(pause.scope) if pause is not None else f"runner:{plan.runner}"
                until = _when(pause.until) if pause is not None else "unknown"
                n = Notification(
                    kind="quota_pause",
                    severity="warning",
                    title=f"{scope} paused for quota until {until}",
                    body_md=f"Run {result.job_key} hit a provider limit. {result.detail}",
                    dedup_key=f"quota_pause:{scope}",
                    facts=facts,
                )
                todo.append((n, False))
            case "auth_expired":
                pause = plan.pause
                if pause is not None:
                    scope = str(pause.scope)
                    body = (
                        "The worker had no token for the publisher."
                        if has_no_token(result)
                        else "The publisher rejected its token."
                    )
                else:
                    scope = f"{result.host}:{plan.runner}"
                    body = (
                        "The agent's login was rejected. Log in again on that machine, then run "
                        "`torca worker check --probe` there."
                    )
                n = Notification(
                    kind="auth_expired",
                    severity="error",
                    title=f"login rejected ({scope})",
                    body_md=body,
                    dedup_key=f"auth_expired:{scope}",
                    facts=facts,
                )
                todo.append((n, False))
            case "host_offline":
                n = Notification(
                    kind="host_offline",
                    severity="warning",
                    title=f"host {result.host or 'unknown'} lost a job",
                    body_md=f"{result.detail}",
                    dedup_key=f"host_offline:{result.host}",
                    facts=facts,
                )
                todo.append((n, False))
    if flags:
        n = Notification(
            kind="flag",
            severity="info",
            title=f"{title_item} needs a decision",
            body_md="\n".join(flags),
            dedup_key=f"flag:{result.job_key}",
            facts=facts,
        )
        todo.append((n, True))
    for n, per_run in todo:
        dedup = once if per_run else deps.store
        delivered = notify(n, deps.config.notify, dedup, deps.clock(), notifiers=deps.notifiers)
        if any(delivered.values()):
            sent.append(n.kind)
    return sent
