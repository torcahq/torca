"""Outcome policy: what happens after each job outcome (SPEC §9.1, §4.6 T3-T8, §4.8, R31).

:func:`decide` is a pure function. It looks at one :class:`~torca.contracts.jobresult.JobResult`
and the item's counters and returns a :class:`Decision`: the item transition, the release, whether
the run counts, a requeue with its backoff, a pause, the notices and the kind of ticket comment.
Carrying the decision out (tracker calls, pauses store, notifications) is the report flow's job.

Rule from SPEC §9.1: only ``task_failed``, ``timeout`` and ``no_changes`` make an item ``blocked``
on their own. ``infra_failure`` (and ``declined`` after ``max_declines``, which is treated as
``infra_failure``) blocks only once its retries are used up; quota, login and decline outcomes
never block.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Literal, assert_never

from torca.config.schema import QuotaConfig, RetryConfig
from torca.contracts.cause import BUDGET_STOP_DETAIL as BUDGET_STOP_DETAIL
from torca.contracts.cause import HOST_LOST_DETAIL as HOST_LOST_DETAIL
from torca.contracts.cause import PUBLISHER_AUTH_DETAIL as PUBLISHER_AUTH_DETAIL
from torca.contracts.cause import PUBLISHER_NO_TOKEN_DETAIL, Cause
from torca.contracts.cause import WORKFLOW_PUSH_DETAIL as WORKFLOW_PUSH_DETAIL
from torca.contracts.jobresult import DECLINE_SCOPE_HOST, JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import QuotaKind
from torca.core.verdict import Verdict, parse_verdict
from torca.model import (
    ITEM_TRANSITIONS,
    LANDED_TRANSITION,
    OUTCOME_COUNTED,
    Counted,
    Delivers,
    ItemState,
    Outcome,
    Pause,
    PauseReason,
    PauseScope,
    Transition,
    WorkItem,
)

# ------------------------------------------------------------------------------------ markers

BUDGET_ENFORCED = True
"""V12 (e) in ``docs/agent-sdk-notes.md``: ``max_budget_usd`` is enforced, also under a
subscription login. So a run can be stopped by its budget, and the budget branch below exists."""

# The old ``detail`` prefixes (BUDGET_STOP_DETAIL, PUBLISHER_AUTH_DETAIL, WORKFLOW_PUSH_DETAIL,
# HOST_LOST_DETAIL) live in torca.contracts.cause; they are re-exported here for the writers of
# the sentences. Decisions read JobResult.cause (see cause_for), never the text.

MERGE_RUNNER_TYPE = "merge"
"""``RunnerSpec.type`` of the ``merge`` runner, whose runs the landing step queues."""

DECLINE_JITTER = 0.3
"""``declined`` is retried after ``decline_delay_s`` ± 30 % (SPEC §9.1)."""

NoticeKind = Literal["blocked", "quota_pause", "auth_expired", "host_offline"]
"""Notices the policy asks for (the names of SPEC §5.4 used in the §9.1 table)."""

CommentKind = Literal[
    "summary",
    "verify_failed",
    "no_changes",
    "retry",
    "blocked",
    "budget_stop",
    "quota_pause",
    "auth_expired",
    "publisher_auth",
    "reported",
    "reviewed",
    "no_answer",
    "no_verdict",
]
"""What the ticket comment explains; the report flow owns the wording."""

ReleaseTo = Literal["ready", "retry"]


@dataclass(frozen=True, slots=True)
class Decision:
    """What to do after one result.

    ``transition`` is the item edge to apply (``src`` is the item's state when the result arrived),
    or ``None`` when the item stays where it is. It is the row of
    :data:`~torca.model.ITEM_TRANSITIONS` when that table has the edge; otherwise a row with the
    SPEC's number that the table lacks (see :attr:`allowed`). ``release_to`` is set when the claim
    is released (``ready``, or ``retry`` for a requeue, T7). ``requeue`` means: claim again with the
    next run number and submit it ``backoff_s`` seconds from now. ``pause`` is to be added with
    :func:`torca.pauses.add_pause`.
    """

    outcome: Outcome
    transition: Transition[ItemState] | None
    release_to: ReleaseTo | None
    counted: Counted
    requeue: bool = False
    backoff_s: int = 0
    pause: Pause | None = None
    notify_kinds: tuple[NoticeKind, ...] = ()
    comment_kind: CommentKind | None = None
    verdict: Verdict | None = None
    """The verdict of a finished review (``None`` for everything else)."""

    @property
    def target(self) -> ItemState | None:
        """The item's state after the decision, or ``None`` if unchanged."""
        return None if self.transition is None else self.transition.dst

    @property
    def allowed(self) -> bool:
        """True if :data:`~torca.model.ITEM_TRANSITIONS` has the edge (or there is no edge)."""
        return self.transition is None or self.transition in ITEM_TRANSITIONS


# ------------------------------------------------------------------------------------ helpers


def _edge(src: ItemState, dst: ItemState, spec_id: str, trigger: str) -> Transition[ItemState]:
    """The table row for ``src → dst`` (preferring ``spec_id``), else an unlisted row.

    The landing edge (T17, ``blocked → done``) is never a job result's edge: a late or repeated
    report for a blocked ticket gets an unlisted row (:attr:`Decision.allowed` is False).
    """
    rows = [
        t for t in ITEM_TRANSITIONS if t.src == src and t.dst == dst and t.id != LANDED_TRANSITION
    ]
    for row in rows:
        if row.id == spec_id:
            return row
    if rows:
        return rows[0]
    return Transition(spec_id, src, dst, trigger)


def _release_id(src: ItemState) -> str:
    """Releasing to ``ready`` is T3 from ``claimed`` and T6 from ``running``."""
    return "T3" if src is ItemState.CLAIMED else "T6"


def cause_speaks_for(cause: Cause, outcome: Outcome) -> bool:
    """Whether ``cause`` changes what follows a result with ``outcome`` (one row per cause).

    A cause on another outcome is ignored, as the old text prefixes were.
    """
    match cause:
        case Cause.PUBLISHER_AUTH:
            return outcome is Outcome.AUTH_EXPIRED
        case Cause.WORKFLOW_PUSH_REFUSED:
            return outcome in (Outcome.TASK_FAILED, Outcome.TIMEOUT)
        case Cause.MERGE_CONFLICT:
            # Read by the landing step from a merge run's result, never by decide().
            return False
        case Cause.BUDGET_STOP:
            # V12 (e): only when the budget is enforced (BUDGET_ENFORCED).
            return BUDGET_ENFORCED and outcome in (
                Outcome.TASK_FAILED,
                Outcome.TIMEOUT,
                Outcome.QUOTA_EXHAUSTED,
            )
        case Cause.HOST_LOST:
            return outcome is Outcome.INFRA_FAILURE
        case Cause.PAUSED:
            return outcome is Outcome.DECLINED
        case Cause.BASE_MISSING | Cause.RUNNER_CREDENTIALS:
            return outcome is Outcome.TASK_FAILED
        case _:
            assert_never(cause)


def cause_for(result: JobResult) -> Cause | None:
    """The cause of ``result`` that :func:`decide` acts on, or ``None``.

    ``JobResult.cause`` when set, else worked out from an older worker's text
    (:func:`torca.contracts.cause.legacy_cause`); ``None`` when it does not speak for the outcome.
    """
    cause, _ = result.why()
    if cause is None or not cause_speaks_for(cause, result.outcome):
        return None
    return cause


def is_budget_stop(result: JobResult) -> bool:
    """True if the run was stopped by its budget (only when :data:`BUDGET_ENFORCED`)."""
    return cause_for(result) is Cause.BUDGET_STOP


def is_publisher_auth(result: JobResult) -> bool:
    """True if an ``auth_expired`` result came from the publisher, not from the agent."""
    return cause_for(result) is Cause.PUBLISHER_AUTH


def has_no_token(result: JobResult) -> bool:
    """True if a publisher auth failure came because the worker had no token at all."""
    return is_publisher_auth(result) and result.detail.startswith(PUBLISHER_NO_TOKEN_DETAIL)


def is_host_lost(result: JobResult) -> bool:
    """True if the reconciler wrote this result for a run whose host was lost."""
    return cause_for(result) is Cause.HOST_LOST


def is_workflow_push_refused(result: JobResult) -> bool:
    """True if the result changes CI workflow files the worker may not push."""
    return cause_for(result) is Cause.WORKFLOW_PUSH_REFUSED


def is_base_missing(result: JobResult) -> bool:
    """True if the job's base branch does not exist on the remote."""
    return cause_for(result) is Cause.BASE_MISSING


def is_paused(result: JobResult) -> bool:
    """True if the run was declined because an active pause covers it."""
    return cause_for(result) is Cause.PAUSED


def decline_backoff(job_key: str, delay_s: int) -> int:
    """``delay_s`` ± :data:`DECLINE_JITTER`, spread by a hash of ``job_key``.

    Deterministic, so that replaying the same result asks for the same time.
    """
    unit = int.from_bytes(hashlib.sha256(job_key.encode("utf-8")).digest()[:8], "big") / 2**64
    return max(0, round(delay_s * (1 - DECLINE_JITTER + 2 * DECLINE_JITTER * unit)))


def _quota_scope(spec: JobSpec) -> PauseScope:
    key = spec.runner.account_key
    return PauseScope("runner", spec.runner.name) if key is None else PauseScope("account", key)


def quota_pause(result: JobResult, spec: JobSpec, quota_cfg: QuotaConfig, now: datetime) -> Pause:
    """The ``account:<provider>/<label>`` pause of a ``quota_exhausted`` result (R31: no doubling).

    Every runner on the account waits, and runners of other providers do not. A spec written
    before the account key existed (no ``provider``) gets a ``runner:<name>`` pause instead.

    It lasts until ``quota.resets_at`` when the runner reported one in the future, else
    ``now + quota.default_pause``, and resumes on its own. A ``billing`` limit is the exception
    (SPEC §4.8): it needs a person, so it has no end and is lifted only by ``torca resume``.
    """
    if result.quota is not None and result.quota.kind is QuotaKind.BILLING:
        return Pause(
            scope=_quota_scope(spec),
            reason=PauseReason.BILLING,
            since=now,
            until=None,
            set_by="report",
            auto_resume=False,
            note=f"billing limit on {spec.job_key}",
        )
    resets_at = result.quota.resets_at if result.quota is not None else None
    if resets_at is not None and resets_at > now:
        until = resets_at
    else:
        until = now + timedelta(seconds=quota_cfg.default_pause)
    kind = result.quota.kind.value if result.quota is not None else "unknown"
    return Pause(
        scope=_quota_scope(spec),
        reason=PauseReason.QUOTA,
        since=now,
        until=until,
        set_by="report",
        auto_resume=True,
        note=f"{kind} limit on {spec.job_key}",
    )


def publisher_auth_pause(spec: JobSpec, now: datetime, *, missing: bool = False) -> Pause:
    """The ``repo:<r>`` pause of a publisher 401/403: lifted by a person, never on its own."""
    return Pause(
        scope=PauseScope("repo", spec.project),
        reason=PauseReason.AUTH,
        since=now,
        until=None,
        set_by="report",
        auto_resume=False,
        note=(
            f"publisher {spec.publish.publisher} has no token on {spec.job_key}"
            if missing
            else f"publisher {spec.publish.publisher} rejected its token on {spec.job_key}"
        ),
    )


# ------------------------------------------------------------------------------------- decide


def decide(
    result: JobResult,
    item: WorkItem,
    spec: JobSpec,
    retry_cfg: RetryConfig,
    quota_cfg: QuotaConfig,
    now: datetime,
    *,
    on_no_changes: Literal["blocked", "done"] = "blocked",
    declines: int = 0,
) -> Decision:
    """Decide what follows ``result`` for ``item`` (SPEC §9.1, one branch per row).

    ``item.attempts`` and ``item.infra_failures`` are the counters **before** this result;
    ``declines`` is the number of declines of this item before this one. ``on_no_changes`` is the
    project's setting (it is not part of the JobSpec).
    """
    src = item.state
    outcome = result.outcome
    cause = cause_for(result)

    # Budget stop (F18): a task failure, never a quota pause.
    if outcome is Outcome.QUOTA_EXHAUSTED and cause is Cause.BUDGET_STOP:
        outcome = Outcome.TASK_FAILED

    # An item cancelled meanwhile (T13 is terminal) is left alone; the facts still count.
    if src is ItemState.CANCELLED:
        pause = None
        if outcome is Outcome.QUOTA_EXHAUSTED:
            pause = quota_pause(result, spec, quota_cfg, now)
        elif outcome is Outcome.AUTH_EXPIRED and cause is Cause.PUBLISHER_AUTH:
            pause = publisher_auth_pause(spec, now, missing=has_no_token(result))
        return Decision(outcome, None, None, OUTCOME_COUNTED[outcome], pause=pause)

    # A `merge` run (docs/landing.md) is not the agent's work: it never counts as an attempt and
    # is never retried here. The result waits in review again, whatever the run ended with, and
    # the landing step decides what follows (another merge run, a rebuild or `blocked`).
    if spec.runner.type == MERGE_RUNNER_TYPE and outcome is not Outcome.CANCELLED:
        edge = _edge(src, ItemState.IN_REVIEW, "T4", "merge run ended: the result waits again")
        comment_kind: CommentKind | None = "summary" if outcome is Outcome.SUCCESS else None
        return Decision(outcome, edge, None, Counted.NONE, comment_kind=comment_kind)

    # A pause of the host alone: nothing counts either, but intake does not know host pauses, so
    # the next run is submitted here after `decline_delay_s`, like a decline. Another host of the
    # route may take it; the paused host takes no new run (HOST-PAUSE-SAFE). The report skips
    # these declines when it counts the row, so they never add up to `max_declines`.
    if (
        outcome is Outcome.DECLINED
        and cause is Cause.PAUSED
        and result.decline_scope == DECLINE_SCOPE_HOST
    ):
        return Decision(
            outcome=outcome,
            transition=_edge(src, ItemState.RETRY, "T7", "declined, host paused: next run number"),
            release_to="retry",
            counted=Counted.NONE,
            requeue=True,
            backoff_s=decline_backoff(result.job_key, retry_cfg.decline_delay_s),
        )

    # A pause is an operator decision: nothing counts, and no next run is submitted here. The
    # ticket is `ready` again, and intake leaves it there while the pause holds.
    if outcome is Outcome.DECLINED and cause is Cause.PAUSED:
        edge = _edge(src, ItemState.READY, _release_id(src), "deferred: declined, paused")
        return Decision(outcome, edge, "ready", Counted.NONE)

    # `declined` up to `max_declines`, then it is an `infra_failure`.
    if outcome is Outcome.DECLINED:
        if declines + 1 < retry_cfg.max_declines:
            return Decision(
                outcome=outcome,
                transition=_edge(src, ItemState.RETRY, "T7", "declined: next run number"),
                release_to="retry",
                counted=Counted.NONE,
                requeue=True,
                backoff_s=decline_backoff(result.job_key, retry_cfg.decline_delay_s),
            )
        outcome = Outcome.INFRA_FAILURE

    # A report or review is meant to change nothing: the answer decides, not `on_no_changes`.
    if item.delivers in (Delivers.REPORT, Delivers.REVIEW) and outcome in (
        Outcome.SUCCESS,
        Outcome.NO_CHANGES,
    ):
        return _answer(result, item, outcome, src)

    match outcome:
        case Outcome.SUCCESS:
            draft = (
                result.verify.ran and not result.verify.passed and spec.verify.on_fail == "draft_pr"
            )
            comment: CommentKind = "verify_failed" if draft else "summary"
            if result.pr_url:
                edge = _edge(src, ItemState.IN_REVIEW, "T4", "success with a pull request")
            elif spec.publish.type == "repos" and result.branch and spec.publish.push_to is None:
                # A torca repos result waits in the store until it is promoted or merged.
                edge = _edge(src, ItemState.IN_REVIEW, "T4", "success with a result in torca repos")
            else:
                edge = _edge(src, ItemState.DONE, "T5", "success without a pull request")
            return Decision(outcome, edge, None, Counted.ATTEMPT, comment_kind=comment)

        case Outcome.NO_CHANGES:
            if on_no_changes == "done":
                edge = _edge(src, ItemState.DONE, "T5", "no_changes with on_no_changes = done")
                return Decision(outcome, edge, None, Counted.ATTEMPT, comment_kind="no_changes")
            return _blocked(outcome, src, "no_changes")

        case Outcome.TASK_FAILED | Outcome.TIMEOUT:
            if cause in (
                Cause.WORKFLOW_PUSH_REFUSED,
                Cause.BASE_MISSING,
                Cause.RUNNER_CREDENTIALS,
            ):
                return _blocked(outcome, src, "blocked")
            comment = "budget_stop" if cause is Cause.BUDGET_STOP else "retry"
            if item.attempts + 1 < retry_cfg.task_attempts:
                return _requeue(outcome, src, Counted.ATTEMPT, 0, comment)
            return _blocked(outcome, src, "budget_stop" if comment == "budget_stop" else "blocked")

        case Outcome.INFRA_FAILURE:
            used = item.infra_failures
            if used < len(retry_cfg.infra_backoff):
                backoff = (
                    0 if cause is Cause.HOST_LOST and used == 0 else retry_cfg.infra_backoff[used]
                )
                decision = _requeue(outcome, src, Counted.INFRA, backoff, "retry")
            else:
                decision = Decision(
                    outcome,
                    _edge(src, ItemState.BLOCKED, "T8", "infra retries exhausted"),
                    None,
                    Counted.INFRA,
                    notify_kinds=("blocked",),
                    comment_kind="blocked",
                )
            if cause is Cause.HOST_LOST:
                kinds: tuple[NoticeKind, ...] = (*decision.notify_kinds, "host_offline")
                decision = replace(decision, notify_kinds=kinds)
            return decision

        case Outcome.QUOTA_EXHAUSTED:
            return Decision(
                outcome,
                _edge(src, ItemState.READY, _release_id(src), "deferred: quota"),
                "ready",
                Counted.NONE,
                pause=quota_pause(result, spec, quota_cfg, now),
                notify_kinds=("quota_pause",),
                comment_kind="quota_pause",
            )

        case Outcome.AUTH_EXPIRED:
            edge = _edge(src, ItemState.READY, _release_id(src), "deferred: login rejected")
            if cause is Cause.PUBLISHER_AUTH:
                return Decision(
                    outcome,
                    edge,
                    "ready",
                    Counted.NONE,
                    pause=publisher_auth_pause(spec, now, missing=has_no_token(result)),
                    notify_kinds=("auth_expired",),
                    comment_kind="publisher_auth",
                )
            # The agent's login: a sticky flag on that machine and runner, never a pause.
            return Decision(
                outcome,
                edge,
                "ready",
                Counted.NONE,
                notify_kinds=("auth_expired",),
                comment_kind="auth_expired",
            )

        case Outcome.CANCELLED:
            edge = _edge(src, ItemState.CANCELLED, "T13", "torca ticket cancel")
            return Decision(outcome, edge, None, Counted.NONE)

        case Outcome.DECLINED:  # pragma: no cover - handled above
            raise AssertionError("unreachable")


def _answer(result: JobResult, item: WorkItem, outcome: Outcome, src: ItemState) -> Decision:
    """A report or review that ran to the end: done with its answer, else blocked (not retried)."""
    if not result.summary_md.strip():
        return _blocked(outcome, src, "no_answer")
    verdict: Verdict | None = None
    if item.delivers is Delivers.REVIEW:
        verdict = parse_verdict(result.summary_md)
        if verdict is None:
            return _blocked(outcome, src, "no_verdict")
    edge = _edge(src, ItemState.DONE, "T5", f"{item.delivers.value} finished with an answer")
    kind: CommentKind = "reviewed" if item.delivers is Delivers.REVIEW else "reported"
    return Decision(outcome, edge, None, Counted.ATTEMPT, comment_kind=kind, verdict=verdict)


def _requeue(
    outcome: Outcome, src: ItemState, counted: Counted, backoff_s: int, comment: CommentKind
) -> Decision:
    return Decision(
        outcome,
        _edge(src, ItemState.RETRY, "T7", "requeue: release(to='retry'), then the next run"),
        "retry",
        counted,
        requeue=True,
        backoff_s=backoff_s,
        comment_kind=comment,
    )


def _blocked(outcome: Outcome, src: ItemState, comment: CommentKind) -> Decision:
    return Decision(
        outcome,
        _edge(src, ItemState.BLOCKED, "T8", "gave up"),
        None,
        Counted.ATTEMPT,
        notify_kinds=("blocked",),
        comment_kind=comment,
    )
