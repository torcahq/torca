"""One short answer on a ticket: why it waits, its run, what was pushed and what failed.

``ticket show --short``, ``ticket show --short --json`` and the MCP tool ``ticket_show`` read it.
Everything comes from the store: the stored wait reason, the ticket row and the newest
``job.finished`` event, never from the agent's own text. Only the host's last report (``run
.last_seen_at``) and the log (``include`` ``log``) are read from Prefect, and when Prefect cannot be
read the field is ``null`` (or says why) and the rest is still answered.

Field names are stable and always present; a value that is not known is ``None``. The texts here
are redacted but not quoted: the caller quotes what other people and agents wrote (``failure.text``,
the log, the body).
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import datetime

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.cause import Cause, cause_of
from torca.control import NotFound, ViewModel
from torca.control import tickets as tickets_control
from torca.core.report import FINISHED_EVENT, parse_job_key
from torca.model import OUTCOME_COUNTED, Counted, ItemState, Outcome, job_key
from torca.prefect_io import PrefectError
from torca.redact import redact
from torca.store import Event, Ticket, WaitReasonRow

__all__ = [
    "INCLUDE",
    "LOG_BYTES",
    "LOG_LINES",
    "FailureView",
    "ReasonView",
    "ResultView",
    "RunView",
    "ShortAnswer",
    "TicketSummary",
    "answer",
    "summary",
]

BLOCKED_TEXT = "blocked: it needs a person"
"""The reason text torca writes itself; any other ``blocked`` text is a flag an agent wrote."""
INCLUDE = ("body", "summary", "log", "runs", "history", "report")
"""What ``include`` may name; the default answer is the summary alone."""
LOG_LINES = 40
LOG_BYTES = 8 * 1024
FAILURE_CHARS = 500
RUNS_SHOWN = 20
HISTORY_SHOWN = 50
_EVENT_TEXT_CHARS = 300


class ReasonView(ViewModel):
    """Why a ticket does not move. ``code`` is the stored wait reason's (``full``, ``overlap``,
    ``after``, ``paused`` …), or ``held``, ``blocked`` or ``retry`` for a ticket in that state."""

    code: str
    text: str
    ticket: int | None
    path: str | None


class RunView(ViewModel):
    number: int | None
    host: str | None
    runner: str | None
    model: str | None
    attempt: int | None
    tries_left: int | None
    started_at: datetime | None
    ended_at: datetime | None
    last_seen_at: datetime | None
    cost_usd: float | None
    budget_usd: float | None


class ResultView(ViewModel):
    pr_url: str | None
    branch: str | None
    head_sha: str | None
    #: True only when torca itself pushed it: the publish step records ``commit`` and ``branch``
    #: once the push succeeded. ``None``: torca does not know.
    pushed: bool | None
    checks_run: bool | None
    checks_passed: bool | None
    base_commit: str | None


class FailureView(ViewModel):
    kind: str
    text: str | None


class TicketSummary(ViewModel):
    id: int
    title: str
    state: str
    repo: str
    queue: str | None
    group: str | None
    external_ref: str | None
    priority: int
    updated_at: datetime
    reason: ReasonView | None
    run: RunView
    result: ResultView
    failure: FailureView | None
    next: list[str]


class LogView(ViewModel):
    """The tail of the newest run's log; ``error`` says why ``text`` is ``None``."""

    text: str | None
    error: str | None


class RunRow(ViewModel):
    """One reported run, for ``include`` ``runs``."""

    number: int | None
    host: str | None
    runner: str | None
    started_at: datetime | None
    ended_at: datetime | None
    cost_usd: float | None
    outcome: str | None
    result: ResultView
    failure: FailureView | None


class HistoryRow(ViewModel):
    """One event of the ticket, for ``include`` ``history``; ``text`` was written by others."""

    at: datetime
    kind: str
    text: str


class ReportAnswer(ViewModel):
    """The latest report of the ticket, for ``include`` ``report``."""

    text: str
    commit: str | None
    from_ref: str | None
    truncated: bool
    run: int
    at: datetime


class ShortAnswer(ViewModel):
    """The summary and what ``include`` asked for; a part not asked for is ``None``."""

    summary: TicketSummary
    #: The ticket text, the result summary and the history are written by others: quote them.
    body: str | None = None
    result_summary: str | None = None
    log: LogView | None = None
    runs: list[RunRow] | None = None
    history: list[HistoryRow] | None = None
    #: The latest report (its text was written by an agent: quote it); ``None`` when there is none
    #: or it was not asked for.
    report: ReportAnswer | None = None


# ----------------------------------------------------------------------------------- the events


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _safe(value: object) -> str | None:
    """Text from the store or an event that others wrote, redacted."""
    text = _text(value)
    return None if text is None else redact(text)


def _flag(value: object) -> bool | None:
    return value if isinstance(value, bool) else None


def _number(value: object) -> float | None:
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def _time(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None


def _run_of(event: Event) -> int | None:
    try:
        return parse_job_key(event.job_key or "").run
    except ValueError:
        return None


def finished_events(events: Sequence[Event]) -> list[Event]:
    """The ``job.finished`` events, oldest run first (an event is its run's report)."""
    done = [e for e in events if e.type == FINISHED_EVENT]
    return sorted(done, key=lambda e: (_run_of(e) or 0, e.id))


def _kind(data: Mapping[str, object]) -> str | None:
    """The failure kind of one ``job.finished``; ``None`` for a run that did not fail."""
    raw_cause = _text(data.get("cause"))
    cause, _ = cause_of(
        Cause.read(raw_cause),
        [],
        _text(data.get("detail")) or "",
        _text(data.get("decline_reason")),
    )
    ran, passed = _flag(data.get("verify_ran")), _flag(data.get("verify_passed"))
    checks_failed = ran is True and passed is False
    if cause is Cause.MERGE_CONFLICT:
        return "conflict"
    if cause is Cause.BUDGET_STOP:
        return "budget"
    if cause is Cause.PAUSED:
        return None
    outcome, unknown = Outcome.read(_text(data.get("outcome")) or _text(data.get("decided")))
    if unknown is not None or (not data.get("outcome") and not data.get("decided")):
        return "other"
    if outcome in (Outcome.SUCCESS, Outcome.NO_CHANGES):
        return "checks" if checks_failed else None
    if outcome is Outcome.TASK_FAILED:
        return "checks" if checks_failed else "agent"
    if outcome is Outcome.TIMEOUT:
        return "timeout"
    if outcome is Outcome.QUOTA_EXHAUSTED:
        return "quota"
    if outcome in (Outcome.INFRA_FAILURE, Outcome.AUTH_EXPIRED) or cause in (
        Cause.HOST_LOST,
        Cause.PUBLISHER_AUTH,
    ):
        return "infrastructure"
    if outcome in (Outcome.DECLINED, Outcome.CANCELLED):
        return None
    return "other"


def _cut(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _failure(data: Mapping[str, object]) -> FailureView | None:
    kind = _kind(data)
    if kind is None:
        return None
    detail = _text(data.get("detail"))
    return FailureView(kind=kind, text=None if detail is None else _cut(redact(detail), 500))


def _result(data: Mapping[str, object] | None) -> ResultView:
    """What was published. An event of an older version without a fact gives ``None`` for it."""
    d = data or {}
    commit, branch = _text(d.get("commit")), _text(d.get("branch"))
    return ResultView(
        pr_url=_safe(d.get("pr_url")),
        branch=None if branch is None else redact(branch),
        head_sha=None if commit is None else redact(commit),
        # The publish step records commit and branch only once the push succeeded.
        pushed=True if commit and branch else None,
        checks_run=_flag(d.get("verify_ran")),
        checks_passed=_flag(d.get("verify_passed")),
        base_commit=_safe(d.get("base_commit")),
    )


# --------------------------------------------------------------------------------- the pieces


def _reason(
    ticket: Ticket,
    stored: WaitReasonRow | None,
    flags: Sequence[str],
    pause: tuple[str, str] | None,
) -> ReasonView | None:
    state = ticket.state
    if state is ItemState.HELD:
        return ReasonView(
            code="held", text="held: a person has to approve it", ticket=None, path=None
        )
    if state is ItemState.BLOCKED:
        text = flags[-1] if flags else BLOCKED_TEXT
        return ReasonView(code="blocked", text=_cut(redact(text), 300), ticket=None, path=None)
    if state is ItemState.RETRY:
        return ReasonView(
            code="retry", text="waits to run again after a failure", ticket=None, path=None
        )
    if state is not ItemState.READY:
        return None
    if stored is not None:
        args = stored.args
        named = args.get("ticket")
        many = args.get("tickets")
        if named is None and isinstance(many, list) and many:
            named = many[0]
        return ReasonView(
            code=stored.code,
            text=redact(stored.text),
            ticket=int(str(named)) if str(named).isdigit() else None,
            path=redact(str(args["path"])) if args.get("path") else None,
        )
    if pause is not None:
        return ReasonView(code="paused", text=pause[0], ticket=None, path=None)
    return None


def _last_seen(
    ctx: tickets_control._Context, job_key: str | None, host: str | None
) -> datetime | None:
    """The time of the host's last report that lists the run as running; ``None`` if unknown."""
    if job_key is None:
        return None
    try:
        port = tickets_control.connect(ctx.config, tickets_control._SHOW_TIMEOUT_S)
        reports = port.read_host_reports()
    except Exception:  # Prefect is optional for this fact
        return None
    for name, report in reports.items():
        if (host is None or name == host) and any(j.job_key == job_key for j in report.running):
            return report.ts
    return None


def _run(
    ctx: tickets_control._Context,
    ticket: Ticket,
    latest: Event | None,
    resolved: Mapping[str, object],
) -> RunView:
    config: TorcaConfig = ctx.config
    data = latest.data if latest is not None else {}
    finished_run = None if latest is None else _run_of(latest)
    current = latest is not None and finished_run == ticket.runs
    live = ticket.state in (ItemState.CLAIMED, ItemState.RUNNING)
    limits = resolved.get("limits")
    budget = limits.get("budget_usd") if isinstance(limits, Mapping) else None
    host = _text(data.get("host")) if current else None
    key = _job_key(ctx, ticket) if live else None
    attempt = _attempt(ticket, latest, current, live)
    tries_used = ticket.attempts + 1 if live else ticket.attempts
    return RunView(
        number=ticket.runs or None,
        host=None if host is None else redact(host),
        runner=_safe(data.get("runner")) if current else _safe(resolved.get("runner")),
        # The model is not in the event: it is the one the ticket resolves to, for a run under way.
        model=None if current else _text(resolved.get("model")),
        attempt=attempt,
        tries_left=max(0, config.retry.task_attempts - tries_used) if ticket.runs else None,
        started_at=_time(data.get("started_at")) if current else None,
        ended_at=(_time(data.get("decided_at")) or (latest.ts if latest else None))
        if current
        else None,
        last_seen_at=_last_seen(ctx, key, host) if live else None,
        cost_usd=_number(data.get("cost_usd")) if current else None,
        budget_usd=_number(budget),
    )


def _attempt(ticket: Ticket, latest: Event | None, current: bool, live: bool) -> int | None:
    """The attempt number of the ticket's run, or ``None`` when it cannot be told.

    A run under way is the attempt after the ones counted so far. For a ticket that is not live,
    ``ticket.attempts`` is only the run's number when the newest event is for the current run and
    its outcome counts as an attempt; a requeue sets the counter back to 0 and a run lost to the
    infrastructure or stopped by quota does not count, so otherwise the number is not known.
    """
    if not ticket.runs:
        return None
    if live:
        return ticket.attempts + 1
    if latest is None or not current or ticket.attempts < 1:
        return None
    raw = _text(latest.data.get("outcome")) or _text(latest.data.get("decided"))
    outcome, unknown = Outcome.read(raw)
    if raw is None or unknown is not None:
        return None
    return ticket.attempts if OUTCOME_COUNTED[outcome] is Counted.ATTEMPT else None


def _job_key(ctx: tickets_control._Context, ticket: Ticket) -> str | None:
    from torca.paths import data_dir, installation_id

    if not ticket.runs:
        return None
    try:
        installation = ctx.config.bridge.installation or installation_id(
            data_dir(ctx.config.bridge.data_dir)
        )
        return job_key(str(installation), ctx.tracker.name, str(ticket.id), ticket.runs)
    except (ValueError, OSError):
        return None  # the last-seen time is an extra: do without it


_SLOT_CODES = frozenset({"full", "machines", "max_claims", "cap"})


def _next(
    ticket: Ticket,
    reason: ReasonView | None,
    failure: FailureView | None,
    pr: str | None,
    pause: str | None = None,
) -> list[str]:
    n = ticket.id
    state = ticket.state
    if state is ItemState.HELD:
        return [
            f"A person approves it: torca ticket approve {n}",
            "Caller: nothing to do until it is approved.",
        ]
    if state is ItemState.READY:
        if reason is None:
            return ["Caller: wait; the next intake pass starts it."]
        if reason.code == "push_to":
            return [
                f"Caller: wait; it starts when that ticket has pushed or ended ({reason.text})."
            ]
        if reason.code in ("after", "overlap") and reason.ticket is not None:
            return [f"Caller: wait for ticket {reason.ticket}; it starts when that one is done."]
        if reason.code == "paused":
            if pause is None:
                return ["A person looks at the pauses: torca status", "Then: torca resume <scope>"]
            return [
                "A person sees the pauses with: torca status",
                f"Lift this one with: torca resume {pause}",
            ]
        if reason.code in _SLOT_CODES:
            return [f"Caller: wait; it starts when a slot is free ({reason.text})."]
        if reason.code == "after_pass":
            return [
                "A person looks at the review it waits for; it starts when that review says "
                f"PASS ({reason.text}).",
                "Caller: do not retry; report it to a person if the review did not pass.",
            ]
        if reason.code in ("after", "overlap"):
            return [
                f"Caller: wait; it starts when the ticket it waits for is done ({reason.text})."
            ]
        if reason.code == "budget":
            return [
                f"A person raises the budget or waits for its reset: torca status ({reason.text})",
                "Caller: do not retry; report it to a person.",
            ]
        if reason.code == "quota":
            return [f"Caller: wait for the quota window to reopen ({reason.text}); then ask again."]
        return [
            f"A person fixes the configuration: torca status ({reason.text})",
            "Caller: do not retry; report it to a person.",
        ]
    if state in (ItemState.CLAIMED, ItemState.RUNNING):
        return ["Caller: wait for the run to end and ask again."]
    if state is ItemState.RETRY:
        return ["Caller: wait; torca runs it again."]
    if state is ItemState.IN_REVIEW:
        where = pr or "its pull request"
        return [f"A person reviews and merges {where}.", "Caller: nothing to do."]
    if state is ItemState.BLOCKED:
        lines = [f"A person reads why: torca ticket show {n}", f"Then: torca ticket requeue {n}"]
        if failure is not None and failure.kind == "conflict":
            lines.insert(1, "The branch conflicts with its base: rebase it or requeue.")
        return [*lines, "Caller: do not retry; report it to a person."]
    return ["Nothing to do."]


def _parts(
    config_path: str | None, ticket_id: int
) -> tuple[tickets_control._Context, Ticket, TicketSummary, list[Event]]:
    ctx = tickets_control._open(config_path)
    with tickets_control._errors():
        ticket = tickets_control._require(ctx, ticket_id)
        events = ctx.store.list_events(ticket.id)
        ticket_events = ctx.store.ticket_events(ticket.id)
        stored = (
            ctx.store.wait_reasons(ticket.id).get(ticket.id)
            if ticket.state is ItemState.READY
            else None
        )
        try:
            queue: queue_store.Queue | None = queue_store.queue_of_ticket(
                ctx.store, ticket, ctx.config
            )
        except queue_store.QueueNotFound:
            queue = None
        try:
            resolved = tickets_control._resolved(ctx, ticket.id)
        except NotFound:
            resolved = {}
        if "error" in resolved:
            resolved = {}
        flags = tickets_control._current_flags(ticket.state, ticket_events)
        finished = finished_events(events)
        latest = finished[-1] if finished else None
        in_step = latest is not None and _run_of(latest) == ticket.runs
        data = latest.data if latest is not None and in_step else None
        pause = (
            tickets_control._paused_scope(ctx, ticket.project, _text(resolved.get("runner")), queue)
            if ticket.state is ItemState.READY and stored is None
            else None
        )
        reason = _reason(ticket, stored, flags, pause)
        failure = None if data is None else _failure(data)
        result = _result(data)
        built = TicketSummary(
            id=ticket.id,
            title=redact(ticket.title),
            state=ticket.state.value,
            repo=ticket.project,
            queue=None if queue is None else queue.name,
            group=_safe(ticket.group),
            external_ref=_safe(ticket.external_ref),
            priority=ticket.priority,
            updated_at=ticket.updated_at,
            reason=reason,
            run=_run(ctx, ticket, latest, resolved),
            result=result,
            failure=failure,
            next=_next(
                ticket,
                reason,
                failure,
                _safe(ticket.pr_url) or result.pr_url,
                None if pause is None else pause[1],
            ),
        )
    return ctx, ticket, built, finished


def summary(config_path: str | None, ticket_id: int) -> TicketSummary:
    """The short answer on one ticket. Raises :class:`NotFound` for an unknown ticket."""
    return _parts(config_path, ticket_id)[2]


# -------------------------------------------------------------------------------- the extras


def tail(lines: Sequence[str], count: int = LOG_LINES, limit: int = LOG_BYTES) -> str:
    """The last ``count`` lines, cut from the front to at most ``limit`` bytes of UTF-8."""
    text = "\n".join(lines[-count:])
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return "…" + raw[-limit:].decode("utf-8", errors="ignore")


def _log(config_path: str | None, ticket_id: int) -> LogView:
    """The newest run's log. A log that cannot be read says why; it never fails the answer."""
    from torca.config.load import load_config
    from torca.control import jobs

    try:
        view = jobs.logs(load_config(config_path), str(ticket_id))
    except NotFound:
        return LogView(text=None, error="the ticket has no run yet, so there is no log")
    except Exception as error:  # a log is a courtesy: say why it is missing
        why = redact(str(error)) or type(error).__name__
        if isinstance(error, PrefectError) or "refused" in why or "unreachable" in why:
            why = f"the run server cannot be read ({why}); try again, or `torca logs {ticket_id}`"
        return LogView(text=None, error=_cut(why, 300))
    lines = [line for entry in view.lines for line in redact(entry.message).splitlines()]
    return LogView(text=redact(tail(lines)), error=None)


def _runs(finished: Sequence[Event]) -> list[RunRow]:
    return [
        RunRow(
            number=_run_of(event),
            host=_safe(event.data.get("host")),
            runner=_safe(event.data.get("runner")),
            started_at=_time(event.data.get("started_at")),
            ended_at=_time(event.data.get("decided_at")) or event.ts,
            cost_usd=_number(event.data.get("cost_usd")),
            outcome=_safe(event.data.get("outcome")),
            result=_result(event.data),
            failure=_failure(event.data),
        )
        for event in reversed(finished)
    ][:RUNS_SHOWN]


def answer(config_path: str | None, ticket_id: int, include: Collection[str] = ()) -> ShortAnswer:
    """The summary and the parts ``include`` names (see :data:`INCLUDE`).

    An unknown name is an error that lists the valid ones. The summary is always there.
    """
    unknown = sorted(set(include) - set(INCLUDE))
    if unknown:
        raise tickets_control.TicketError(
            f"unknown include {', '.join(unknown)}; valid: {', '.join(INCLUDE)}"
        )
    ctx, ticket, built, finished = _parts(config_path, ticket_id)
    wanted = set(include)
    result_summary = None
    if "summary" in wanted:
        key = f"comment:{ticket.id}:result:"
        with tickets_control._errors():
            events = ctx.store.ticket_events(ticket.id)
        found = [e.body for e in events if (e.dedup_key or "").startswith(key)]
        result_summary = redact(found[-1]) if found else None
    history = None
    if "history" in wanted:
        with tickets_control._errors():
            events = ctx.store.ticket_events(ticket.id)
        history = [
            HistoryRow(at=e.ts, kind=e.kind, text=_cut(redact(e.body), _EVENT_TEXT_CHARS))
            for e in events[-HISTORY_SHOWN:]
        ]
    report = None
    if "report" in wanted:
        with tickets_control._errors():
            reports = ctx.store.reports(ticket.id)
        if reports:
            last = reports[-1]
            report = ReportAnswer(
                text=redact(last.text),
                commit=last.commit,
                from_ref=redact(last.from_ref) if last.from_ref else None,
                truncated=last.truncated,
                run=last.run,
                at=last.at,
            )
    return ShortAnswer(
        summary=built,
        body=redact(ticket.body) if "body" in wanted else None,
        result_summary=result_summary,
        log=_log(config_path, ticket.id) if "log" in wanted else None,
        runs=_runs(finished) if "runs" in wanted else None,
        history=history,
        report=report,
    )
