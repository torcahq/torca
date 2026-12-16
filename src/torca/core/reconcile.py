"""The reconcile pass: find what a crash left behind and repair it (SPEC §9, §3.4, §4.7, R31).

The thin Prefect flow is :func:`torca.flows.reconcile.reconcile`, served by ``torca bridge run``
every ``[reconcile] interval_s`` with concurrency 1. Everything it does is here, with its I/O passed
in as :class:`ReconcileDeps`, so it runs the same against the real services and their doubles.

One pass makes these repairs, in this order:

(a) **Lease** (J10, §9.2): a Running or Pending job run tagged ``torca-host:<host>`` whose host's
    worker heartbeat **and** host report ``ts`` are both older than ``lease_timeout_s`` (or
    missing) is forced to ``Crashed``, and its report run is created with an ``infra_failure``
    result whose detail starts with :data:`~torca.policy.HOST_LOST_DETAIL`. The operator gets one
    ``host_offline`` notice per host and outage.
(b) **Running on a live host but not in its report** (the V11 fallback) is **not built**: V11 was
    confirmed in the M0 spike (``docs/prefect-notes.md``), so Prefect itself marks a killed
    flow-run process Crashed, and (c) reports for it.
(c) **Missing report** (J11): the job run of a claimed ticket's current run is final, has no
    report run, and ended more than ``report_grace_s`` ago: its report run is created with a
    synthesised ``infra_failure`` result.
(d) **Pending too long** (J3): a job run Pending for more than ``pending_timeout_s`` is set back to
    Scheduled, and that counts as a decline of the run; after ``max_declines`` of them it is
    forced to ``Crashed`` and reported as ``infra_failure`` instead.
(e) **Orphan claim** (§9.3): a ``claimed`` ticket with no job run for its key ``claim_grace_s``
    after the claim gets its job submitted with the same key.
(f) **Pull requests** (F15, T9): an ``in_review`` ticket with a pull request becomes ``done`` when
    the forge reports the pull request merged, and ``blocked`` (with a comment) when it was closed
    without a merge. ``open`` and ``none`` change nothing.

**One writer of ticket state.** The reconciler never decides what a job's end means for its
ticket: (a), (c) and (d) create the report run (idempotency key ``report:<job_key>``) and the
report flow does the rest. Only (f), whose owner is the reconciler (T9), moves tickets.

**A failed call is not evidence.** When a Prefect, tracker or forge call fails, the check that
needed it is skipped for this pass (and named in :attr:`ReconcileOutcome.skipped`); an empty
answer is only believed when the call succeeded.

**Idempotent.** Every repair changes the state it was found in (a run is no longer active, a
report or job run exists, a ticket left ``in_review``), and every event has a dedup key, so a
second pass over the same state does nothing.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, cast

from torca import paths, plugins
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.core.report import parse_job_key
from torca.model import ItemState, Outcome, WorkItem, job_key
from torca.notify import notify
from torca.plugins import (
    ItemRef,
    Notification,
    Notifier,
    Publisher,
    PublisherError,
    TrackerAdapter,
    TrackerError,
    TrackerUnavailable,
)
from torca.policy import HOST_LOST_DETAIL
from torca.prefect_io import (
    HOST_TAG_PREFIX,
    POOL,
    PrefectError,
    RunInfo,
    StateInfo,
    StateType,
    TerminalState,
    WorkerInfo,
)
from torca.redact import redact
from torca.store import Store

__all__ = [
    "KEY_TAG_PREFIX",
    "REPORT_TAG_PREFIX",
    "V11_CONFIRMED",
    "PrefectPort",
    "ReconcileDeps",
    "ReconcileOutcome",
    "Repair",
    "RepairKind",
    "bridge_publisher",
    "reconcile_pass",
]

V11_CONFIRMED = True
"""M0 spike, ``docs/prefect-notes.md``: Prefect marks a killed flow-run process Crashed, so the
fallback repair (b) is not built."""

KEY_TAG_PREFIX = "torca-key:"
"""The tag that carries a job run's key (:func:`torca.prefect_io.job_tags`)."""

REPORT_TAG_PREFIX = "torca-report:"
"""The tag that carries a report run's job key (:func:`torca.prefect_io.report_tags`)."""

REPORT_MISSING_DETAIL = "report missing:"
"""Detail prefix of the result synthesised for a run that ended without a report (J11)."""

PENDING_DETAIL = "declined:"
"""Detail prefix of the result synthesised for a run that stayed Pending too often (J3)."""

_ACTIVE = (StateType.RUNNING, StateType.PENDING)
_CRASHED = TerminalState(StateType.CRASHED, "Crashed")

_log = logging.getLogger(__name__)


class RepairKind:
    """The names of the repairs, as used in :class:`Repair` and the event types."""

    LEASE = "lease_expired"
    REPORT_MISSING = "report_missing"
    PENDING = "pending_timeout"
    PENDING_GAVE_UP = "pending_gave_up"
    ORPHAN_CLAIM = "orphan_claim"
    PR_MERGED = "pr_merged"
    PR_CLOSED = "pr_closed"
    HOST_OFFLINE = "host_offline"


# ------------------------------------------------------------------------------------ ports


class PrefectPort(Protocol):
    """What the reconciler needs from :mod:`torca.prefect_io` (or its double)."""

    def find_runs(
        self, tags: Iterable[str], states: Iterable[StateType] | None = None
    ) -> list[RunInfo]: ...

    def get_run(self, run_id: str) -> RunInfo: ...

    def set_run_state(
        self,
        run_id: str,
        state: StateType | TerminalState | StateInfo,
        force: bool = False,
        *,
        message: str | None = None,
    ) -> bool: ...

    def submit_job(self, spec: JobSpec, scheduled_time: datetime | None = None) -> RunInfo: ...

    def submit_report(self, result: JobResult) -> RunInfo: ...

    def list_workers(self, pool: str) -> list[WorkerInfo]: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


def bridge_publisher(config: TorcaConfig, name: str) -> Publisher | None:
    """The publisher ``[publishers.<name>]`` as the Bridge uses it: to read pull request state
    with its ``read_token`` (which falls back to ``token``). ``None`` if it is not configured."""
    cfg = config.publishers.get(name)
    if cfg is None:
        return None
    cls = plugins.load("publisher", cfg.type)
    return cast("Publisher", cls(token=cfg.token, read_token=cfg.read_token))


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ReconcileDeps:
    """The reconcile pass's I/O.

    ``notifiers`` replaces the channels built from ``[notify]``. ``publisher`` builds the publisher
    of a ``[publishers.<name>]`` entry (default :func:`bridge_publisher`).
    """

    config: TorcaConfig
    tracker: TrackerAdapter
    store: Store
    prefect: PrefectPort
    clock: Callable[[], datetime] = _utc_now
    notifiers: Mapping[str, Notifier] | None = None
    publisher: Callable[[str], Publisher | None] | None = None
    installation: str | None = None
    """The installation id in job keys; default ``[bridge].installation``, else the stored id."""
    pool: str = POOL

    def installation_id(self) -> str:
        """The installation id intake uses in job keys (same rule as intake)."""
        if self.installation:
            return self.installation
        if self.config.bridge.installation:
            return self.config.bridge.installation
        return paths.installation_id(paths.data_dir(self.config.bridge.data_dir))


@dataclass(frozen=True, slots=True)
class Repair:
    """One repair: its kind, what it was done to (a job key, ticket or host) and why."""

    kind: str
    subject: str
    detail: str = ""


@dataclass
class ReconcileOutcome:
    """What one pass did (returned by the flow, for logs and tests)."""

    repairs: list[Repair] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    """Checks skipped because a call failed (``<check>: <reason>``)."""

    def kinds(self) -> list[str]:
        """The repair kinds, in order."""
        return [r.kind for r in self.repairs]

    def as_dict(self) -> dict[str, Any]:
        """A JSON-ready form."""
        return {
            "repairs": [
                {"kind": r.kind, "subject": r.subject, "detail": r.detail} for r in self.repairs
            ],
            "skipped": list(self.skipped),
        }


# ---------------------------------------------------------------------------------- helpers


def _aware(moment: datetime) -> datetime:
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def _tag_value(run: RunInfo, prefix: str) -> str | None:
    return next((t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)), None)


def _ticket_id(key: str) -> int | None:
    """The torca tickets row of a job key's item, or ``None``."""
    try:
        item_id = parse_job_key(key).id
    except ValueError:
        return None
    return int(item_id) if item_id.isascii() and item_id.isdigit() else None


class _AlwaysSend:
    """Dedup that lets a notice through but still marks it sent in the store.

    Used once the reconciler has decided, by an event, that this notice is due; marking it keeps
    the report flow's own notice with the same dedup key quiet within the cooldown.
    """

    def __init__(self, store: Store) -> None:
        self._store = store

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        del dedup_key, cooldown, now
        return True

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self._store.mark_notified(dedup_key, now)


# ------------------------------------------------------------------------------- the pass


def reconcile_pass(deps: ReconcileDeps) -> ReconcileOutcome:
    """Run every repair once (see the module docstring); safe to call again at any time."""
    return _Pass(deps).run()


class _Pass:
    def __init__(self, deps: ReconcileDeps) -> None:
        self.deps = deps
        self.cfg = deps.config.reconcile
        self.now = _aware(deps.clock())
        self.out = ReconcileOutcome()
        self._publishers: dict[str, Publisher | None] = {}

    def run(self) -> ReconcileOutcome:
        active = self._active_runs()
        if active is not None:
            handled = self._leases(active)
            self._pending([r for r in active if r.id not in handled])
        tickets = self._claimed_tickets()
        if tickets is not None:
            self._claims(tickets)
            self._pull_requests(tickets)
        return self.out

    # ------------------------------------------------------------------------- bookkeeping

    def _skip(self, check: str, exc: BaseException) -> None:
        reason = redact(str(exc)) or type(exc).__name__
        _log.warning("reconcile: %s skipped this pass: %s", check, reason)
        self.out.skipped.append(f"{check}: {reason}")

    def _repair(
        self,
        kind: str,
        subject: str,
        detail: str,
        *,
        dedup_key: str,
        job_key: str | None = None,
        ticket_id: int | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> None:
        """Record a repair: in the outcome, the log and as the event ``reconcile.<kind>``."""
        self.deps.store.append_event(
            f"reconcile.{kind}",
            dedup_key=dedup_key,
            job_key=job_key,
            ticket_id=ticket_id,
            data={"detail": detail, **(data or {})},
        )
        _log.warning("reconcile: %s %s: %s", kind, subject, detail)
        self.out.repairs.append(Repair(kind, subject, detail))

    def _older_than(self, moment: datetime | None, seconds: float) -> bool:
        """True if ``moment`` is more than ``seconds`` ago (an unknown moment is old)."""
        return moment is None or self.now - _aware(moment) > timedelta(seconds=seconds)

    def _still_active(self, run: RunInfo, kinds: Sequence[StateType]) -> bool:
        """Read the run again just before forcing its state, so a run that ended meanwhile (and
        reported) is left alone."""
        state = self.deps.prefect.get_run(run.id).state
        return state is not None and state.type in kinds

    def _report(self, key: str, run: RunInfo, host: str, detail: str) -> None:
        """Create the report run of ``key`` with a synthesised ``infra_failure`` result."""
        result = JobResult(
            job_key=key,
            run_ref=run.id,
            outcome=Outcome.INFRA_FAILURE,
            detail=detail,
            host=host,
            ended_at=self.now,
        )
        self.deps.prefect.submit_report(result)

    # ------------------------------------------------------------------------ (a) leases

    def _active_runs(self) -> list[RunInfo] | None:
        try:
            runs = self.deps.prefect.find_runs(["torca"], _ACTIVE)
        except PrefectError as exc:
            self._skip("leases and pending runs", exc)
            return None
        return [r for r in runs if _tag_value(r, KEY_TAG_PREFIX)]

    def _leases(self, active: list[RunInfo]) -> set[str]:
        """Repair (a); returns the ids of the runs it handled."""
        on_host = [(r, h) for r in active if (h := _tag_value(r, HOST_TAG_PREFIX))]
        if not on_host:
            return set()
        try:
            workers = {w.name: w for w in self.deps.prefect.list_workers(self.deps.pool)}
            reports = self.deps.prefect.read_host_reports()
        except PrefectError as exc:
            self._skip("leases", exc)
            return set()
        handled: set[str] = set()
        lost: dict[str, datetime | None] = {}
        for run, host in on_host:
            last_seen = self._last_seen(workers.get(host), reports.get(host))
            if not self._older_than(last_seen, self.cfg.lease_timeout_s):
                continue
            key = cast("str", _tag_value(run, KEY_TAG_PREFIX))
            seen = "never" if last_seen is None else last_seen.isoformat(timespec="seconds")
            detail = f"{HOST_LOST_DETAIL} {host} not seen since {seen}"
            try:
                if not self._still_active(run, _ACTIVE):
                    continue
                if not self.deps.prefect.set_run_state(run.id, _CRASHED, True, message=detail):
                    continue
                self._report(key, run, host, detail)
            except PrefectError as exc:
                self._skip(f"lease of {key}", exc)
                continue
            handled.add(run.id)
            lost[host] = last_seen
            self._repair(
                RepairKind.LEASE,
                key,
                detail,
                dedup_key=f"lease:{key}",
                job_key=key,
                ticket_id=_ticket_id(key),
                data={"run_id": run.id, "host": host},
            )
        for host, last_seen in lost.items():
            self._host_offline(host, last_seen)
        return handled

    @staticmethod
    def _last_seen(worker: WorkerInfo | None, report: HostReport | None) -> datetime | None:
        """The newer of the host's two signals (V7: the heartbeat, not the worker status)."""
        seen = [
            _aware(t)
            for t in (
                worker.last_heartbeat_time if worker is not None else None,
                report.ts if report is not None else None,
            )
            if t is not None
        ]
        return max(seen, default=None)

    def _host_offline(self, host: str, last_seen: datetime | None) -> None:
        """One ``host_offline`` notice per host and outage (the outage is named by when the host
        was last seen)."""
        seen = "never" if last_seen is None else last_seen.isoformat(timespec="seconds")
        if not self.deps.store.append_event(
            f"reconcile.{RepairKind.HOST_OFFLINE}",
            dedup_key=f"host_offline:{host}:{seen}",
            data={"host": host, "last_seen": seen},
        ):
            return
        self.out.repairs.append(Repair(RepairKind.HOST_OFFLINE, host, f"not seen since {seen}"))
        notice = Notification(
            kind="host_offline",
            severity="warning",
            title=f"host {host} is offline",
            body_md=(
                f"No worker heartbeat or host report from {host} since {seen}. Its running jobs "
                "were set to Crashed and are retried on another host."
            ),
            dedup_key=f"host_offline:{host}",
            facts={"host": host, "last_seen": seen},
        )
        notify(
            notice,
            self.deps.config.notify,
            _AlwaysSend(self.deps.store),
            self.now,
            notifiers=self.deps.notifiers,
        )

    # ---------------------------------------------------------------- (d) pending too long

    def _pending(self, runs: list[RunInfo]) -> None:
        timeout = self.cfg.pending_timeout_s
        max_declines = self.deps.config.retry.max_declines
        for run in runs:
            state = run.state
            if state is None or state.type is not StateType.PENDING or state.timestamp is None:
                continue
            if not self._older_than(state.timestamp, timeout):
                continue
            key = cast("str", _tag_value(run, KEY_TAG_PREFIX))
            ticket_id = _ticket_id(key)
            since = _aware(state.timestamp).isoformat()
            before = [
                e
                for e in self.deps.store.list_events(ticket_id)
                if e.type == f"reconcile.{RepairKind.PENDING}" and e.job_key == key
            ]
            host = _tag_value(run, HOST_TAG_PREFIX) or ""
            try:
                if not self._still_active(run, (StateType.PENDING,)):
                    continue
                if len(before) >= max_declines:
                    detail = (
                        f"{PENDING_DETAIL} the run stayed Pending longer than {timeout} s "
                        f"{len(before) + 1} times"
                    )
                    if self.deps.prefect.set_run_state(run.id, _CRASHED, True, message=detail):
                        self._report(key, run, host, detail)
                        self._repair(
                            RepairKind.PENDING_GAVE_UP,
                            key,
                            detail,
                            dedup_key=f"pending_gave_up:{key}",
                            job_key=key,
                            ticket_id=ticket_id,
                            data={"run_id": run.id},
                        )
                    continue
                detail = f"Pending since {since}, longer than {timeout} s: rescheduled"
                if self.deps.prefect.set_run_state(
                    run.id, StateType.SCHEDULED, True, message=detail
                ):
                    self._repair(
                        RepairKind.PENDING,
                        key,
                        detail,
                        dedup_key=f"pending:{key}:{since}",
                        job_key=key,
                        ticket_id=ticket_id,
                        data={"run_id": run.id, "declines": len(before) + 1},
                    )
            except PrefectError as exc:
                self._skip(f"pending run {key}", exc)

    # ------------------------------------------------------- (c) reports and (e) orphan claims

    def _claimed_tickets(self) -> list[WorkItem] | None:
        try:
            return self.deps.tracker.list_claimed()
        except (TrackerUnavailable, TrackerError) as exc:
            self._skip("tickets", exc)
            return None

    def _claims(self, tickets: list[WorkItem]) -> None:
        installation = self.deps.installation_id()
        for item in tickets:
            if item.state not in (ItemState.CLAIMED, ItemState.RUNNING):
                continue
            if not item.extra.get("claim_id") or item.runs < 1:
                continue
            key = job_key(installation, item.ref.tracker, item.ref.id, item.runs)
            try:
                runs = self.deps.prefect.find_runs([f"{KEY_TAG_PREFIX}{key}"])
                if not runs:
                    if item.state is ItemState.CLAIMED:
                        self._orphan(item, key, installation)
                    continue
                self._missing_report(key, runs[-1])
            except PrefectError as exc:
                self._skip("claims and reports", exc)
                return

    def _claimed_at(self, item: WorkItem, key: str) -> datetime:
        """When the claim that holds ``item`` was made (its ``claim`` marker), else its update."""
        ticket_id = _ticket_id(key)
        if ticket_id is not None:
            claim = item.extra.get("claim_id")
            for event in reversed(self.deps.store.ticket_events(ticket_id)):
                if event.kind == "claim" and event.data.get("claim_id") == claim:
                    return _aware(event.ts)
        return _aware(item.updated_at)

    def _orphan(self, item: WorkItem, key: str, installation: str) -> None:
        """Repair (e): submit the job of a claim that has no run, with the same key."""
        if not self._older_than(self._claimed_at(item, key), self.cfg.claim_grace_s):
            return
        project = project_for(item, self.deps.config)
        if project is None:
            _log.warning("reconcile: orphan claim %s belongs to no configured project", key)
            return
        try:
            spec = resolve_job(item, project, self.deps.config, item.runs, installation)
        except ResolveError as exc:
            _log.warning("reconcile: cannot resubmit orphan claim %s: %s", key, exc)
            return
        run = self.deps.prefect.submit_job(spec)
        self._repair(
            RepairKind.ORPHAN_CLAIM,
            key,
            "claimed without a job run: submitted with the same key",
            dedup_key=f"orphan:{key}",
            job_key=key,
            ticket_id=_ticket_id(key),
            data={"run_id": run.id},
        )

    def _missing_report(self, key: str, run: RunInfo) -> None:
        """Repair (c): a final job run with no report run after ``report_grace_s``."""
        state = run.state
        if state is None or not state.type.is_final:
            return
        if not self._older_than(state.timestamp, self.cfg.report_grace_s):
            return
        if self.deps.prefect.find_runs([f"{REPORT_TAG_PREFIX}{key}"]):
            return
        host = _tag_value(run, HOST_TAG_PREFIX) or ""
        kind = state.type.value.title()
        ended = kind if state.name == kind else f"{kind} ({state.name})"
        if state.type is StateType.CRASHED:
            # A fenced run, or one whose process died: the host lost the job (M1-E7-S5).
            where = host or "its host"
            detail = f"{HOST_LOST_DETAIL} the run ended {ended} on {where} without a report"
        else:
            detail = f"{REPORT_MISSING_DETAIL} the run ended {ended} without a report"
        self._report(key, run, host, detail)
        self._repair(
            RepairKind.REPORT_MISSING,
            key,
            detail,
            dedup_key=f"report_missing:{key}",
            job_key=key,
            ticket_id=_ticket_id(key),
            data={"run_id": run.id},
        )

    # ------------------------------------------------------------------ (f) pull requests

    def _publisher(self, name: str) -> Publisher | None:
        if name not in self._publishers:
            build = self.deps.publisher or (lambda n: bridge_publisher(self.deps.config, n))
            try:
                self._publishers[name] = build(name)
            except (plugins.UnknownPluginError, plugins.PluginLoadError) as exc:
                _log.warning("reconcile: cannot build publisher %s: %s", name, exc)
                self._publishers[name] = None
        return self._publishers[name]

    def _pull_requests(self, tickets: list[WorkItem]) -> None:
        installation = self.deps.installation_id()
        for item in tickets:
            pr_url = item.extra.get("pr_url")
            head = item.extra.get("branch")
            if item.state is not ItemState.IN_REVIEW or not pr_url or not head:
                continue
            project = project_for(item, self.deps.config)
            proj = self.deps.config.projects.get(project) if project is not None else None
            if project is None or proj is None:
                continue
            publisher = self._publisher(proj.publisher)
            if publisher is None:
                continue
            try:  # The repository exactly as the job saw it.
                repo = resolve_job(item, project, self.deps.config, item.runs, installation).repo
            except ResolveError as exc:
                _log.warning("reconcile: cannot check the pull request of %s: %s", item.ref, exc)
                continue
            try:
                state = publisher.pr_state(repo, str(head))
            except PublisherError as exc:
                self._skip(f"pull request of ticket {item.ref}", exc)
                continue
            try:
                self._pr_moves(item, str(pr_url), state)
            except (TrackerUnavailable, TrackerError) as exc:
                self._skip(f"pull request of ticket {item.ref}", exc)

    def _pr_moves(self, item: WorkItem, pr_url: str, state: str) -> None:
        ref = ItemRef(tracker=item.ref.tracker, id=item.ref.id)
        tid = int(ref.id) if ref.id.isascii() and ref.id.isdigit() else None
        if state == "merged":
            note = f"pull request merged: {pr_url}"
            self.deps.tracker.set_state(ref, ItemState.DONE, note)
            self._repair(
                RepairKind.PR_MERGED,
                str(item.ref),
                note,
                dedup_key=f"pr_merged:{item.ref}:{pr_url}",
                ticket_id=tid,
                data={"pr_url": pr_url, "to": ItemState.DONE.value},
            )
        elif state == "closed":
            note = (
                f"The pull request {pr_url} was closed without a merge, so the ticket is blocked. "
                f"Requeue it with `torca ticket requeue {item.ref.id}` if the work is still wanted."
            )
            self.deps.tracker.comment(ref, note, f"pr_closed:{pr_url}")
            self.deps.tracker.set_state(ref, ItemState.BLOCKED, f"pull request closed: {pr_url}")
            self._repair(
                RepairKind.PR_CLOSED,
                str(item.ref),
                f"pull request closed without a merge: {pr_url}",
                dedup_key=f"pr_closed:{item.ref}:{pr_url}",
                ticket_id=tid,
                data={"pr_url": pr_url, "to": ItemState.BLOCKED.value},
            )
