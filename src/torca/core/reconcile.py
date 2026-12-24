"""The reconcile pass: find what a crash left behind and repair it (SPEC §9, §3.4, §4.7, R31).

The thin Prefect flow is :func:`torca.flows.reconcile.reconcile`, served by ``torca bridge run``
every ``[reconcile] interval_s`` with concurrency 1. Everything it does is here, with its I/O passed
in as :class:`ReconcileDeps`, so it runs the same against the real services and their doubles.

One pass makes these repairs, in this order:

(0) **Pause expiry** (§4.8): an ``auto_resume`` pause whose ``until`` has passed is removed, and
    one ``resumed`` notice is sent. Other pauses are never touched.
(a) **Lease** (J10, §9.2): a Running or Pending job run tagged ``torca-host:<host>`` whose host's
    worker heartbeat **and** host report ``ts`` are both older than ``lease_timeout_s`` (or
    missing) is forced to ``Crashed``, and its report run is created with an ``infra_failure``
    result with cause ``host_lost`` (its detail still starts with ``HOST_LOST_DETAIL``). The
    operator gets one ``host_offline`` notice per host and outage.
(b) **Running on a live host but not in its report** (the V11 fallback) is **not built**: V11 was
    confirmed in the M0 spike (``docs/prefect-notes.md``), so Prefect itself marks a killed
    flow-run process Crashed, and (c) reports for it.
    **Cancelled tickets** (§9.1 "withdrawn"): an unfinished job run of a ``cancelled`` ticket, or
    of a ticket the tracker no longer has, is cancelled with ``cancel_run``; the ticket is left as
    it is. This runs after (a), so a run on a lost host is Crashed rather than left Cancelling.
(c) **Missing report** (J11): the job run of a claimed ticket's current run is final, has no
    report run, and ended more than ``report_grace_s`` ago: its report run is created with a
    synthesised ``infra_failure`` result.
(d) **Pending too long** (J3): a job run Pending for more than ``pending_timeout_s`` is set back to
    Scheduled, and that counts as a decline of the run; after ``max_declines`` of them it is
    forced to ``Crashed`` and reported as ``infra_failure`` instead.
(e) **Orphan claim** (§9.3): a ``claimed`` ticket with no job run for its key ``claim_grace_s``
    after the claim gets its job submitted with the same key.
(f0) **Promote on pass** (R27, T9): for each project with ``promote = "on_pass"``, every
    ``in_review`` ticket with a result branch and no pull request whose newest ``job.finished``
    event passed verify (or whose project has no verify commands) is promoted with
    :func:`torca.promote.promote`: its branch is pushed to GitHub and its pull request opened. At
    most :data:`PROMOTE_LIMIT` per pass. A rejected forge token is logged at ERROR once per pass
    and stops that project's promotions for the pass. The ticket stays ``in_review``. Each pass is
    recorded per forge publisher for :mod:`torca.core.outage`.
(f) **Pull requests** (F15, T9): an ``in_review`` ticket with a pull request becomes ``done`` when
    the forge reports the pull request merged (by any merge method), and ``blocked`` (with a
    comment) when it was closed without a merge. ``open`` and ``none`` change nothing. For a
    project whose publisher is ``type = "repos"`` the forge is its ``promote_via`` publisher and
    the repository its ``repo``.
(f2) **Merged without a pull request**: an ``in_review`` ticket of a ``repos`` project with a
    result branch and no pull request becomes ``done`` when its branch is merged into the base
    branch (:meth:`~torca.codestore.CodeStore.is_merged`), after the base branch of its entry was
    fetched once in this pass (:class:`~torca.core.code_refresh.BaseRefresher`).
(g) **Expired logins** (§9.1): a host report with ``auth_failed_at`` for a runner gives one
    ``auth_expired`` notice per host and runner until a report shows the flag cleared.
(h) **Starved routes**: a configured route that no fresh, accepting host has listed for
    ``route_starved_after_s`` gives one ``route_starved`` notice, again only after a host has
    served it in between.
(i) **Extra steps**: every step module in :mod:`torca.core.steps` runs once, sorted by name
    (:mod:`torca.core.reconcile_steps`); one that raises is skipped and named in ``skipped``.

**One writer of ticket state.** The reconciler never decides what a job's end means for its
ticket: (a), (c) and (d) create the report run (idempotency key ``report:<job_key>``) and the
report flow does the rest. Only (f) and (f2), whose owner is the reconciler (T9), move tickets;
(f0) only links a pull request to a ticket that stays ``in_review``.

**A failed call is not evidence.** When a Prefect, tracker or forge call fails, the check that
needed it is skipped for this pass (and named in :attr:`ReconcileOutcome.skipped`); an empty
answer is only believed when the call succeeded.

**Idempotent.** Every repair changes the state it was found in (a run is no longer active, a
report or job run exists, a ticket left ``in_review``, a pause is gone), and every event has a
dedup key, so a second pass over the same state does nothing. What a notice has already said is
remembered in ``watch.*`` events, which mark the start and end of a starved route and of an
expired login.
"""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca import pass_time, paths, plugins
from torca.codestore import CodeStore, CodeStoreError
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.cause import Cause
from torca.contracts.hostreport import HostReport
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec, RepoRef
from torca.contracts.pauses import PausesEnvelope
from torca.control import PolicyRefused
from torca.control import machines as machines_control
from torca.core import outage, pull_snapshots, reconcile_steps
from torca.core.code_refresh import BaseRefresher
from torca.core.intake import HOST_REPORT_INTERVAL_S, READY_LIMIT
from torca.core.pull_snapshots import PassPulls
from torca.core.report import parse_job_key
from torca.core.steps import landing_act
from torca.model import ItemState, Outcome, Pause, WorkItem, job_key
from torca.notify import notify
from torca.pauses import expire
from torca.plan import FRESH_INTERVALS
from torca.plugins import (
    ItemRef,
    Notification,
    Notifier,
    Publisher,
    PublisherAuthError,
    PublisherError,
    TrackerAdapter,
    TrackerError,
    TrackerUnavailable,
)
from torca.policy import HOST_LOST_DETAIL
from torca.prefect_io import (
    HOST_TAG_PREFIX,
    KEY_TAG_PREFIX,
    PrefectError,
    RunInfo,
    StateInfo,
    StateType,
    TerminalState,
    WorkerInfo,
    key_tag,
    report_tag,
)
from torca.promote import (
    PromoteError,
    PromoteTarget,
    candidates,
    last_finished,
    promote,
    verify_ok,
)
from torca.publishers.github_app import app_kwargs
from torca.queue_store import queue_id_of_item
from torca.redact import redact
from torca.store import Event, Store, StoreError

__all__ = [
    "PROMOTE_LIMIT",
    "V11_CONFIRMED",
    "PrefectPort",
    "ReconcileDeps",
    "ReconcileOutcome",
    "Repair",
    "RepairKind",
    "bridge_publisher",
    "reconcile_pass",
    "run_steps",
]

V11_CONFIRMED = True
"""M0 spike, ``docs/prefect-notes.md``: Prefect marks a killed flow-run process Crashed, so the
fallback repair (b) is not built."""

REPORT_MISSING_DETAIL = "report missing:"
"""Detail prefix of the result synthesised for a run that ended without a report (J11)."""

PENDING_DETAIL = "declined:"
"""Detail prefix of the result synthesised for a run that stayed Pending too often (J3)."""

PROMOTE_LIMIT = 10
"""At most this many on_pass promotions are tried in one pass; the rest wait for the next."""

SLOW_PASS_S = 20.0
"""A pass that takes longer than this logs a warning naming its slowest steps."""

_slow = pass_time.SlowPassWarning()
"""The throttle of that warning. It lives in this process: when each pass runs in a new process,
every slow pass warns (``docs/operations.md``, "When a pass is slow")."""

_ACTIVE = (StateType.RUNNING, StateType.PENDING)
_UNFINISHED = (StateType.SCHEDULED, StateType.PAUSED, *_ACTIVE)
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
    PAUSE_EXPIRED = "pause_expired"
    RUN_CANCELLED = "run_cancelled"
    AUTH_EXPIRED = "auth_expired"
    ROUTE_STARVED = "route_starved"
    PROMOTED = "promoted"
    RESULT_MERGED = "result_merged"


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

    def submit_job(
        self,
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo: ...

    def submit_report(self, result: JobResult) -> RunInfo: ...

    def cancel_run(self, run_id: str, message: str = ...) -> bool: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope: ...

    def list_workers(self, pool: str) -> list[WorkerInfo]: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


def bridge_publisher(config: TorcaConfig, name: str) -> Publisher | None:
    """The publisher ``[publishers.<name>]`` as the Bridge uses it: to read pull request state
    with its ``read_token`` (which falls back to ``token``). ``None`` if it is not configured."""
    cfg = config.publishers.get(name)
    if cfg is None:
        return None
    cls = plugins.load("publisher", cfg.type)
    api = {} if cfg.api_url is None else {"api_url": cfg.api_url}
    return cast("Publisher", cls(**app_kwargs(cfg), **api))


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
    pool: str | None = None
    """The work pool whose workers the lease reads; default ``[prefect].pool``."""
    promote_target: Callable[[str], PromoteTarget] | None = None
    """Where a project's result branches are promoted to (f0); ``None`` turns (f0) off."""
    code_store: CodeStore | None = None
    """torca repos, to find results merged without a pull request (f2); ``None`` turns (f2) off."""
    monotonic: Callable[[], float] = time.monotonic
    """The clock that times the pass and its steps."""

    def pool_name(self) -> str:
        """The work pool of this installation's workers."""
        return self.pool or self.config.prefect.pool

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


def run_steps(
    deps: ReconcileDeps,
    modules: Sequence[str],
    *,
    notice: Callable[[Notification], None] | None = None,
) -> ReconcileOutcome:
    """Run only the steps ``modules`` as a pass runs them (the pass's clock, pull request
    snapshots, notices and repairs), none of the pass's own checks (``torca merger pass``).
    ``notice``: where the steps' notices go instead of the notifiers."""
    one = _Pass(deps)
    one.steps(modules, notice)
    one.pulls.log_calls()
    return one.out


class _Pass:
    def __init__(self, deps: ReconcileDeps) -> None:
        self.deps = deps
        self.cfg = deps.config.reconcile
        self.now = _aware(deps.clock())
        self.out = ReconcileOutcome()
        build = deps.publisher or (lambda n: bridge_publisher(deps.config, n))
        self.pulls = PassPulls(build)
        self.timer = pass_time.PassTimer(deps.monotonic)

    def run(self) -> ReconcileOutcome:
        try:
            self._run()
        finally:
            pass_time.report(
                _log,
                "reconcile pass",
                self.timer,
                self.timer.elapsed(),
                SLOW_PASS_S,
                f"(limit {SLOW_PASS_S:.0f} s)",
                _slow,
            )
        return self.out

    def _run(self) -> None:
        part = self.timer.part
        with part("pauses"):
            self._expire_pauses()
        with part("runs"):
            unfinished = self._unfinished_runs()
        if unfinished is not None:
            active = [r for r in unfinished if r.state is not None and r.state.type in _ACTIVE]
            with part("leases"):
                handled = self._leases(active)
            with part("cancelled"):
                handled |= self._cancelled([r for r in unfinished if r.id not in handled])
            with part("pending"):
                self._pending([r for r in active if r.id not in handled])
        with part("tickets"):
            tickets = self._claimed_tickets()
        if tickets is not None:
            with part("claims"):
                self._claims(tickets)
        with part("promote"):
            self._promote_on_pass()
        if tickets is not None:
            with part("pull_requests"):
                self._pull_requests(tickets)
            with part("merged"):
                self._merged_without_pr(tickets)
        with part("host_notices"):
            self._host_notices()
        self._extra_steps()  # times each step itself
        self.pulls.log_calls()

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

    def _report(
        self, key: str, run: RunInfo, host: str, detail: str, cause: Cause | None = None
    ) -> None:
        """Create the report run of ``key`` with a synthesised ``infra_failure`` result."""
        result = JobResult(
            job_key=key,
            run_ref=run.id,
            outcome=Outcome.INFRA_FAILURE,
            detail=detail,
            cause=cause,
            host=host,
            ended_at=self.now,
        )
        self.deps.prefect.submit_report(result)

    def _notice(self, notice: Notification) -> None:
        """Send a notice that an event has already decided is due."""
        notify(
            notice,
            self.deps.config.notify,
            _AlwaysSend(self.deps.store),
            self.now,
            notifiers=self.deps.notifiers,
        )

    # ----------------------------------------------------------------------- (i) steps

    def _extra_steps(self) -> None:
        """Run each step of :mod:`torca.core.reconcile_steps`; a failing step is skipped."""
        try:
            modules = reconcile_steps.step_modules()
        except Exception as exc:
            self._skip("steps", exc)
            return
        self.steps(modules)

    def steps(
        self, modules: Sequence[str], notice: Callable[[Notification], None] | None = None
    ) -> None:
        """Run the steps ``modules`` in order; a failing step is skipped."""
        ctx = reconcile_steps.StepContext(
            deps=self.deps,
            now=self.now,
            notice=notice or self._notice,
            repair=lambda kind, ref, detail: self._repair(
                kind, ref, detail, dedup_key=f"{kind}:{ref}"
            ),
            pulls=self.pulls,
        )
        for module in modules:
            try:
                with self.timer.part(f"step {module.rpartition('.')[2]}"):
                    reconcile_steps.load_step(module)(ctx)
            except Exception as exc:
                self._skip(f"step {module}", exc)

    # ------------------------------------------------------------------- (0) pause expiry

    def _expire_pauses(self) -> None:
        ended: list[Pause] = []

        def drop(envelope: PausesEnvelope) -> PausesEnvelope:
            # Split again inside the lock: a pause may have been extended since it was read.
            split = expire(envelope.pauses, self.now)
            ended[:] = split.expired
            return envelope.model_copy(update={"pauses": split.kept})

        try:
            if not expire(self.deps.prefect.read_pauses().pauses, self.now).expired:
                return
            self.deps.prefect.update_pauses(drop)
        except (PrefectError, ValueError) as exc:  # ValueError: an unreadable envelope
            self._skip("pauses", exc)
            return
        for pause in ended:
            scope = str(pause.scope)
            detail = f"the {pause.reason.value} pause of {scope} ended"
            since = _aware(pause.since).isoformat()
            until = "" if pause.until is None else _aware(pause.until).isoformat()
            self._repair(
                RepairKind.PAUSE_EXPIRED,
                scope,
                detail,
                dedup_key=f"pause_expired:{scope}:{since}:{until}",
                data={"scope": scope, "until": until},
            )
            self._notice(
                Notification(
                    kind="resumed",
                    severity="info",
                    title=f"{scope} resumed",
                    body_md=f"Its time was up: {detail}. Jobs it held back can start again.",
                    dedup_key=f"resumed:{scope}",
                    facts={"scope": scope},
                )
            )

    # ------------------------------------------------------------------------ (a) leases

    def _unfinished_runs(self) -> list[RunInfo] | None:
        try:
            runs = self.deps.prefect.find_runs(["torca"], _UNFINISHED)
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
            workers = {w.name: w for w in self.deps.prefect.list_workers(self.deps.pool_name())}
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
                self._report(key, run, host, detail, Cause.HOST_LOST)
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
        self._notice(
            Notification(
                kind="host_offline",
                severity="warning",
                title=f"host {host} is offline",
                body_md=(
                    f"No worker heartbeat or host report from {host} since {seen}. Its "
                    "running jobs were set to Crashed and are retried on another host."
                ),
                dedup_key=f"host_offline:{host}",
                facts={"host": host, "last_seen": seen},
            )
        )

    # -------------------------------------------------------------------- cancelled tickets

    def _cancelled(self, runs: list[RunInfo]) -> set[str]:
        """Cancel the runs of withdrawn tickets; returns the ids of those runs."""
        if not runs:
            return set()
        installation = self.deps.installation_id()
        withdrawn: set[str] = set()
        for run in runs:
            key = cast("str", _tag_value(run, KEY_TAG_PREFIX))
            try:
                parsed = parse_job_key(key)
            except ValueError:
                continue
            # Only this Bridge's own tickets: another installation's would all look "gone".
            if parsed.installation != installation or parsed.tracker != self.deps.tracker.name:
                continue
            ref = ItemRef(tracker=parsed.tracker, id=parsed.id)
            try:
                item = self.deps.tracker.get(ref)
            except (TrackerUnavailable, TrackerError) as exc:
                self._skip(f"ticket of {key}", exc)
                continue
            if item is not None and item.state is not ItemState.CANCELLED:
                continue
            withdrawn.add(run.id)
            why = "is gone from the tracker" if item is None else "is cancelled"
            detail = f"ticket {parsed.id} {why}: run cancelled"
            try:
                if not self.deps.prefect.cancel_run(run.id, detail):
                    continue  # It ended by itself, or was refused: looked at again next pass.
            except PrefectError as exc:
                self._skip(f"cancel of {key}", exc)
                continue
            self._repair(
                RepairKind.RUN_CANCELLED,
                key,
                detail,
                dedup_key=f"run_cancelled:{run.id}",
                job_key=key,
                ticket_id=_ticket_id(key),
                data={"run_id": run.id},
            )
        return withdrawn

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
                runs = self.deps.prefect.find_runs([key_tag(key)])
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
        queue = queue_id_of_item(
            self.deps.store, self.deps.config, _ticket_id(key), spec.project, spec.route
        )
        run = self.deps.prefect.submit_job(
            spec,
            queue=queue,
            machines=machines_control.marker(self.deps.prefect, self.deps.store, queue),
        )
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
        if self.deps.prefect.find_runs([report_tag(key)]):
            return
        host = _tag_value(run, HOST_TAG_PREFIX) or ""
        kind = state.type.value.title()
        ended = kind if state.name == kind else f"{kind} ({state.name})"
        cause: Cause | None = None
        if state.type is StateType.CRASHED:
            # A fenced run, or one whose process died: the host lost the job (M1-E7-S5).
            where = host or "its host"
            detail = f"{HOST_LOST_DETAIL} the run ended {ended} on {where} without a report"
            cause = Cause.HOST_LOST
        else:
            detail = f"{REPORT_MISSING_DETAIL} the run ended {ended} without a report"
        self._report(key, run, host, detail, cause)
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
        return self.pulls.publisher(name)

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
            if self._is_repos(proj.publisher):
                # The job's repo is the torca repos entry; the pull request is on the forge.
                if proj.promote_via is None:
                    continue
                name = proj.promote_via
                publisher = self._publisher(name)
                repo = RepoRef(url=proj.repo, base_branch=proj.base_branch)
            else:
                name = proj.publisher
                publisher = self._publisher(name)
                try:  # The repository exactly as the job saw it.
                    repo = resolve_job(
                        item, project, self.deps.config, item.runs, installation
                    ).repo
                except ResolveError as exc:
                    _log.warning(
                        "reconcile: cannot check the pull request of %s: %s", item.ref, exc
                    )
                    continue
            if publisher is None:
                continue
            if self.pulls.reads_snapshots(name) and not self._needs_read(
                item, name, repo, str(pr_url), str(head)
            ):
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

    def _needs_read(self, item: WorkItem, name: str, repo: RepoRef, pr_url: str, head: str) -> bool:
        """With the repository's snapshot: does the pull request of ``item`` need its own read?

        No when the snapshot failed (asked again next pass, never read as closed), when the head
        has an open pull request (open: nothing to do), or when it is settled.
        """
        snapshot = self.pulls.snapshot(name, repo)
        if snapshot is None:
            return False
        tid = int(item.ref.id) if item.ref.id.isascii() and item.ref.id.isdigit() else None
        if snapshot.with_head(head) is not None or snapshot.with_url(pr_url) is not None:
            pull_snapshots.reopen(self.deps.store, pr_url, tid)
            return False
        return not pull_snapshots.settled(self.deps.store, pr_url)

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
            if landing_act.superseded(self.deps.store, pr_url):
                # A rebuild replaced it (docs/landing.md): not a rejection, and nothing more to
                # ask until the ticket gets another pull request or this one is reopened.
                pull_snapshots.settle(self.deps.store, pr_url, tid, "closed and superseded")
                return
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

    def _is_repos(self, publisher: str) -> bool:
        cfg = self.deps.config.publishers.get(publisher)
        return cfg is not None and cfg.type == "repos"

    # --------------------------------------------------------------- (f0) promote on pass

    def _promote_on_pass(self) -> None:
        projects = sorted(
            name for name, proj in self.deps.config.projects.items() if proj.promote == "on_pass"
        )
        build = self.deps.promote_target
        if not projects or build is None:
            return
        try:
            waiting = sorted(candidates(self.deps.store, projects), key=lambda t: t.id)
        except (StoreError, sqlite3.Error) as exc:
            self._skip("promote on pass", exc)
            return
        targets: dict[str, PromoteTarget | None] = {}
        rejected: set[str] = set()  # projects whose forge token was rejected in this pass
        tried = 0
        reached: dict[str, str] = {}  # forge publisher -> the outage error, "" if it worked
        for ticket in waiting:
            if ticket.project in rejected:
                continue
            if ticket.project not in targets:
                try:
                    targets[ticket.project] = build(ticket.project)
                except PolicyRefused as exc:
                    _log.warning("reconcile: project %s cannot promote: %s", ticket.project, exc)
                    targets[ticket.project] = None
            target = targets[ticket.project]
            if target is None:
                continue
            try:
                passed = verify_ok(last_finished(self.deps.store, ticket), target.has_verify)
            except (StoreError, sqlite3.Error) as exc:
                self._skip(f"promote of ticket {ticket.id}", exc)
                continue
            if not passed:
                continue
            if tried >= PROMOTE_LIMIT:
                _log.info("reconcile: %d promotions this pass; the rest wait", PROMOTE_LIMIT)
                break
            tried += 1
            via = str(self.deps.config.projects[ticket.project].promote_via)
            try:
                result = promote(
                    ticket,
                    target,
                    store=self.deps.store,
                    tracker=self.deps.tracker,
                    source="bridge",
                    mode="on_pass",
                )
            except PublisherAuthError as exc:
                self._token_rejected(ticket.project, exc, first=not rejected)
                rejected.add(ticket.project)
                continue
            except PromoteError as exc:
                _log.warning("reconcile: ticket %s not promoted: %s", ticket.id, exc)
                continue
            except (
                PublisherError,
                CodeStoreError,
                TrackerError,
                TrackerUnavailable,
                StoreError,
                sqlite3.Error,
            ) as exc:
                self._skip(f"promote of ticket {ticket.id}", exc)
                if outage.is_outage(exc):
                    reached[via] = redact(str(exc))
                continue
            if result.skipped_reason is not None or result.pr_url is None:
                continue
            reached.setdefault(via, "")
            self._repair(
                RepairKind.PROMOTED,
                f"{self.deps.tracker.name}:{ticket.id}",
                f"pull request opened: {result.pr_url}",
                dedup_key=f"promoted:{ticket.id}:{result.branch}",
                ticket_id=ticket.id,
                data={
                    "branch": result.branch,
                    "pr_url": result.pr_url,
                    "commit": result.pushed_commit,
                },
            )
        self._record_forges(reached)

    def _record_forges(self, reached: Mapping[str, str]) -> None:
        for via, error in reached.items():
            try:
                cfg = self.deps.config.publishers.get(via)
                forge = outage.forge_name(cfg.type if cfg is not None else "github")
                notice = outage.record(
                    self.deps.store, f"forge:{via}", not error, self.now, error, forge
                )
            except (StoreError, sqlite3.Error) as exc:
                self._skip(f"outage state of {via}", exc)
                continue
            if notice is not None:
                self._notice(notice)

    def _token_rejected(self, project: str, exc: PublisherAuthError, *, first: bool) -> None:
        """A rejected forge token: no notice kind of its own (yet), one ERROR line per pass."""
        reason = redact(str(exc)) or type(exc).__name__
        if first:
            _log.error(
                "reconcile: GitHub rejected the forge token while promoting (project %s): %s; "
                "check it, or replace it with: torca connect github --force",
                project,
                reason,
            )
        self.out.skipped.append(f"promote of project {project}: {reason}")

    # ----------------------------------------------------- (f2) merged without a pull request

    def _merged_without_pr(self, tickets: list[WorkItem]) -> None:
        code_store = self.deps.code_store
        if code_store is None:
            return
        refresher = BaseRefresher(self.deps.config, code_store)  # fetches each entry once
        failed: set[str] = set()
        for item in tickets:
            head = item.extra.get("branch")
            if item.state is not ItemState.IN_REVIEW or not head or item.extra.get("pr_url"):
                continue
            project = project_for(item, self.deps.config)
            proj = self.deps.config.projects.get(project) if project is not None else None
            if project is None or proj is None or not self._is_repos(proj.publisher):
                continue
            refreshed = refresher.refresh(project)
            if not refreshed.ok:
                if project not in failed:
                    failed.add(project)
                    self._skip(f"merged results of {project}", CodeStoreError(refreshed.reason))
                continue
            base = proj.base_branch
            try:
                merged = code_store.is_merged(project, str(head), base)
            except CodeStoreError as exc:
                self._skip(f"merged result of ticket {item.ref}", exc)
                continue
            if not merged:
                continue
            ref = ItemRef(tracker=item.ref.tracker, id=item.ref.id)
            note = f"result merged into {base}"
            try:
                self.deps.tracker.set_state(ref, ItemState.DONE, note)
            except (TrackerUnavailable, TrackerError) as exc:
                self._skip(f"merged result of ticket {item.ref}", exc)
                continue
            self._repair(
                RepairKind.RESULT_MERGED,
                str(item.ref),
                f"{note}: {head}",
                dedup_key=f"result_merged:{ref.id}:{head}",
                ticket_id=int(ref.id) if ref.id.isascii() and ref.id.isdigit() else None,
                data={"branch": str(head), "base": base, "to": ItemState.DONE.value},
            )

    # ----------------------------------------------------- (g) logins and (h) starved routes

    def _host_notices(self) -> None:
        try:
            reports = self.deps.prefect.read_host_reports()
        except PrefectError as exc:
            self._skip("login and route notices", exc)
            return
        watched: dict[str, Event] = {}
        for event in self.deps.store.list_events():
            if event.type.startswith("watch.") and event.dedup_key:
                watched[str(event.data.get("subject"))] = event  # the latest one wins
        self._logins(reports, watched)
        wanted = self._wanted_routes()
        if wanted is not None:
            self._routes(reports, watched, wanted)

    def _wanted_routes(self) -> set[str] | None:
        """Routes a ready ticket waits for (SPEC §8.4 step 3); ``None`` if the tracker failed."""
        try:
            items = self.deps.tracker.list_ready(READY_LIMIT)
        except (TrackerUnavailable, TrackerError) as exc:
            self._skip("route notices", exc)
            return None
        installation = self.deps.installation_id()
        wanted: set[str] = set()
        for item in items:
            project = project_for(item, self.deps.config)
            if project is None:
                continue
            try:
                spec = resolve_job(item, project, self.deps.config, item.runs + 1, installation)
            except ResolveError:
                continue
            wanted.add(spec.route)
        return wanted

    def _logins(self, reports: Mapping[str, HostReport], watched: Mapping[str, Event]) -> None:
        for host, report in sorted(reports.items()):
            for runner, status in sorted(report.runners.items()):
                subject = f"login:{host}:{runner}"
                last = watched.get(subject)
                told = last is not None and last.type == "watch.auth_failed"
                if status.auth_failed_at is None:
                    if told and last is not None:
                        since = last.data["since"]
                        self.deps.store.append_event(
                            "watch.auth_cleared",
                            dedup_key=f"auth_cleared:{host}:{runner}:{since}",
                            data={"subject": subject, "since": since},
                        )
                    continue
                if not told:
                    self._auth_expired(subject, host, runner, _aware(status.auth_failed_at))

    def _auth_expired(self, subject: str, host: str, runner: str, failed_at: datetime) -> None:
        since = failed_at.isoformat(timespec="seconds")
        if not self.deps.store.append_event(
            "watch.auth_failed",
            dedup_key=f"auth_failed:{host}:{runner}:{since}",
            data={"subject": subject, "since": since},
        ):
            return
        key = f"auth_expired:{host}:{runner}"  # the report flow's key for the same login
        # False if the key was sent after the flag was set: the report flow already told them.
        if not self.deps.store.should_notify(key, self.now - failed_at, self.now):
            return
        detail = f"login of runner {runner} on {host} rejected since {since}"
        self._repair(
            RepairKind.AUTH_EXPIRED,
            f"{host}:{runner}",
            detail,
            dedup_key=f"auth_expired:{host}:{runner}:{since}",
            data={"host": host, "runner": runner},
        )
        self._notice(
            Notification(
                kind="auth_expired",
                severity="error",
                title=f"login rejected ({host}:{runner})",
                body_md=(
                    f"The {detail}. That host takes no jobs for this runner. Log in again on "
                    "that machine, then run `torca worker check --probe` there."
                ),
                dedup_key=key,
                facts={"host": host, "runner": runner},
            )
        )

    def _routes(
        self, reports: Mapping[str, HostReport], watched: Mapping[str, Event], wanted: set[str]
    ) -> None:
        """A route is starved while a ready ticket needs it and no fresh, accepting host serves it;
        a route that no ticket waits for counts as served (an idle route is not news)."""
        max_age = timedelta(seconds=FRESH_INTERVALS * HOST_REPORT_INTERVAL_S)
        served = {
            route
            for r in reports.values()
            if r.accepting and not r.draining and self.now - _aware(r.ts) <= max_age
            for route in r.routes
        } | (set(self.deps.config.routes) - wanted)
        for route in sorted(self.deps.config.routes):
            subject = f"route:{route}"
            last = watched.get(subject)
            since = None
            if last is not None and last.type != "watch.route_served":
                since = str(last.data["since"])
            if route in served:
                if since is not None:
                    self.deps.store.append_event(
                        "watch.route_served",
                        dedup_key=f"route_served:{route}:{since}",
                        data={"subject": subject, "since": since},
                    )
            elif since is None:
                start = self.now.isoformat()
                self.deps.store.append_event(
                    "watch.route_unserved",
                    dedup_key=f"route_unserved:{route}:{start}",
                    data={"subject": subject, "since": start},
                )
            elif (
                last is not None
                and last.type == "watch.route_unserved"  # not told yet
                and self._older_than(datetime.fromisoformat(since), self.cfg.route_starved_after_s)
            ):
                self._route_starved(subject, route, since)

    def _route_starved(self, subject: str, route: str, since: str) -> None:
        if not self.deps.store.append_event(
            "watch.route_starved",
            dedup_key=f"watch_route_starved:{route}:{since}",
            data={"subject": subject, "since": since},
        ):
            return
        detail = f"no host has served route {route} since {since}"
        self._repair(
            RepairKind.ROUTE_STARVED,
            route,
            detail,
            dedup_key=f"route_starved:{route}:{since}",
            data={"route": route},
        )
        self._notice(
            Notification(
                kind="route_starved",
                severity="warning",
                title=f"no host for route {route}",
                body_md=(
                    f"There is {detail}, so its tickets wait. Check that a worker which lists "
                    "the route is running and healthy (`torca status`)."
                ),
                dedup_key=f"route_starved:{route}",
                facts={"route": route},
            )
        )
