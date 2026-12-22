"""The merge gate: wait for CI, then merge pull requests one at a time per project (SPEC §3.2).

The gate runs as a reconcile step (the pass is already serial and retrying), so "one at a time"
needs no Prefect object of its own. This module holds the decision logic; the reconcile step
:mod:`torca.core.steps.gate` calls :func:`gate_step` with :func:`gate_forge`. See ``docs/gate.md``.

For each project with ``[projects.<p>.gate] enabled = true``:

- the **queue** is the project's ``in_review`` tickets with a pull request link, oldest promotion
  first (the time of their ``item.promoted`` event);
- only the **head** of the queue is handled in a pass. A ticket the gate already merged, or whose
  pull request the forge no longer reports open, is not the head: reconcile (f) moves it;
- the head's CI checks decide (:func:`decide`): **pending** waits, up to ``ci_timeout_s`` after
  the gate first saw this head, then blocks it (``ci timeout``); **red** blocks it and names the
  failing checks; **green** merges it;
- a merge that returns ``ok`` records ``gate.merged`` and leaves the ticket ``in_review``:
  reconcile (f) marks it ``done`` from the pull request state, so ``done`` has one writer.
  ``conflict`` and ``not_mergeable`` block the ticket; ``checks`` waits, up to ``ci_timeout_s``
  after the gate first saw this head, then blocks it; ``denied`` sends a ``gate_failed`` notice
  and changes nothing.

Every action is recorded as an event with the dedup key ``gate:<ticket>:<head sha>:<action>``, and
a notice is sent only when its event is new, so a second pass over the same state does nothing
new. The head sha is the commit the promote pushed (from ``item.promoted``).
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal, cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca import plugins
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.reconcile_steps import StepContext
from torca.forges import CheckStatus, Forge, MergeMethod, is_forge
from torca.model import ItemState
from torca.plugins import (
    ItemRef,
    Notification,
    PublisherError,
    TrackerError,
    TrackerUnavailable,
)
from torca.promote import PROMOTED_EVENT
from torca.publishers.github_app import app_kwargs
from torca.redact import redact
from torca.store import Store, StoreError, Ticket

__all__ = [
    "BLOCKED_EVENT",
    "DENIED_EVENT",
    "MERGED_EVENT",
    "WAITING_EVENT",
    "Decision",
    "GateError",
    "GateSettings",
    "QueueEntry",
    "decide",
    "gate_forge",
    "gate_queue",
    "gate_settings",
    "gate_step",
    "gated_projects",
]

_log = logging.getLogger(__name__)

MERGED_EVENT = "gate.merged"
"""The gate merged the head's pull request (``data``: ``pr_url``, ``sha``, ``method``)."""
BLOCKED_EVENT = "gate.blocked"
"""The gate blocked the ticket (``data``: ``reason``, ``failing``)."""
DENIED_EVENT = "gate.denied"
"""The forge refused the merge for the token's rights."""
WAITING_EVENT = "gate.waiting"
"""The gate first looked at this head (``data.since``); the CI timeout counts from it."""

CI_TIMEOUT_REASON = "ci timeout"


class GateError(Exception):
    """One or more projects could not be gated in this pass (their calls failed)."""


@dataclass(frozen=True)
class GateSettings:
    """The gate of one project: ``[gate]`` with ``[projects.<p>.gate]`` over it."""

    enabled: bool
    ci_timeout_s: int
    method: MergeMethod
    required_checks: tuple[str, ...] | None
    """``None``: every check the forge reports counts."""
    mode: Literal["serial", "batch"] = "serial"
    max_batch: int = 12
    test: tuple[str, ...] | None = None
    """The batch train's test commands; ``None``: the project's verify commands."""


def gate_settings(config: TorcaConfig, project: str) -> GateSettings:
    """The effective gate settings of ``project`` (``KeyError`` for an unknown project)."""
    own = config.projects[project].gate
    base = config.gate
    required = own.required_checks if own.required_checks is not None else base.required_checks
    return GateSettings(
        enabled=own.enabled,
        ci_timeout_s=own.ci_timeout_s if own.ci_timeout_s is not None else base.ci_timeout_s,
        method=own.method if own.method is not None else base.method,
        required_checks=tuple(required) if required is not None else None,
        mode=own.mode,
        max_batch=own.max_batch,
        test=tuple(own.test) if own.test is not None else None,
    )


def gated_projects(config: TorcaConfig) -> list[str]:
    """The projects with the serial gate on and a ``promote_via`` publisher, sorted by name.
    Projects in ``mode = "batch"`` go to the batch train (:mod:`torca.core.train_jobs`)."""
    return sorted(
        name
        for name, proj in config.projects.items()
        if proj.gate.enabled and proj.gate.mode == "serial" and proj.promote_via is not None
    )


def gate_forge(config: TorcaConfig, project: str) -> Forge | None:
    """The forge the gate merges ``project``'s pull requests with: its ``promote_via`` publisher,
    built from the plug-in table with its write credentials, as ``torca promote`` builds it.

    ``None`` when the project has no ``promote_via``. Raises :class:`PublisherError` when that
    publisher is not configured, cannot be loaded or is not a forge.
    """
    via = config.projects[project].promote_via
    if via is None:
        return None
    cfg = config.publishers.get(via)
    if cfg is None:
        raise PublisherError(f'no publisher "{via}" (promote_via)')
    try:
        cls = plugins.load("publisher", cfg.type)
    except (plugins.UnknownPluginError, plugins.PluginLoadError) as error:
        raise PublisherError(f'promote_via "{via}": {error}') from error
    if not is_forge(cls):
        raise PublisherError(f'promote_via "{via}" has type "{cfg.type}", which is not a forge')
    kwargs = app_kwargs(cfg)
    if cfg.api_url:
        kwargs["api_url"] = cfg.api_url
    return cast(Forge, cls(**kwargs))


# ------------------------------------------------------------------------------------ queue


@dataclass(frozen=True)
class QueueEntry:
    """One ticket waiting at the gate."""

    ticket: Ticket
    promoted_at: datetime
    head_sha: str
    """The commit the promote pushed; the branch name when no ``item.promoted`` event has one."""

    @property
    def branch(self) -> str:
        return self.ticket.branch or ""

    @property
    def pr_url(self) -> str:
        return self.ticket.pr_url or ""

    def key(self, action: str) -> str:
        """The dedup key of ``action`` on this head."""
        return f"gate:{self.ticket.id}:{self.head_sha}:{action}"


def _aware(moment: datetime) -> datetime:
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def gate_queue(store: Store, project: str) -> list[QueueEntry]:
    """The ``in_review`` tickets of ``project`` with a pull request and a branch, oldest promotion
    first (ties by ticket id). A ticket without an ``item.promoted`` event counts as promoted when
    it was created."""
    entries = []
    for ticket in store.list_tickets([ItemState.IN_REVIEW]):
        if ticket.project != project or not ticket.pr_url or not ticket.branch:
            continue
        promoted = [
            e
            for e in store.list_events(ticket.id)
            if e.type == PROMOTED_EVENT and e.data.get("branch") == ticket.branch
        ]
        event = promoted[-1] if promoted else None
        commit = event.data.get("commit") if event is not None else None
        entries.append(
            QueueEntry(
                ticket=ticket,
                promoted_at=_aware(event.ts if event is not None else ticket.created_at),
                head_sha=str(commit) if commit else ticket.branch,
            )
        )
    return sorted(entries, key=lambda e: (e.promoted_at, e.ticket.id))


# --------------------------------------------------------------------------------- decision


@dataclass(frozen=True)
class Decision:
    """What the gate does with the head: ``wait``, ``merge`` or ``block`` (with a reason)."""

    action: Literal["wait", "merge", "block"]
    reason: str = ""
    failing: tuple[str, ...] = field(default=())


def decide(
    status: CheckStatus, settings: GateSettings, waiting_since: datetime, now: datetime
) -> Decision:
    """Decide from the head's checks. Pure.

    ``green`` merges. ``red`` blocks, naming the failing checks; with ``required_checks`` set, only
    a failed required check blocks, and a red head without one waits like ``pending``. ``pending``
    and ``none`` (no checks yet) wait until ``ci_timeout_s`` after ``waiting_since``, then block
    with ``ci timeout``.
    """
    if status.state == "green":
        return Decision("merge")
    if status.state == "red":
        failing = tuple(status.failing)
        if settings.required_checks is not None:
            failing = tuple(name for name in failing if name in settings.required_checks)
        if failing or settings.required_checks is None:
            names = ", ".join(failing) or "unnamed checks"
            return Decision("block", f"checks failed: {names}", failing)
    if now - waiting_since > timedelta(seconds=settings.ci_timeout_s):
        return Decision("block", CI_TIMEOUT_REASON)
    return Decision("wait")


# ------------------------------------------------------------------------------------- step


@dataclass
class _Gate:
    ctx: StepContext
    store: Store
    now: datetime

    def _events(self, entry: QueueEntry) -> dict[str, dict[str, object]]:
        """This head's gate events, by dedup key."""
        prefix = entry.key("")
        return {
            e.dedup_key: e.data
            for e in self.store.list_events(entry.ticket.id)
            if e.dedup_key is not None and e.dedup_key.startswith(prefix)
        }

    def project(self, name: str, proj: ProjectConfig, forge: Forge) -> None:
        settings = gate_settings(self.ctx.deps.config, name)
        repo = RepoRef(url=proj.repo, base_branch=proj.base_branch)
        for entry in gate_queue(self.store, name):
            events = self._events(entry)
            if entry.key("merged") in events:
                continue  # Merged; reconcile (f) marks it done.
            if forge.pr_state(repo, entry.branch) != "open":
                continue  # Merged or closed by someone else: reconcile (f) moves it.
            self.head(entry, events, repo, forge, settings)
            return  # One at a time: only the head is handled per pass.

    def head(
        self,
        entry: QueueEntry,
        events: dict[str, dict[str, object]],
        repo: RepoRef,
        forge: Forge,
        settings: GateSettings,
    ) -> None:
        waiting = events.get(entry.key("wait"))
        if waiting is None:
            self.store.append_event(
                WAITING_EVENT,
                dedup_key=entry.key("wait"),
                ticket_id=entry.ticket.id,
                data={"since": self.now.isoformat(), "pr_url": entry.pr_url},
            )
            since = self.now
        else:
            since = _aware(datetime.fromisoformat(str(waiting["since"])))
        status = forge.check_status(repo, entry.branch)
        decision = decide(status, settings, since, self.now)
        if decision.action == "wait":
            return
        if decision.action == "block":
            self.block(entry, decision.reason, decision.failing, checks_url=status.url)
            return
        result = forge.merge(repo, entry.pr_url, settings.method)
        if result.merged:
            self.store.append_event(
                MERGED_EVENT,
                dedup_key=entry.key("merged"),
                ticket_id=entry.ticket.id,
                data={"pr_url": entry.pr_url, "sha": result.sha, "method": settings.method},
            )
            _log.info("gate: merged %s (ticket %s)", entry.pr_url, entry.ticket.id)
        elif result.reason == "checks":
            # The forge still waits for required checks: look again next pass, but no longer than
            # the CI timeout (a required check that never reports would hold the queue for ever).
            if self.now - since > timedelta(seconds=settings.ci_timeout_s):
                self.block(entry, f"merge refused: checks ({CI_TIMEOUT_REASON})", ())
        elif result.reason == "denied":
            if self.store.append_event(
                DENIED_EVENT,
                dedup_key=entry.key("denied"),
                ticket_id=entry.ticket.id,
                data={"pr_url": entry.pr_url},
            ):
                self.notify(
                    entry,
                    "merge denied",
                    f"The forge refused to merge {entry.pr_url}: the token may not merge. The "
                    "ticket stays in_review and the gate tries again each pass; give the "
                    "promote_via publisher's token the right to merge.",
                )
        else:
            self.block(entry, f"merge refused: {result.reason}", ())

    def block(
        self,
        entry: QueueEntry,
        reason: str,
        failing: tuple[str, ...],
        checks_url: str | None = None,
    ) -> None:
        ticket = entry.ticket
        lines = [f"The merge gate blocked this ticket: {reason}.", f"Pull request: {entry.pr_url}"]
        if failing:
            lines.append("Failing checks: " + ", ".join(f"`{name}`" for name in failing))
        if checks_url:
            lines.append(f"Checks: {checks_url}")
        lines.append(f"Requeue it with `torca ticket requeue {ticket.id}` once it is fixed.")
        body = "\n\n".join(lines)
        tracker = self.ctx.deps.tracker
        ref = ItemRef(tracker=tracker.name, id=str(ticket.id), external_ref=ticket.external_ref)
        tracker.comment(ref, body, entry.key("block"))
        tracker.set_state(ref, ItemState.BLOCKED, reason)
        if self.store.append_event(
            BLOCKED_EVENT,
            dedup_key=entry.key("block"),
            ticket_id=ticket.id,
            data={"pr_url": entry.pr_url, "reason": reason, "failing": list(failing)},
        ):
            _log.warning("gate: blocked ticket %s: %s", ticket.id, reason)
            self.notify(entry, reason, body)

    def notify(self, entry: QueueEntry, reason: str, body: str) -> None:
        ticket = entry.ticket
        self.ctx.notice(
            Notification(
                kind="gate_failed",
                severity="warning",
                title=f"merge gate: ticket {ticket.id} {reason}",
                body_md=body,
                links={"pull request": entry.pr_url},
                dedup_key=f"gate_failed:{ticket.id}:{entry.head_sha}:{reason}",
                facts={"ticket": str(ticket.id), "project": ticket.project, "reason": reason},
            )
        )


def gate_step(
    ctx: StepContext,
    forge_for: Callable[[str], Forge | None],
    store: Store,
    now: datetime,
) -> None:
    """One gate pass over every gated project (:func:`gated_projects`).

    ``forge_for(project)`` gives the forge of the project's ``promote_via`` publisher (``None``
    skips the project). A failed forge, tracker or store call skips that project for this pass;
    the others still run, then :class:`GateError` names the failures.
    """
    gate = _Gate(ctx, store, _aware(now))
    failed: list[str] = []
    for name in gated_projects(ctx.deps.config):
        proj = ctx.deps.config.projects[name]
        try:
            forge = forge_for(name)
            if forge is None:
                continue
            gate.project(name, proj, forge)
        except (
            PublisherError,
            TrackerError,
            TrackerUnavailable,
            StoreError,
            sqlite3.Error,
        ) as exc:
            failed.append(f"{name}: {redact(str(exc)) or type(exc).__name__}")
    if failed:
        raise GateError("; ".join(failed))
