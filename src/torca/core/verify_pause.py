"""Pause a project whose base commit is broken (learning G23).

When the project's base branch is broken, every ticket fails verify the same way. If
:data:`VERIFY_PAUSE_THRESHOLD` different tickets of one project fail verify with the same failing
command on the same base commit, the base is the problem: :func:`check` pauses the project until
a person runs ``torca resume project:<name>`` and sends one ``verify_pause`` notice.

The report pass stores :func:`signature` and the result's ``base_commit`` in each
``job.finished`` event and calls :func:`check` after storing it. The tickets themselves are
handled as before; this only adds the pause.

A verify step that timed out or was killed says more about the host (too many jobs at once, out of
memory) than about the base, so it has no signature and never counts.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import Protocol

from torca.config.schema import NotifyConfig
from torca.contracts.jobresult import VerifyResult
from torca.contracts.pauses import PausesEnvelope
from torca.events import EventKind, JobFinished, payload
from torca.model import Pause, PauseReason, PauseScope
from torca.notify import notify
from torca.pauses import add_pause
from torca.plugins import Notification, Notifier
from torca.store import Store

__all__ = ["SET_BY", "VERIFY_PAUSE_THRESHOLD", "PausesPort", "check", "signature"]

VERIFY_PAUSE_THRESHOLD = 3
"""Distinct tickets with the same verify failure on the same base commit that pause the project."""

SET_BY = "verify_pause"
"""``Pause.set_by`` of the pauses made here."""

_STATUS_PREFIXES = ("[torca] exit ", "[torca] signal ", "[torca] verify timed out")
_HOST_STATUSES = frozenset(
    # SIGKILL and SIGTERM, as the shell reports them for a child and as the shell's own end.
    ("[torca] exit 137", "[torca] exit 143", "[torca] signal 9", "[torca] signal 15")
)


class PausesPort(Protocol):
    """The pause write of :mod:`torca.prefect_io` (or its double)."""

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope: ...


def signature(verify: VerifyResult) -> str | None:
    """The failing command and its status line, as ``"$ <cmd>\\n[torca] exit N"``.

    Made from the result's ``failed_command`` and ``failed_status``. A result of an older worker
    has neither: then read from the tail ``run_verify`` writes, the last status line
    (``[torca] exit N`` or ``[torca] signal N``) and the ``$ <cmd>`` line closest before it, so
    both kinds of result give the same signature. ``None`` when verify passed, did not run, or the
    tail lost either line (``run_verify`` trims each command's output so that both fit): no
    signature is better than a wrong one. ``None`` too when the step timed out or was killed: that
    is the host's load, not the base.
    """
    if not verify.ran or verify.passed:
        return None
    if verify.failed_command is not None and verify.failed_status is not None:
        status = f"[torca] {verify.failed_status.strip()}"
        if status in _HOST_STATUSES or verify.failed_status.strip() == "timed out":
            return None
        # The first line of the command only: the tail path finds no more of it.
        command = f"$ {verify.failed_command}".splitlines()[0].rstrip()
        return f"{command}\n{status}"
    return _tail_signature(verify.tail)


def _tail_signature(tail: str) -> str | None:
    """:func:`signature` read from the verify tail of an older worker's result."""
    lines = tail.splitlines()
    for at in range(len(lines) - 1, -1, -1):
        if lines[at].startswith(_STATUS_PREFIXES):
            status = lines[at].rstrip()
            if status in _HOST_STATUSES or status.startswith("[torca] verify timed out"):
                return None
            break
    else:
        return None
    for line in reversed(lines[:at]):
        if line.startswith("$ "):
            return f"{line.rstrip()}\n{status}"
    return None


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def _matching_tickets(store: Store, project: str, base_commit: str, sig: str) -> list[int]:
    """Tickets of ``project`` whose newest ``job.finished`` has this base commit and signature.

    A ticket whose newest ``job.finished`` does not fit its model does not count (it is logged
    once): an older event of that ticket does not stand in for it.
    """
    newest: dict[int, JobFinished | None] = {}
    for event in store.list_events():
        if event.type == EventKind.JOB_FINISHED and event.ticket_id is not None:
            newest[event.ticket_id] = payload(event, JobFinished)
    return sorted(
        ticket
        for ticket, data in newest.items()
        if data is not None
        and data.project == project
        and data.base_commit == base_commit
        and data.verify_signature == sig
    )


class _Once:
    """Dedup that sends a key once, whatever the cooldown."""

    def __init__(self, store: Store) -> None:
        self._store = store

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        del cooldown
        return self._store.should_notify(dedup_key, timedelta.max, now)

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self._store.mark_notified(dedup_key, now)


def check(
    store: Store,
    project: str,
    base_commit: str | None,
    signature: str | None,
    *,
    pauses: PausesPort,
    notify_cfg: NotifyConfig,
    now: datetime,
    notifiers: Mapping[str, Notifier] | None = None,
    base: str | None = None,
    project_base: str | None = None,
) -> bool:
    """Pause ``project`` if enough tickets fail verify the same way on ``base_commit``.

    ``base`` is the base branch the failing job used and ``project_base`` the project's own
    ``base_branch`` (LEAN-TICKET-BASE). The pause stays one per project, so a broken base that is
    not the project's own pauses nothing: a project is never stopped because one other branch is
    broken (its tickets fail and are handled as before). The note of a pause names the branch.

    Returns True if this call added the ``project:<name>`` pause. An existing pause of that scope
    (whoever set it) is left as it is. The notice is sent once per project, base commit and
    signature; it is also sent when the pause exists from an earlier check whose notice was not
    sent (a crash in between), so a replay finishes the job.
    """
    if not project or not base_commit or not signature:
        return False
    if base and project_base and base != project_base:
        return False
    tickets = _matching_tickets(store, project, base_commit, signature)
    if len(tickets) < VERIFY_PAUSE_THRESHOLD:
        return False
    scope = PauseScope("project", project)
    command = signature.splitlines()[0].removeprefix("$ ")
    new = Pause(
        scope=scope,
        reason=PauseReason.MANUAL,
        since=now,
        until=None,
        set_by=SET_BY,
        auto_resume=False,
        note=f"verify `{command}` fails on base {base + ' at ' if base else ''}{base_commit}"
        " for tickets " + ", ".join(str(t) for t in tickets),
    )
    added = False
    ours = False

    def _add(env: PausesEnvelope) -> PausesEnvelope:
        nonlocal added, ours
        existing = next((p for p in env.pauses if p.scope == scope), None)
        if existing is not None:
            ours = existing.set_by == SET_BY
            return env
        added = ours = True
        return env.model_copy(update={"pauses": add_pause(env.pauses, new)})

    pauses.update_pauses(_add)
    if ours:
        listed = ", ".join(str(t) for t in tickets)
        n = Notification(
            kind="verify_pause",
            severity="error",
            title=f"project {project} paused: verify fails on base {base_commit[:12]}",
            body_md=(
                f"{len(tickets)} tickets ({listed}) failed verify the same way on base commit "
                f"`{base_commit}`{f' of {base}' if base else ''}:\n\n```\n{signature}\n```\n\n"
                f"Fix the base branch, then run `torca resume {scope}`."
            ),
            dedup_key=f"verify_pause:{project}:{base_commit}:{_digest(signature)}",
            facts={
                "project": project,
                "base_commit": base_commit,
                "command": command,
                "tickets": listed,
            },
        )
        notify(n, notify_cfg, _Once(store), now, notifiers=notifiers)
    return added
