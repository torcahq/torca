"""Tell people when several tickets fail the same verify check on one base commit (learning G23).

The module keeps its name from the time it paused the repository; it **no longer pauses
anything**. A failed check belongs to its ticket, and torca cannot know from the failures alone
whether the base is broken or each ticket has errors of its own. If
:data:`VERIFY_PAUSE_THRESHOLD` different tickets of one repository fail verify with the same
failing command and status on the same base commit, :func:`check` sends one ``verify_pause``
notice that says what is known and what to try. A ``repo:<name>`` pause made by an earlier
version stays until a person resumes it, like any manual pause.

The report pass stores :func:`signature` and the result's ``base_commit`` in each
``job.finished`` event and calls :func:`check` after storing it. The tickets themselves are
handled as before.

A verify step that timed out or was killed says more about the host (too many jobs at once, out of
memory) than about the base, so it has no signature and never counts.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import datetime, timedelta

from torca.config.schema import NotifyConfig
from torca.contracts.jobresult import VerifyResult
from torca.events import EventKind, JobFinished, payload
from torca.notify import notify
from torca.plugins import Notification, Notifier
from torca.store import Store

__all__ = ["VERIFY_PAUSE_THRESHOLD", "check", "signature"]

VERIFY_PAUSE_THRESHOLD = 3
"""Distinct tickets with the same verify failure on one base commit that make :func:`check` send."""

_STATUS_PREFIXES = ("[torca] exit ", "[torca] signal ", "[torca] verify timed out")
_HOST_STATUSES = frozenset(
    # SIGKILL and SIGTERM, as the shell reports them for a child and as the shell's own end.
    ("[torca] exit 137", "[torca] exit 143", "[torca] signal 9", "[torca] signal 15")
)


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
    notify_cfg: NotifyConfig,
    now: datetime,
    notifiers: Mapping[str, Notifier] | None = None,
    base: str | None = None,
    project_base: str | None = None,
) -> bool:
    """Send the notice if enough tickets fail verify the same way on ``base_commit``.

    ``base`` is the base branch the failing job used and ``project_base`` the repository's own
    ``base_branch`` (LEAN-TICKET-BASE): a failure on another branch sends nothing. Nothing is
    paused, and an existing pause is not touched.

    Returns True if this call sent the notice. It is sent once per repository, base commit and
    signature; a replay after a failed send sends it again, a replay after a sent one does not.
    """
    if not project or not base_commit or not signature:
        return False
    if base and project_base and base != project_base:
        return False
    tickets = _matching_tickets(store, project, base_commit, signature)
    if len(tickets) < VERIFY_PAUSE_THRESHOLD:
        return False
    command = signature.splitlines()[0].removeprefix("$ ")
    status = signature.splitlines()[-1].removeprefix("[torca] ")
    listed = ", ".join(str(t) for t in tickets)
    where = f"base commit `{base_commit}`{f' of {base}' if base else ''}"
    n = Notification(
        kind="verify_pause",
        severity="warning",
        title=f"{project}: {len(tickets)} tickets fail the same check on {base_commit[:12]}",
        body_md=(
            f"{len(tickets)} tickets ({listed}) failed verify with the same command and the "
            f"same status ({status}) on {where}:\n\n```\n{signature}\n```\n\n"
            "Either the base branch is broken, or each ticket has errors of its own: torca has "
            "not run the command on the base commit, so it does not know which.\n\n"
            "Nothing was paused; other tickets of the repository go on.\n\n"
            f"To find out, run `{command}` on a clean copy of the base commit, after the "
            "repository's own setup or generate steps (without them a healthy base can fail "
            "too). If it fails there, fix the base branch; meanwhile you can pause the "
            f"repository with `torca pause repo:{project}`."
        ),
        dedup_key=f"verify_pause:{project}:{base_commit}:{_digest(signature)}",
        facts={
            "project": project,
            "base_commit": base_commit,
            "command": command,
            "tickets": listed,
        },
    )
    before = store.should_notify(n.dedup_key, timedelta.max, now)
    if before:
        notify(n, notify_cfg, _Once(store), now, notifiers=notifiers)
    return before and not store.should_notify(n.dedup_key, timedelta.max, now)
