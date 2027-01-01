"""Why a job ended the way it did: the closed set of causes code decides on (RESULT-CAUSE).

``JobResult.outcome`` says how a run ended; :class:`Cause` says why, where the why changes what
happens to the ticket. Whoever ends the job sets it, together with the typed facts code needs
(``cause_paths``). ``detail`` is for people only.

A result of an older worker has no ``cause``. :func:`legacy_cause` works it out from the old
prefixes of ``detail`` (and from ``decline_reason``); it is the only place that still reads the
text. The sentences keep these prefixes for now, so that an older Bridge decides the same.
"""

from __future__ import annotations

from enum import StrEnum

DECLINE_PAUSED = "paused"
"""``decline_reason`` of a run declined because an active pause covers it: it counts nowhere."""


class Cause(StrEnum):
    """Why a run ended, where code decides on it (``JobResult.cause``)."""

    PUBLISHER_AUTH = "publisher_auth"
    """``auth_expired`` from the publisher (forge 401/403), not from the agent's login."""
    WORKFLOW_PUSH_REFUSED = "workflow_push_refused"
    """The result changes CI workflow files the worker may not push; ``cause_paths`` names them."""
    MERGE_CONFLICT = "merge_conflict"
    """A ``merge`` run could not resolve a conflict; ``cause_paths`` names the files."""
    BUDGET_STOP = "budget_stop"
    """The run was stopped by its budget (F18)."""
    HOST_LOST = "host_lost"
    """The reconciler wrote the result: the run's host lost its lease or crashed."""
    PAUSED = "paused"
    """Declined because an active pause covers the run (``decline_reason`` ``paused``)."""
    BASE_MISSING = "base_missing"
    """The job's base branch does not exist on the remote; ``cause_paths`` names it. The ticket is
    blocked at once and not retried (LEAN-TICKET-BASE)."""
    RUNNER_CREDENTIALS = "runner_credentials"
    """The runner's `credentials` reference cannot be resolved on the worker; the detail names
    it. The ticket is blocked at once and not retried (RUNNER-KEY)."""

    @classmethod
    def read(cls, raw: object) -> Cause | None:
        """A cause from the wire; ``None`` for a missing or unknown one (a newer worker's)."""
        if isinstance(raw, cls):
            return raw
        if isinstance(raw, str):
            try:
                return cls(raw)
            except ValueError:
                return None
        return None


# ------------------------------------------------------------------------------- old prefixes
# Kept in the sentences for older Bridges, and read only by legacy_cause below.

BUDGET_STOP_DETAIL = "budget limit reached"
"""Start of ``JobResult.detail`` of a run its budget stopped (:attr:`Cause.BUDGET_STOP`)."""

PUBLISHER_AUTH_DETAIL = "publisher auth:"
"""Prefix of ``JobResult.detail`` with :attr:`Cause.PUBLISHER_AUTH`."""
PUBLISHER_NO_TOKEN_DETAIL = "publisher auth: no token"  # noqa: S105 - a message prefix
"""A publisher auth failure that starts so had no token to send (none named, or not readable);
any other was refused."""

WORKFLOW_PUSH_DETAIL = "workflow_push_refused:"
"""Prefix of ``JobResult.detail`` with :attr:`Cause.WORKFLOW_PUSH_REFUSED`, then the files."""

HOST_LOST_DETAIL = "host lost:"
"""Prefix of ``JobResult.detail`` with :attr:`Cause.HOST_LOST`."""

BASE_MISSING_DETAIL = "base_missing:"
"""Prefix of ``JobResult.detail`` with :attr:`Cause.BASE_MISSING`, then the branch."""

RUNNER_CREDENTIALS_DETAIL = "runner_credentials:"
"""Prefix of ``JobResult.detail`` with :attr:`Cause.RUNNER_CREDENTIALS`."""

CONFLICT_PREFIX = "merge_conflict: "
"""Prefix of the detail of a merge run with :attr:`Cause.MERGE_CONFLICT`, then the files."""


def _listed(detail: str, prefix: str) -> list[str]:
    return [p.strip() for p in detail.removeprefix(prefix).split(",") if p.strip()]


def legacy_cause(detail: str, decline_reason: str | None = None) -> tuple[Cause | None, list[str]]:
    """The cause (and its paths) of a result without ``cause``, worked out from the old text.

    The only function that reads ``detail`` to decide anything. Callers still check the outcome
    where they did before (a ``host lost:`` text counts only for ``infra_failure``, and so on).
    """
    if decline_reason == DECLINE_PAUSED:
        return Cause.PAUSED, []
    if detail.startswith(PUBLISHER_AUTH_DETAIL):
        return Cause.PUBLISHER_AUTH, []
    if detail.startswith(WORKFLOW_PUSH_DETAIL):
        return Cause.WORKFLOW_PUSH_REFUSED, _listed(detail, WORKFLOW_PUSH_DETAIL)
    if detail.startswith(BASE_MISSING_DETAIL):
        return Cause.BASE_MISSING, _listed(detail, BASE_MISSING_DETAIL)[:1]
    if detail.startswith(RUNNER_CREDENTIALS_DETAIL):
        return Cause.RUNNER_CREDENTIALS, []
    if detail.startswith(CONFLICT_PREFIX):
        return Cause.MERGE_CONFLICT, _listed(detail, CONFLICT_PREFIX)
    if detail.startswith(BUDGET_STOP_DETAIL):
        return Cause.BUDGET_STOP, []
    if detail.startswith(HOST_LOST_DETAIL):
        return Cause.HOST_LOST, []
    return None, []


def cause_of(
    cause: Cause | None, paths: list[str], detail: str, decline_reason: str | None = None
) -> tuple[Cause | None, list[str]]:
    """``cause`` and ``paths`` when a cause is set, else :func:`legacy_cause` of the text."""
    if cause is not None:
        return cause, list(paths)
    return legacy_cause(detail, decline_reason)
