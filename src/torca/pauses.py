"""Pause operations (SPEC §4.8, R31): add with merge, expire, and what a pause covers.

Pure functions over :class:`torca.model.Pause` lists; the Bridge reads and writes the
``torca.pauses/1`` envelope under a file lock elsewhere. Scopes are ``all``, ``repo:<r>``
(``project:<r>`` on input), ``host:<h>``, ``runner:<r>``, ``account:<provider>/<label>`` and
``queue:<id>``; there is no
doubling of repeated quota pauses (R31) and no ``budget:`` scope.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import NamedTuple, assert_never

from torca.contracts.jobspec import JobSpec
from torca.model import Pause


def _ends_later(a: Pause, b: Pause) -> bool:
    """True if ``a`` lasts strictly longer than ``b`` (``until`` null = never ends on its own)."""
    if b.until is None:
        return False
    return a.until is None or a.until > b.until


def merge(old: Pause, new: Pause) -> Pause:
    """Merge two pauses of the same scope into one that holds as long as either would.

    ``since`` is the earlier one; ``until`` the later one (null wins: a pause without an end stays
    without an end); ``auto_resume`` only if both resume on their own, so a manual pause is never
    turned into one that expires. ``reason``, ``set_by`` and ``note`` come from the pause that lasts
    longer; on a tie the newer one (it carries the latest explanation).

    ``changed_at`` moves on with every newer pause, also when ``new`` changes nothing else (a later
    pause that ends sooner), so that a resume which names the mark it saw (:attr:`Pause.mark`) never
    lifts a pause added after: it is ``new``'s mark, or just after ``old``'s when that is not later.
    A ``new`` that changes nothing and whose mark is not later than ``old``'s was merged in before
    (a worker's result read twice): ``old`` stays as it is, the mark included.
    """
    if old.scope != new.scope:
        raise ValueError(f"cannot merge pauses of scopes {old.scope} and {new.scope}")
    lead = old if _ends_later(old, new) else new
    until = None if old.until is None or new.until is None else max(old.until, new.until)
    merged = lead.model_copy(
        update={
            "since": min(old.since, new.since),
            "until": until,
            "auto_resume": old.auto_resume and new.auto_resume,
            "changed_at": old.changed_at,
        }
    )
    if merged == old and new.mark <= old.mark:
        return old
    return merged.model_copy(update={"changed_at": max(new.mark, old.mark + TICK)})


TICK = timedelta(microseconds=1)
"""The least step of a mark: a newer pause always gives a mark later than the one before."""


def add_pause(pauses: Iterable[Pause], new: Pause) -> list[Pause]:
    """Return ``pauses`` with ``new`` added.

    A pause of the same scope is merged with ``new`` (see :func:`merge`), so a scope appears at most
    once and a repeated quota outcome extends the pause instead of stacking a second one. Order is
    kept; a new scope is appended.
    """
    out: list[Pause] = []
    merged = False
    for pause in pauses:
        if not merged and pause.scope == new.scope:
            out.append(merge(pause, new))
            merged = True
        else:
            out.append(pause)
    if not merged:
        out.append(new)
    return out


class Expired(NamedTuple):
    """Result of :func:`expire`: the pauses that stay and the ones that ended."""

    kept: list[Pause]
    expired: list[Pause]


def expire(pauses: Iterable[Pause], now: datetime) -> Expired:
    """Split ``pauses`` into those that still hold and the ``auto_resume`` ones whose time is up.

    Only a pause with ``auto_resume`` and an ``until`` at or before ``now`` expires. A pause without
    ``auto_resume`` (manual, a publisher login) stays until someone resumes it, even after its
    ``until``.
    """
    kept: list[Pause] = []
    expired: list[Pause] = []
    for pause in pauses:
        if pause.auto_resume and pause.until is not None and pause.until <= now:
            expired.append(pause)
        else:
            kept.append(pause)
    return Expired(kept, expired)


def covers(pause: Pause, spec: JobSpec, host: str) -> bool:
    """True if ``pause``'s scope applies to running ``spec`` on ``host``.

    ``all`` covers everything; ``repo:<r>`` the job's project; ``host:<h>`` the machine named
    ``host``; ``runner:<r>`` jobs whose runner name (``[runners.<r>]``) is ``r``;
    ``account:<provider>/<label>`` jobs whose runner's account key
    (:attr:`~torca.contracts.jobspec.RunnerSpec.account_key`) matches. Time is not checked here:
    see :meth:`torca.model.Pause.active_at`.
    """
    scope = pause.scope
    match scope.kind:
        case "all":
            return True
        case "repo":
            return spec.project == scope.value
        case "host":
            return host == scope.value
        case "runner":
            return spec.runner.name == scope.value
        case "account":
            return spec.runner.account_key == scope.value
        case "queue":
            # A job spec does not know its ticket queue: the Bridge's planner holds such tickets
            # back (``torca.plan``); nothing that runs is stopped.
            return False
        case _:  # pragma: no cover - PauseScope.parse admits only the six kinds
            assert_never(scope.kind)
