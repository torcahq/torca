"""What the ticket handlers share: refusals, ``expect`` and the shape of their results."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from torca.cloud.registry import HandlerError
from torca.contracts.cloud.messages import RefusalCode
from torca.control import NotFound
from torca.control import tickets as control
from torca.redact import redact
from torca.store import is_read_only, set_read_only

SETTING = "ticket_actions"
REASON_MAX = 200
"""Longest reason sent for one skipped ticket; 50 of them stay far below every size limit."""


def reason(text: str) -> str:
    return redact(text)[:REASON_MAX]


@contextmanager
def refusals() -> Iterator[None]:
    """Run a ticket command for a request.

    ``torca cloud run`` opens the store read-only (:func:`torca.store.set_read_only`); a ticket
    request is its one other write, so the store is writable for the length of the command, as
    for the connector's event writer. A ticket that started, is gone or is not as seen is
    ``changed``; any other refusal of the command (e.g. ``urgent`` without ``[intake]
    urgent_priority``) is ``bad_request``, with the command's sentence. Errors of the store stay
    errors: ``failed``.
    """
    before = is_read_only()
    set_read_only(False)
    try:
        yield
    except (control.Changed, NotFound) as error:
        raise HandlerError(RefusalCode.CHANGED, reason(str(error))) from None
    except control.UnknownChoice as error:
        raise HandlerError(RefusalCode.BAD_REQUEST, reason(str(error))) from None
    except control.TicketError as error:
        if isinstance(error.__cause__, Exception):  # the store or Prefect, not a refusal
            raise
        raise HandlerError(RefusalCode.BAD_REQUEST, reason(str(error))) from None
    finally:
        set_read_only(before)


def expect_of(expect: Mapping[str, Any]) -> control.Expect:
    """The members of the envelope's ``expect`` that the line changes check."""
    state, changed_at = expect.get("state"), expect.get("changed_at")
    when: datetime | None = changed_at if isinstance(changed_at, datetime) else None
    if changed_at is not None and when is None:
        try:
            when = datetime.fromisoformat(str(changed_at))
        except ValueError:
            raise HandlerError(RefusalCode.BAD_REQUEST, "expect.changed_at is not a time") from None
    return control.Expect(state=None if state is None else str(state), changed_at=when)


def many(
    changed: list[int],
    unchanged: list[int],
    skipped: list[control.SkippedView],
    key: str,
    verb: str,
) -> dict[str, Any]:
    """The result of approve or hold; refused with ``changed`` when no ticket is as asked."""
    result = {
        key: changed,
        "unchanged": unchanged,
        "skipped": [{"id": s.id, "reason": reason(s.reason)} for s in skipped],
    }
    if not changed and not unchanged:
        raise HandlerError(RefusalCode.CHANGED, f"no ticket could be {verb}", result)
    return result


def line_change(view: control.LineChangeView) -> dict[str, Any]:
    """The result of a priority change or a move: what an undo needs."""
    return {
        "ticket_id": view.id,
        "changed": view.changed,
        "old_priority": view.old_priority,
        "priority": view.priority,
        "old_band": view.old_band,
        "band": view.band,
        "old_position": view.old_position,
        "position": view.position,
        "old_before": view.old_before,
        "before": view.before,
        "notes": [reason(n) for n in view.notes],
    }
