"""Helpers of the request handlers (not a handler: modules starting with ``_`` are skipped)."""

from __future__ import annotations

import contextlib
import hmac
import logging
import sqlite3
from collections.abc import Iterator, Mapping
from datetime import datetime
from typing import Any

from torca.cloud.registry import HandlerError
from torca.contracts.cloud.messages import RefusalCode
from torca.control import ControlError, NotFound
from torca.control import tickets as control
from torca.redact import redact
from torca.store import StoreError, Ticket, is_read_only, set_read_only

log = logging.getLogger(__name__)

REASON_MAX = 300
"""Longest refusal sentence or skip reason in a result, so 50 tickets stay small."""

TICKET_SETTING = "ticket_actions"
TICKET_SCOPE = "tickets"


def sentence(text: str) -> str:
    """``text`` redacted and cut to :data:`REASON_MAX` characters."""
    return redact(text)[:REASON_MAX]


@contextlib.contextmanager
def writable_store() -> Iterator[None]:
    """Let the ``torca.control`` call open the Bridge's store for writing.

    ``torca cloud run`` opens every store read-only (:func:`torca.store.set_read_only`); a ticket
    request is its one change of tickets, made by the same function as the command.
    """
    before = is_read_only()
    set_read_only(False)
    try:
        yield
    finally:
        set_read_only(before)


@contextlib.contextmanager
def ticket_refusals() -> Iterator[None]:
    """A refusal of the ticket command becomes ``refused`` (code ``changed``): what the person
    saw is no longer so. A store or disk error stays ``failed``."""
    try:
        yield
    except (ControlError, control.TicketError) as error:
        cause = error.__cause__
        if isinstance(cause, (StoreError, sqlite3.Error, OSError)) and not isinstance(
            error, NotFound
        ):
            log.warning("a ticket request failed: %s", error)
            raise HandlerError(RefusalCode.FAILED, sentence(str(error))) from None
        raise HandlerError(RefusalCode.CHANGED, sentence(str(error))) from None


def expect_guard(expect: Mapping[str, Any]) -> control.Guard:
    """Checks the members of ``expect`` that are given: ``state`` and ``changed_at``."""
    state = expect.get("state")
    changed_at = expect.get("changed_at")

    def guard(ticket: Ticket) -> None:
        if state is not None and ticket.state.value != state:
            raise control.Stale(
                f"ticket {ticket.id} is {ticket.state.value} now, not {state}; nothing was changed"
            )
        if changed_at is not None and not _same_time(changed_at, ticket.updated_at):
            raise control.Stale(
                f"ticket {ticket.id} changed after it was shown; nothing was changed"
            )

    return guard


def _same_time(given: object, actual: datetime) -> bool:
    if isinstance(given, str):
        try:
            given = datetime.fromisoformat(given)
        except ValueError:
            return False
    if not isinstance(given, datetime):
        return False
    try:
        return given == actual
    except TypeError:  # one with a zone, one without
        return False


def same_digest(given: str, actual: str) -> bool:
    """Constant-time comparison of two digests."""
    return hmac.compare_digest(given.encode(), actual.encode())


def many_result(
    changed_key: str, changed: list[int], unchanged: list[int], skipped: list[Any]
) -> dict[str, Any]:
    return {
        changed_key: changed,
        "unchanged": unchanged,
        "skipped": [{"id": s.id, "reason": sentence(s.reason)} for s in skipped],
    }


def line_result(view: control.LineChangeView) -> dict[str, Any]:
    """What an undo of ``ticket.set_priority`` or ``ticket.move`` needs."""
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
        "notes": [sentence(n) for n in view.notes][:3],
    }
