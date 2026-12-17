"""Ticket facts shared by the ``ticket`` and ``ticket_text`` collectors."""

from __future__ import annotations

import hashlib

from torca.redact import redact
from torca.store import Ticket


def digest(ticket: Ticket) -> str:
    """A hash of the ticket's title and body, which an approval must name (SPEC-R3-UI §6.4).

    Taken from the **redacted** text, the same text the service may see. A hash of the raw text
    would let the service test guesses for a short secret against it, since it also holds the
    redacted text. The Bridge checks approvals with this same function, so both sides agree.
    """
    return hashlib.sha256(f"{redact(ticket.title)}\n\n{redact(ticket.body)}".encode()).hexdigest()
