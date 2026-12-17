"""Ticket facts shared by the ``ticket`` and ``ticket_text`` collectors."""

from __future__ import annotations

import hashlib

from torca.store import Ticket


def digest(ticket: Ticket) -> str:
    """A hash of the ticket's title and body, which an approval must name (SPEC-R3-UI §6.4).

    Taken from the text as stored, before redaction, so it is the same on the Bridge and in the
    request; it reveals nothing of the text.
    """
    return hashlib.sha256(f"{ticket.title}\n\n{ticket.body}".encode()).hexdigest()
