"""Host actions: stop new work on one worker, and let it start work again (``pause_host``,
``resume_host``).

Both name one host and nothing else; there is no duration, no reason text and no other scope. On
the Bridge they are the same code as ``torca pause host:H`` and ``torca resume host:H``.
"""

from __future__ import annotations

from typing import Annotated, ClassVar

from pydantic import Field

from torca.contracts.cloud.requests import RequestArgs

HOST_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$"
"""A host name as a request may carry it: no ``:`` or ``/``, so it cannot form another scope."""


class PauseHostArgs(RequestArgs):
    """``pause_host``: no new work starts on ``host``; running jobs continue."""

    NAME: ClassVar[str] = "pause_host"
    SCOPE: ClassVar[str] = "tickets"

    host: str = Field(pattern=HOST_PATTERN, description="The worker's host name.")


class SetHostLabelsArgs(RequestArgs):
    """``host.labels``: set every label of ``host`` (the same as ``torca hosts label add|rm``).
    The host need not be online. Runs with ``[cloud] queue_actions``; administrators only."""

    NAME: ClassVar[str] = "host.labels"
    SCOPE: ClassVar[str] = "tickets"

    host: str = Field(pattern=HOST_PATTERN, description="The worker's host name.")
    labels: list[Annotated[str, Field(pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$", max_length=32)]] = Field(
        max_length=50, description="Every label the host has after the change."
    )


class ResumeHostArgs(RequestArgs):
    """``resume_host``: lift the pause of scope ``host:<host>``, and no other pause."""

    NAME: ClassVar[str] = "resume_host"
    SCOPE: ClassVar[str] = "tickets"

    host: str = Field(pattern=HOST_PATTERN, description="The worker's host name.")
