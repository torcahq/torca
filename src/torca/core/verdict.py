"""The verdict line of a review (``VERDICT: PASS`` or ``VERDICT: BLOCK``).

Lives apart from :mod:`torca.core.report` (which re-exports it) so the outcome policy can read it
without importing the report pass.
"""

from __future__ import annotations

from typing import Literal

Verdict = Literal["pass", "block"]

_FENCES = ("```", "~~~")
_LINES: dict[str, Verdict] = {"VERDICT: PASS": "pass", "VERDICT: BLOCK": "block"}


def parse_verdict(text: str) -> Verdict | None:
    """The verdict a review text gives, or ``None``.

    Only lines outside fenced code blocks count. A line matches when it is exactly
    ``VERDICT: PASS`` or ``VERDICT: BLOCK``, ignoring case and surrounding spaces. Matches that
    all agree give that verdict; none, or matches that disagree, give ``None``.
    """
    found: set[Verdict] = set()
    fence: str | None = None
    for raw in text.splitlines():
        line = raw.strip()
        if fence is None and line.startswith(_FENCES):
            fence = line[:3]
            continue
        if fence is not None:
            if line.startswith(fence):
                fence = None
            continue
        match = _LINES.get(line.upper())
        if match is not None:
            found.add(match)
    return next(iter(found)) if len(found) == 1 else None
