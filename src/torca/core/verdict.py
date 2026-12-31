"""The verdict line of a review (``VERDICT: PASS`` or ``VERDICT: BLOCK``).

Lives apart from :mod:`torca.core.report` (which re-exports it) so the outcome policy can read it
without importing the report pass.
"""

from __future__ import annotations

import re
from typing import Literal

Verdict = Literal["pass", "block"]

# Any indent: a block inside a list item is indented further than CommonMark allows at top level,
# and list containers are not tracked here.
_OPEN = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_CLOSE = re.compile(r"^\s*(`{3,}|~{3,})\s*$")
_LINES: dict[str, Verdict] = {"VERDICT: PASS": "pass", "VERDICT: BLOCK": "block"}


def parse_verdict(text: str) -> Verdict | None:
    """The verdict a review text gives, or ``None``.

    Only lines outside fenced code blocks count (as in CommonMark, at any indent: three or more
    backticks or tildes open one; a run of the same character, at least as long and followed only
    by spaces, closes it). A line matches when it is exactly ``VERDICT: PASS`` or
    ``VERDICT: BLOCK``, ignoring case and surrounding spaces. Matches that all agree give that
    verdict; none, or matches that disagree, give ``None``.
    """
    found: set[Verdict] = set()
    fence: str | None = None  # the opening run of the open block
    for raw in text.splitlines():
        if fence is not None:
            closed = _CLOSE.match(raw)
            if closed is not None:
                run = closed.group(1)
                if run[0] == fence[0] and len(run) >= len(fence):
                    fence = None
            continue
        opened = _OPEN.match(raw)
        if opened is not None:
            run, info = opened.groups()
            if run[0] != "`" or "`" not in info:
                fence = run
                continue
        match = _LINES.get(raw.strip().upper())
        if match is not None:
            found.add(match)
    return next(iter(found)) if len(found) == 1 else None
