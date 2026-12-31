"""The verdict line of a review (``VERDICT: PASS`` or ``VERDICT: BLOCK``).

Lives apart from :mod:`torca.core.report` (which re-exports it) so the outcome policy can read it
without importing the report pass.
"""

from __future__ import annotations

import re
from typing import Literal

Verdict = Literal["pass", "block"]

# The opener may be indented by any amount (a block inside a list item); the closer by at most
# three more than its opener, so a run quoted inside the block does not end it.
_OPEN = re.compile(r"^(\s*)(`{3,}|~{3,})(.*)$")
_CLOSE = re.compile(r"^(\s*)(`{3,}|~{3,})\s*$")
_LINES: dict[str, Verdict] = {"VERDICT: PASS": "pass", "VERDICT: BLOCK": "block"}


def parse_verdict(text: str) -> Verdict | None:
    """The verdict a review text gives, or ``None``.

    Only lines outside fenced code blocks count (as in CommonMark: three or more backticks or
    tildes open one; a run of the same character, at least as long, closes it). A line matches when
    it is exactly ``VERDICT: PASS`` or ``VERDICT: BLOCK``, ignoring case and surrounding spaces.
    Matches that all agree give that verdict; none, or matches that disagree, give ``None``.

    This is not a full Markdown parser, so it errs on the safe side: a ``VERDICT: BLOCK`` line
    anywhere, also inside a code block, rules out ``pass``.
    """
    found: set[Verdict] = set()
    block_line = False
    indent, fence = 0, None  # the indent and opening run of the open block
    for raw in text.splitlines():
        match = _LINES.get(raw.strip().upper())
        block_line = block_line or match == "block"
        if fence is not None:
            closed = _CLOSE.match(raw)
            if closed is not None:
                space, run = closed.groups()
                if run[0] == fence[0] and len(run) >= len(fence) and len(space) <= indent + 3:
                    fence = None
            continue
        opened = _OPEN.match(raw)
        if opened is not None:
            space, run, info = opened.groups()
            if run[0] != "`" or "`" not in info:
                indent, fence = len(space), run
                continue
        if match is not None:
            found.add(match)
    verdict = next(iter(found)) if len(found) == 1 else None
    return None if verdict == "pass" and block_line else verdict
