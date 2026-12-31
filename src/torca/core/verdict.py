"""The verdict line of a review (``VERDICT: PASS`` or ``VERDICT: BLOCK``).

Lives apart from :mod:`torca.core.report` (which re-exports it) so the outcome policy can read it
without importing the report pass.
"""

from __future__ import annotations

import re
from typing import Literal

Verdict = Literal["pass", "block"]

# A block opens at an indent of at most three, or deeper inside a list item; it closes at most
# three deeper than it opened, so a run quoted inside the block does not end it.
_OPEN = re.compile(r"^(\s*)(`{3,}|~{3,})(.*)$")
_CLOSE = re.compile(r"^(\s*)(`{3,}|~{3,})\s*$")
_ITEM = re.compile(r"^\s*([-*+]|\d{1,9}[.)])\s")
_LINES: dict[str, Verdict] = {"VERDICT: PASS": "pass", "VERDICT: BLOCK": "block"}


def parse_verdict(text: str) -> Verdict | None:
    """The verdict a review text gives, or ``None``.

    Only lines outside fenced code blocks count (as in CommonMark: three or more backticks or
    tildes open one; a run of the same character, at least as long, closes it). A line matches when
    it is exactly ``VERDICT: PASS`` or ``VERDICT: BLOCK``, ignoring case and surrounding spaces.
    Matches that all agree give that verdict; none, or matches that disagree, give ``None``.

    This is not a full Markdown parser, so it errs on the safe side. It does not track where a list
    item ends, so a ``VERDICT: BLOCK`` line in a block opened inside a list rules out ``pass``.
    And when a block is never closed and holds a verdict line that disagrees with the ones
    outside, the answer is ``None``.
    """
    found: set[Verdict] = set()
    hidden: set[Verdict] = set()  # verdict lines of the open block
    indent, fence = 0, None  # the indent and opening run of the open block
    listed = False  # the open block is inside a list item
    doubt = False  # a BLOCK line that such a block may not really contain
    in_list = False
    for line in text.splitlines():
        raw = line.expandtabs(4)  # indent is counted in columns, as in Markdown
        match = _LINES.get(raw.strip().upper())
        if fence is not None:
            closed = _CLOSE.match(raw)
            if closed is not None:
                space, run = closed.groups()
                if run[0] == fence[0] and len(run) >= len(fence) and len(space) <= indent + 3:
                    fence = None
                    doubt = doubt or (listed and "block" in hidden)
                    hidden.clear()
                    continue
            if match is not None:
                hidden.add(match)
            continue
        if _ITEM.match(raw):
            in_list = True
        elif raw.strip() and not raw[0].isspace():
            in_list = False
        opened = _OPEN.match(raw)
        if opened is not None:
            space, run, info = opened.groups()
            if (len(space) <= 3 or in_list) and (run[0] != "`" or "`" not in info):
                indent, fence, listed = len(space), run, in_list
                continue
        if match is not None:
            found.add(match)
    if len(found) != 1 or hidden - found or (doubt and "pass" in found):
        return None
    return next(iter(found))
