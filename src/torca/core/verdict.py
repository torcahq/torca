"""The verdict line of a review (``VERDICT: PASS`` or ``VERDICT: BLOCK``).

Lives apart from :mod:`torca.core.report` (which re-exports it) so the outcome policy can read it
without importing the report pass.
"""

from __future__ import annotations

import re
from typing import Literal

from markdown_it import MarkdownIt

Verdict = Literal["pass", "block"]

_LINES: dict[str, Verdict] = {"VERDICT: PASS": "pass", "VERDICT: BLOCK": "block"}
_NEWLINE = re.compile(r"\r\n|\r|\n")  # the line ends Markdown knows


def parse_verdict(text: str) -> Verdict | None:
    """The verdict a review text gives, or ``None``.

    Only lines outside fenced code blocks count; where a block starts and ends is read by a
    CommonMark parser. A line matches when it is exactly ``VERDICT: PASS`` or ``VERDICT: BLOCK``,
    ignoring case and surrounding spaces. Matches that all agree give that verdict; none, or
    matches that disagree, give ``None``. So does a block that is never closed (a cut report, or a
    stray fence) and holds a line that disagrees with the ones outside.
    """
    lines = _NEWLINE.split(text)
    fenced: set[int] = set()
    unclosed: set[int] = set()
    for token in MarkdownIt("commonmark").parse(text + "\n"):  # every line ends
        if token.type != "fence" or token.map is None:
            continue
        start, end = token.map
        fenced.update(range(start, end))
        if end - start < token.content.count("\n") + 2:  # no closing line in the block
            unclosed.update(range(start + 1, end))

    def verdicts(numbers: set[int]) -> set[Verdict]:
        return {v for n in numbers if (v := _LINES.get(lines[n].strip().upper())) is not None}

    found = verdicts(set(range(len(lines))) - fenced)
    if len(found) != 1 or verdicts(unclosed) - found:
        return None
    return next(iter(found))
