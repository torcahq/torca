"""Read a growing Prefect run log without skipping or repeating a line.

Prefect orders a run's log by time and its client sends lines in batches, so a batch that arrives
late is sorted **in front of** lines already read and moves them all. :class:`LogCursor` therefore
re-reads an overlap before what it has read, notices when that part of the log moved (the line
where the overlap begins is not the one seen last time) and then reads further back, twice as far
each time, until it finds its place again. Lines are recognised by (time, level, message), so a
late burst of any size is delivered once, not only what fits in the overlap.

Used by the web log topic (:mod:`torca.cloud.topics.log`) and by ``torca jobs logs --follow``.
"""

from __future__ import annotations

import collections
from datetime import datetime
from types import ModuleType
from typing import Any

from torca import prefect_io
from torca.prefect_io import LogLine

__all__ = ["MAX_KNOWN", "READ_LINES", "LogCursor"]

READ_LINES = 500
"""Most new Prefect lines read in one call."""
MAX_KNOWN = 200_000
"""Lines of one run remembered to recognise a late one (a 2 MiB console is about 40,000)."""

LineKey = tuple[datetime, int, str]


def line_key(line: LogLine) -> LineKey:
    return line.timestamp, line.level, line.message


class LogCursor:
    """Where one run's log has been read to."""

    def __init__(self) -> None:
        self.read = 0
        """Prefect lines read so far (their index in Prefect's order)."""
        self.recent: collections.deque[LineKey] = collections.deque(maxlen=prefect_io.LOG_OVERLAP)
        """The last lines read: where the overlap begins."""
        self.known: collections.Counter[LineKey] = collections.Counter()
        """Every line handed out (up to :data:`MAX_KNOWN`)."""

    def next_lines(self, port: ModuleType | Any, run_id: str) -> tuple[list[LogLine], bool]:  # noqa: ANN401
        """The lines not handed out yet, and whether this read reached the end of the log."""
        start, page, asked = self._read_page(port, run_id)
        new = self._new_lines(page)
        self.read = start + len(page)
        self.recent.clear()
        self.recent.extend(line_key(line) for line in page[-prefect_io.LOG_OVERLAP :])
        if len(self.known) < MAX_KNOWN:
            self.known.update(line_key(line) for line in new)
        return new, len(page) < asked

    def _read_page(self, port: Any, run_id: str) -> tuple[int, list[LogLine], int]:  # noqa: ANN401
        start = max(0, self.read - prefect_io.LOG_OVERLAP)
        stride = READ_LINES
        while True:
            asked = (self.read - start) + READ_LINES
            page: list[LogLine] = port.read_run_logs(run_id, start, asked)
            anchor = self.recent[0] if self.recent else None
            moved = anchor is not None and start > 0 and (not page or line_key(page[0]) != anchor)
            if not moved:
                return start, page, asked
            start = max(0, start - stride)
            stride *= 2

    def _new_lines(self, page: list[LogLine]) -> list[LogLine]:
        known = self.known.copy() if len(self.known) < MAX_KNOWN else collections.Counter()
        recent = collections.Counter(self.recent)
        new: list[LogLine] = []
        for line in page:
            key = line_key(line)
            if known[key] > 0:
                known[key] -= 1
            elif recent[key] > 0:
                recent[key] -= 1
            else:
                new.append(line)
        return new
