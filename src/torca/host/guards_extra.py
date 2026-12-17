"""The ``load`` and ``clock`` guards of the pool host (SPEC §5.5)."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from datetime import UTC
from email.utils import parsedate_to_datetime
from pathlib import Path

from torca.host.guards import GuardContext, GuardResult, _read_json, _write_json

__all__ = ["CLOCK_CACHE_FILE", "CLOCK_CACHE_TTL_S", "ClockGuard", "LoadGuard"]

CLOCK_CACHE_FILE = "clock_skew.json"
CLOCK_CACHE_TTL_S = 600.0

_HEAD_TIMEOUT_S = 0.8
"""httpx's limit per phase (connect, write, read); it does not bound the whole request."""

_HEAD_DEADLINE_S = 1.0
"""The longest the clock guard waits for the whole request, DNS included; well inside the 2 s
of :func:`torca.host.guards.run_guards`."""


class LoadGuard:
    """The 5-minute load average per CPU must not be above ``guards.max_load_per_cpu``."""

    name = "load"

    def __init__(
        self,
        loadavg: Callable[[], tuple[float, float, float]] | None = None,
        cpu_count: Callable[[], int | None] | None = None,
    ) -> None:
        self._loadavg = loadavg or os.getloadavg
        self._cpu_count = cpu_count or os.cpu_count

    def check(self, ctx: GuardContext) -> GuardResult:
        limit = ctx.host.guards.max_load_per_cpu
        if limit is None:
            return GuardResult(name=self.name, ok=True, detail="off")
        load = self._loadavg()[1] / (self._cpu_count() or 1)
        detail = f"5-minute load {load:.2f} per CPU, limit {limit:g}"
        return GuardResult(name=self.name, ok=load <= limit, detail=detail)


def _head_date(url: str) -> str | None:
    """The ``Date`` header of a HEAD on ``url``, whatever the status."""
    import httpx

    date: str | None = httpx.head(url, timeout=_HEAD_TIMEOUT_S).headers.get("date")
    return date


class ClockGuard:
    """The local clock must be within ``guards.max_clock_skew_s`` of the Prefect server's.

    The skew is read from the ``Date`` header of the API URL and cached in ``state_dir`` for
    10 minutes. A server that cannot be asked is not evidence of a wrong clock: the guard passes.
    """

    name = "clock"

    def __init__(
        self,
        state_dir: Path,
        head_date: Callable[[str], str | None] | None = None,
        *,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._path = state_dir / CLOCK_CACHE_FILE
        self._head_date = head_date or _head_date
        self._now = now

    def check(self, ctx: GuardContext) -> GuardResult:
        limit = ctx.host.guards.max_clock_skew_s
        try:
            skew = self._skew(ctx.host.bridge.api_url)
        except Exception as exc:
            detail = f"not checked: cannot read the server time ({type(exc).__name__})"
            return GuardResult(name=self.name, ok=True, detail=detail)
        detail = f"clock differs from the server by {abs(skew):.0f} s, limit {limit} s"
        return GuardResult(name=self.name, ok=abs(skew) <= limit, detail=detail)

    def _skew(self, url: str) -> float:
        """Local time minus server time in seconds; raises if the server cannot be asked."""
        cache = _read_json(self._path)
        at, skew = cache.get("at"), cache.get("skew")
        if (
            cache.get("url") == url
            and isinstance(at, int | float)
            and isinstance(skew, int | float)
            and 0 <= self._now() - at < CLOCK_CACHE_TTL_S
        ):
            return float(skew)
        before = self._now()
        header = self._head_within_deadline(url)
        after = self._now()
        if header is None:
            raise ValueError("no Date header")
        server = parsedate_to_datetime(header)
        if server.tzinfo is None:
            server = server.replace(tzinfo=UTC)
        fresh = (before + after) / 2 - server.timestamp()
        _write_json(self._path, {"url": url, "at": after, "skew": fresh})
        return fresh

    def _head_within_deadline(self, url: str) -> str | None:
        """``head_date(url)``, or ``TimeoutError`` after :data:`_HEAD_DEADLINE_S`.

        A request that is too slow is left behind in a daemon thread; its answer is dropped.
        """
        answer: list[str | None] = []
        errors: list[Exception] = []

        def ask() -> None:
            try:
                answer.append(self._head_date(url))
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=ask, daemon=True, name="clock-head")
        thread.start()
        thread.join(_HEAD_DEADLINE_S)
        if errors:
            raise errors[0]
        if not answer:
            raise TimeoutError(f"no answer within {_HEAD_DEADLINE_S:g} s")
        return answer[0]
