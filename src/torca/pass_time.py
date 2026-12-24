"""Pass times, and one throttled warning when a pass is slow (PERF-PASS-TIME).

Used by ``torca cloud run`` (:mod:`torca.cloud.loop`, its collectors) and the reconcile pass
(:mod:`torca.core.reconcile`, its steps). Times come from a monotonic clock that the caller passes
in, so tests use a fake one. The warning names only the parts and their seconds, never data.

See ``docs/operations.md``, "When a pass is slow".
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

__all__ = [
    "SLOWEST_SHOWN",
    "WARN_AGAIN_AFTER_S",
    "WARN_AGAIN_FACTOR",
    "PassTimer",
    "SlowPassWarning",
    "report",
]

SLOWEST_SHOWN = 3
"""How many of the slowest parts a warning names."""

WARN_AGAIN_AFTER_S = 3600.0
"""After a warning, the next one of the same kind comes only this many seconds later ..."""

WARN_AGAIN_FACTOR = 2.0
"""... or once a pass takes this many times as long as the one last warned about."""

Clock = Callable[[], float]


@dataclass
class PassTimer:
    """Measures one pass and its named parts with ``clock`` (default :func:`time.monotonic`)."""

    clock: Clock = time.monotonic
    parts: dict[str, float] = field(default_factory=dict)
    started: float = field(init=False)

    def __post_init__(self) -> None:
        self.started = self.clock()

    @contextmanager
    def part(self, name: str) -> Iterator[None]:
        """Time the block as ``name``, also when it raises (the error passes on)."""
        start = self.clock()
        try:
            yield
        finally:
            self.parts[name] = self.parts.get(name, 0.0) + self.clock() - start

    def elapsed(self) -> float:
        """Seconds since the timer was made."""
        return self.clock() - self.started

    def slowest(self, count: int = SLOWEST_SHOWN) -> list[tuple[str, float]]:
        """The ``count`` slowest parts, slowest first (ties by name)."""
        return sorted(self.parts.items(), key=lambda p: (-p[1], p[0]))[:count]

    def describe(self, count: int = SLOWEST_SHOWN) -> str:
        """``name 1.2 s, other 0.4 s``: the slowest parts."""
        return ", ".join(f"{name} {seconds:.1f} s" for name, seconds in self.slowest(count))


@dataclass
class SlowPassWarning:
    """Decides whether a slow pass is warned about: the first one is; the next only after
    :data:`WARN_AGAIN_AFTER_S` or once its time reached :data:`WARN_AGAIN_FACTOR` times the time
    last warned about. Kept in memory, so it starts over in a new process."""

    last_at: float | None = None
    last_s: float = 0.0

    def due(self, seconds: float, now: float) -> bool:
        """True when a pass of ``seconds`` ending at ``now`` (monotonic) is to be warned about;
        then it is remembered as the last warning."""
        if (
            self.last_at is not None
            and now - self.last_at < WARN_AGAIN_AFTER_S
            and seconds < self.last_s * WARN_AGAIN_FACTOR
        ):
            return False
        self.last_at = now
        self.last_s = seconds
        return True


def report(
    logger: logging.Logger,
    what: str,
    timer: PassTimer,
    seconds: float,
    limit_s: float,
    budget: str,
    warning: SlowPassWarning,
) -> None:
    """Log the pass's time at DEBUG and, when it is over ``limit_s`` and the throttle lets it,
    one WARNING: ``<what>: <seconds> s <budget>; <slowest parts>``."""
    logger.debug("%s took %.1f s; %s", what, seconds, timer.describe() or "no parts")
    if seconds <= limit_s or not warning.due(seconds, timer.clock()):
        return
    logger.warning("slow %s: %.1f s %s; %s", what, seconds, budget, timer.describe())
