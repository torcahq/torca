"""How many new runs the worker child may start at one poll, from its machine's load (LOAD-GATE).

Sixteen jobs that start within seconds all look harmless at first and become heavy together
minutes later. So the worker child (:mod:`torca.host.worker_child`) asks :class:`LoadGate` at every
poll, before the even sharing of :mod:`torca.host.spread`:

- **Busy** (:class:`torca.host.load.BusyState`: CPU or memory above ``busy_above_pct``, until both
  are below ``resume_below_pct``): take nothing. The runs stay Scheduled in their queue for any
  other worker; they are not taken and declined.
- **One job always runs.** A worker with no running job takes one run even when its machine is
  busy (because of other programs), so that no ticket waits forever.
- **Gradually.** Otherwise at most ``start_step`` new runs (default :data:`STEP`) start at once.
  A started run counts as *settling* for ``start_settle_s`` (default :data:`SETTLE_S`): it may not
  be heavy yet, and the CPU average of :mod:`torca.host.load` (about 30 s) does not show it yet.
  The worker takes no more than ``start_step`` minus the runs still settling, so the next step
  waits for a CPU and memory window measured after the last step.

The gate measures the machine itself at every poll (the Watchkeeper measures only every 30 s,
too rarely for a burst). Its settings reach the child as one environment variable
(:data:`ENV_VAR`, set by the Watchkeeper); without it the gate is off and the worker takes work
as before. ``busy_above_pct = "off"`` turns the whole gate off, steps included.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass

from pydantic import BaseModel, ConfigDict, ValidationError

from torca.host.load import BusyState, LoadReading, LoadSampler

__all__ = ["ENV_VAR", "SETTLE_S", "STEP", "GateSettings", "LoadGate"]

ENV_VAR = "TORCA_LOAD_GATE"
"""The child's environment variable with the gate settings as JSON (:meth:`GateSettings.to_env`)."""

STEP = 2
"""How many new runs start at once on a machine that is not busy."""

SETTLE_S = 60.0
"""How long a started run counts as settling: Prefect starts its process and the agent loads its
tools within a few tens of seconds, and after 60 s the 30-s CPU average
(:data:`torca.host.load.WINDOW_S`) covers only time in which the run was already going."""


@dataclass(frozen=True)
class GateSettings:
    """The gate's settings, from ``host.toml [guards]``."""

    busy_above_pct: float
    resume_below_pct: float
    start_step: int = STEP
    start_settle_s: float = SETTLE_S

    def to_env(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> GateSettings | None:
        """The settings in ``environ``, or ``None`` (gate off) when there are none.

        Raises ``ValueError`` on a malformed value (naming the fields, not the value)."""
        raw = environ.get(ENV_VAR)
        if not raw:
            return None
        try:
            env = _GateEnv.model_validate_json(raw)
        except ValidationError as exc:
            fields = sorted({".".join(str(p) for p in e["loc"]) or "(root)" for e in exc.errors()})
            raise ValueError(f"bad {ENV_VAR}: {', '.join(fields)}") from None
        if env.start_step < 1 or env.start_settle_s < 0:
            raise ValueError(f"bad {ENV_VAR}: start_step or start_settle_s out of range")
        return cls(env.busy_above_pct, env.resume_below_pct, env.start_step, env.start_settle_s)


class _GateEnv(BaseModel):
    """:data:`ENV_VAR` as the Watchkeeper writes it (:meth:`GateSettings.to_env`); a missing step
    (older Watchkeeper) gets its default, unknown keys (newer one) are ignored."""

    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)

    busy_above_pct: float
    resume_below_pct: float
    start_step: int = STEP
    start_settle_s: float = SETTLE_S


class LoadGate:
    """Counts the new runs this worker may start now (see the module docstring)."""

    def __init__(
        self,
        settings: GateSettings,
        *,
        sampler: LoadSampler | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self._busy = BusyState(settings.busy_above_pct, settings.resume_below_pct)
        self._sampler = sampler or LoadSampler(clock=clock)
        self._clock = clock
        self._starts: list[float] = []
        """When each run that is still settling was started (monotonic)."""
        self.reading = LoadReading()

    @property
    def busy(self) -> bool:
        return self._busy.busy

    @property
    def reason(self) -> str:
        return self._busy.reason

    def measure(self) -> bool:
        """Read the machine now and update the busy state; returns whether it is busy.

        Call it at every poll, so that the CPU window builds up. A failed reading is unknown, and
        unknown never makes the machine busy."""
        try:
            self.reading = self._sampler.sample()
        except Exception:  # sample() should not raise; if it does, the load is unknown
            self.reading = LoadReading()
        return self._busy.update(self.reading.cpu_pct, self.reading.mem_pct)

    def settling(self) -> int:
        """Runs started less than ``start_settle_s`` ago."""
        now = self._clock()
        self._starts = [t for t in self._starts if now - t < self.settings.start_settle_s]
        return len(self._starts)

    def allowance(self, running: int) -> int:
        """How many new runs may start now, with ``running`` runs holding a slot of this worker.

        Uses the last :meth:`measure`."""
        settling = self.settling()
        if self._busy.busy:
            return 1 if running == 0 and settling == 0 else 0
        return max(0, self.settings.start_step - settling)

    def started(self, n: int) -> None:
        """``n`` new runs were passed on to be started now."""
        now = self._clock()
        self._starts.extend([now] * n)
