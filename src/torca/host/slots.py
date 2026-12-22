"""How many jobs fit on this machine now (SLOTS-AUTO). Pure: no file, process or clock is read here.

``host.toml`` ``limit`` is the most jobs a worker ever runs. With ``slots = "auto"`` (the default)
the worker works out a smaller number from its machine and from what the jobs of each project
really used (:mod:`torca.host.usage`); ``slots = "fixed"`` uses ``limit`` as before.

**The rule** (:func:`fit`, SLOTS-TYPICAL). Jobs use far less than their peak most of the time, and
their peaks (type checks, builds) are short, so they rarely come at the same moment. Each job is
therefore counted with its *typical* memory, and on top there is room for the two largest
*bursts* at once:

- The *peak* of a job of a project is :func:`torca.host.usage.expected_peak` (or
  :data:`DEFAULT_JOB_BYTES` without history; a project with too few jobs of its own takes the
  history of all projects of its repository, :func:`torca.host.usage.expected`), its *typical* use
  :func:`torca.host.usage.expected_typical` (the 80th percentile of the jobs' averages, or half
  the peak while too few jobs have one), never above the peak. A job's *burst* is its peak minus
  what it is counted with. A project without any history counts with its whole default peak and
  no burst, as before SLOTS-TYPICAL: on a new worker the default may be far below the real peaks
  (a simulated 40 GB worker with "web" jobs ran out of memory with half of it as typical).
- A running job counts with the larger of its typical and its present use. Available memory (from
  :mod:`torca.host.load`, ZFS cache counted) already lacks what it uses now, so only the rest,
  ``max(typical, now) - now``, is taken from it: memory is never counted twice. A running job whose
  present use is unknown counts with its whole peak and no burst (its present use is then counted
  twice, so the estimate errs towards fewer jobs).
- A new job counts like a job of the heaviest project: the largest peak and the largest typical
  among the projects that ran here lately (a usage record in the last :data:`RECENT_S`) or run
  now, because the project of the next job is not known. A new job also brings its own torca
  Python process (:data:`TORCA_PROCESS_BYTES`), which the usage records leave out. A run that was
  just handed to Prefect but has no job folder yet (``starting``) counts as a new job: the worker
  child sees it as starting, the Watchkeeper (which does not know it) as one of the new jobs, and
  both get the same number.
- ``n`` new jobs fit when ``available - min_free_ram_gb`` holds what the running jobs still take,
  ``(starting + n)`` new jobs at their typical use, and the two largest bursts among all of them,
  new ones included. One job alone thus has room for its whole peak.
- Bounds: at most :data:`JOBS_PER_CPU` per CPU, at most ``limit``, and never fewer than one.
  Total memory only checks the reading: available memory above it is an error (``limit``).

The result counts the running jobs too: it may fall below them. Then nothing new starts and nothing
running is stopped.

**No flapping** (:class:`Steady`). The number falls at once (memory is the scarce thing), but
rises only after the higher number has held for :data:`RISE_HOLD_S`, and then to the lowest
number seen during that time. A job that ends frees its memory at once; the number then waits two
minutes before it offers that slot again, so intake does not see it move up and down at every
poll.

The Watchkeeper (which reports the number) and the worker child (which applies it) both use
:class:`Slots`; :mod:`torca.host.slots_io` reads the inputs. Any failure there means ``limit``.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field

from pydantic import BaseModel, ConfigDict, ValidationError

__all__ = [
    "BURSTS_AT_ONCE",
    "DEFAULT_JOB_BYTES",
    "ENV_VAR",
    "JOBS_PER_CPU",
    "RECENT_S",
    "RISE_HOLD_S",
    "TORCA_PROCESS_BYTES",
    "Inputs",
    "Running",
    "Settings",
    "Slots",
    "Steady",
    "fit",
    "new_job",
    "new_job_bytes",
]

GIB = 1024**3

ENV_VAR = "TORCA_SLOTS"
"""The worker child's environment variable with :class:`Settings` as JSON; unset means
``slots = "fixed"`` (the child uses ``limit``, as before SLOTS-AUTO)."""

DEFAULT_JOB_BYTES = 4 * GIB
"""The expected peak of a job of a project without enough history (fewer than
:data:`torca.host.usage.MIN_JOBS` jobs). Two real workers with 10 and 12 agent jobs used about
2 GB per job at a random moment; a job's peak (tests, builds) is higher, so twice that is careful
without making a new worker take only one or two jobs. Such a job counts with all of it: without
history its typical use and its bursts are unknown (SLOTS-TYPICAL)."""

TORCA_PROCESS_BYTES = 300 * 1024**2
"""The job's own torca Python process (Prefect's flow run with the job core), which is about
200-300 MB resident. :class:`torca.host.usage.UsageMeter` runs in that process and never counts
itself, so the recorded peaks leave it out; a new job needs it on top of its expected peak."""

JOBS_PER_CPU = 1.0
"""Most jobs per CPU. An agent mostly waits for its model, but its verify commands (tests, builds)
use whole CPUs; more than one job per CPU makes them all slow even with enough memory."""

BURSTS_AT_ONCE = 2
"""How many jobs :func:`fit` leaves room for to be at their peak at the same moment. Peaks (type
checks, builds) are short, so more at once are rare; ``min_free_ram_gb`` takes what is beyond."""

RECENT_S = 7 * 24 * 3600.0
"""How recent a project's last usage record must be for its expected peak to size a new job. The
usage store never forgets a project, so without this one heavy project that ran once, long ago,
would lower the slots of the worker for good; a week keeps the projects of a normal work cycle."""

RISE_HOLD_S = 120.0
"""How long a higher number must hold before the effective number rises to it: four host report
intervals, so that intake sees one step and not a number that moves at every poll."""


@dataclass(frozen=True, slots=True)
class Running:
    """A job that is running on this machine."""

    project: str | None
    now_bytes: int | None = None
    """What its process tree uses now (without its torca process); ``None`` when unknown."""
    repo: str | None = None
    """The repository of its spec (:func:`torca.host.usage.repo_key`); ``None`` when unknown."""


@dataclass(frozen=True, slots=True)
class Inputs:
    """Everything :func:`fit` needs, read at one moment."""

    total_bytes: int
    available_bytes: int
    cpus: int
    running: Sequence[Running] = ()
    peaks: Mapping[str, int | None] = field(default_factory=dict)
    """Expected peak per project (:func:`torca.host.usage.expected_peak`); ``None`` or missing
    means no history."""
    starting: int = 0
    """Runs that hold a slot but have no job folder yet."""
    typicals: Mapping[str, int | None] = field(default_factory=dict)
    """Expected typical use per project (:func:`torca.host.usage.expected_typical`); ``None`` or
    missing means half the expected peak."""


def _need(project: str | None, peaks: Mapping[str, int | None]) -> int:
    """The expected peak of a job of ``project``, without its torca process."""
    peak = peaks.get(project) if project is not None else None
    return DEFAULT_JOB_BYTES if peak is None else max(0, peak)


def _typical(
    project: str | None, peaks: Mapping[str, int | None], typicals: Mapping[str, int | None]
) -> int:
    """The expected typical use of a job of ``project``, never above its peak. Unknown: half of
    its expected peak, or the whole :data:`DEFAULT_JOB_BYTES` when that is unknown too."""
    need = _need(project, peaks)
    typical = typicals.get(project) if project is not None else None
    if typical is not None:
        return min(need, max(0, typical))
    peak = peaks.get(project) if project is not None else None
    return need if peak is None else need // 2


def new_job_bytes(peaks: Mapping[str, int | None], projects: Iterable[str | None] = ()) -> int:
    """The peak a new job is counted with: the largest expected peak among the projects in
    ``peaks`` and ``projects`` (the running ones), or the default, plus its torca process."""
    needs = [_need(p, peaks) for p in {*peaks, *projects}]
    return max(needs, default=DEFAULT_JOB_BYTES) + TORCA_PROCESS_BYTES


def new_job(
    peaks: Mapping[str, int | None],
    typicals: Mapping[str, int | None],
    projects: Iterable[str | None] = (),
) -> tuple[int, int]:
    """``(typical, peak)`` of a new job: the largest of each among the projects in ``peaks``,
    ``typicals`` and ``projects`` (the running ones), each with its torca process."""
    names = {*peaks, *typicals, *projects}
    peak = new_job_bytes(peaks, names)
    typical = max((_typical(p, peaks, typicals) for p in names), default=DEFAULT_JOB_BYTES)
    return min(peak, typical + TORCA_PROCESS_BYTES), peak


def fit(inputs: Inputs, *, limit: int, min_free_bytes: int) -> int:
    """How many jobs this machine should run now, running ones included (module docstring)."""
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if not 0 <= inputs.available_bytes <= inputs.total_bytes:
        raise ValueError("available memory is not between 0 and the total")
    peaks, typicals = inputs.peaks, inputs.typicals
    new_typical, new_peak = new_job(peaks, typicals, (r.project for r in inputs.running))
    new_burst = new_peak - new_typical
    taken = 0  # what the jobs still take out of available memory, bursts aside
    bursts: list[int] = []
    for job in inputs.running:
        need = _need(job.project, peaks)
        if job.now_bytes is None:
            # Unknown present use: the whole peak. What the job uses now is then counted twice
            # (it is missing from available memory too), so this errs towards fewer jobs.
            taken += need
            continue
        now = max(0, job.now_bytes)
        counted = max(_typical(job.project, peaks, typicals), now)
        taken += counted - now  # ``now`` is already gone from available memory
        bursts.append(max(0, need - counted))
    taken += inputs.starting * new_typical
    bursts += [new_burst] * min(BURSTS_AT_ONCE, inputs.starting)
    top = sorted(bursts, reverse=True)[:BURSTS_AT_ONCE]
    spare = inputs.available_bytes - min_free_bytes - taken
    by_cpu = math.floor(max(1, inputs.cpus) * JOBS_PER_CPU)
    cap = min(limit, by_cpu)
    have = len(inputs.running) + inputs.starting
    new = 0
    while have + new < cap:
        more = new + 1
        both = [*top, *[new_burst] * min(BURSTS_AT_ONCE, more)]
        if more * new_typical + sum(sorted(both, reverse=True)[:BURSTS_AT_ONCE]) > spare:
            break
        new = more
    return max(1, min(limit, have + new, by_cpu))


class Steady:
    """The effective number without flapping: falls at once, rises after :data:`RISE_HOLD_S`."""

    def __init__(self, hold_s: float = RISE_HOLD_S) -> None:
        self.hold_s = hold_s
        self.value: int | None = None
        self._since: float | None = None
        self._low = 0

    def update(self, raw: int, now: float) -> int:
        if self.value is None or raw <= self.value:
            self.value = raw if self.value is None else min(self.value, raw)
            self._since = None
        elif self._since is None:
            self._since, self._low = now, raw
        else:
            self._low = min(self._low, raw)
            if now - self._since >= self.hold_s:
                self.value, self._since = self._low, None
        return self.value


@dataclass(frozen=True, slots=True)
class Settings:
    """What :class:`Slots` needs from ``host.toml`` (for the child: :data:`ENV_VAR`)."""

    limit: int
    min_free_ram_gb: float
    scratch: str
    state_dir: str

    def to_env(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> Settings | None:
        """The settings in ``environ``, or ``None`` (fixed slots) when there are none.

        Raises ``ValueError`` on a malformed value (naming the fields, not the value)."""
        raw = environ.get(ENV_VAR)
        if not raw:
            return None
        try:
            env = _SettingsEnv.model_validate_json(raw)
        except ValidationError as exc:
            fields = sorted({".".join(str(p) for p in e["loc"]) or "(root)" for e in exc.errors()})
            raise ValueError(f"bad {ENV_VAR}: {', '.join(fields)}") from None
        if env.limit < 1 or env.min_free_ram_gb < 0:
            raise ValueError(f"bad {ENV_VAR}: limit or min_free_ram_gb out of range")
        return cls(env.limit, env.min_free_ram_gb, env.scratch, env.state_dir)


class _SettingsEnv(BaseModel):
    """:data:`ENV_VAR` as the Watchkeeper writes it (:meth:`Settings.to_env`); unknown keys from
    a newer Watchkeeper are ignored."""

    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)

    limit: int
    min_free_ram_gb: float
    scratch: str
    state_dir: str


class Slots:
    """The effective number of slots of one worker, ``read`` at each call (see the module).

    ``read(held)`` returns the :class:`Inputs` now, where ``held`` is the slots this worker's
    Prefect worker holds (the child knows it; the Watchkeeper passes 0). When it, or :func:`fit`,
    fails, the number is ``limit``: a failure here never stops a worker from taking work."""

    def __init__(
        self,
        limit: int,
        min_free_ram_gb: float,
        read: Callable[[int], Inputs],
        *,
        hold_s: float = RISE_HOLD_S,
    ) -> None:
        self.limit = limit
        self.min_free_bytes = int(min_free_ram_gb * GIB)
        self._read = read
        self._steady = Steady(hold_s)
        self.error: str | None = None
        """Why the last :meth:`update` fell back to ``limit``; ``None`` when it did not."""

    def update(self, now: float, held: int = 0) -> int:
        try:
            raw = fit(self._read(held), limit=self.limit, min_free_bytes=self.min_free_bytes)
        except Exception as exc:
            # As without SLOTS-AUTO, and at once; the steady number is kept for the next reading.
            self.error = str(exc) or type(exc).__name__
            return self.limit
        self.error = None
        return self._steady.update(raw, now)
