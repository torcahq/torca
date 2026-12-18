"""What a job really used: peak memory and CPU of its process tree, kept per project.

:class:`UsageMeter` is a daemon thread that samples the whole process tree of a job (the process
group and every descendant: agent, verify commands and what they start) every few seconds. It
keeps the peak of the summed memory and the CPU seconds used. A failed sample is skipped and never
disturbs the job.

Memory: on Linux the proportional set size (PSS, ``/proc/<pid>/smaps_rollup``) is summed, so shared
pages count once across the tree; where that cannot be read, the resident set (RSS) is used. On
macOS there is no PSS: the RSS from ``ps`` is summed, which counts shared pages once per process
and so may over-state the tree a little.

:class:`UsageStore` is a small JSON file in the worker's state directory with the last
:data:`KEEP` jobs per project. It is written atomically (temp file and rename) under an exclusive
file lock, so jobs that end at once lose no entry; an unreadable file counts as empty.
:func:`expected_peak` turns the records of a project into the memory a new job should be expected
to need. This module only records; nothing here changes scheduling.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import logging
import math
import os
import shutil
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

from torca.host.process import _members, _proc_table

__all__ = [
    "DEFAULT_INTERVAL_S",
    "KEEP",
    "MIN_JOBS",
    "UsageMeter",
    "UsageRecord",
    "UsageStore",
    "expected_peak",
    "sample_tree",
]

log = logging.getLogger(__name__)

DEFAULT_INTERVAL_S = 3.0
#: Jobs kept per project.
KEEP = 20
#: Fewest jobs needed for an expected value.
MIN_JOBS = 3
FILE_NAME = "usage.json"
_CLK_TCK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


@dataclass(frozen=True)
class UsageRecord:
    """One finished job."""

    peak_bytes: int
    cpu_seconds: float
    duration_s: float
    ended_at: float  # unix time


# ------------------------------------------------------------------------------------- sampling


def _read_linux(pid: int) -> tuple[int, float] | None:
    """(memory bytes, cpu seconds) of one process, or None if it is gone or unreadable."""
    try:
        mem = None
        try:
            with open(f"/proc/{pid}/smaps_rollup", "rb") as f:
                for line in f:
                    if line.startswith(b"Pss:"):
                        mem = int(line.split()[1]) * 1024
                        break
        except OSError:
            mem = None
        if mem is None:
            with open(f"/proc/{pid}/statm", "rb") as f:
                mem = int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        with open(f"/proc/{pid}/stat", "rb") as f:
            raw = f.read().decode("ascii", "replace")
        fields = raw[raw.rfind(")") + 2 :].split()
        cpu = (int(fields[11]) + int(fields[12])) / _CLK_TCK
    except (OSError, ValueError, IndexError):
        return None
    return mem, cpu


def _parse_cputime(text: str) -> float:  # pragma: no cover - macOS
    days = 0
    if "-" in text:
        d, text = text.split("-", 1)
        days = int(d)
    secs = 0.0
    for part in text.split(":"):
        secs = secs * 60 + float(part)
    return days * 86400 + secs


def _read_ps(pids: list[int]) -> dict[int, tuple[int, float]]:  # pragma: no cover - macOS
    ps = shutil.which("ps")
    if ps is None or not pids:
        return {}
    out = subprocess.run(  # noqa: S603 - fixed argv
        [ps, "-o", "pid=,rss=,time=", "-p", ",".join(map(str, pids))],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    result: dict[int, tuple[int, float]] = {}
    for line in out.splitlines():
        parts = line.split()
        try:
            result[int(parts[0])] = (int(parts[1]) * 1024, _parse_cputime(parts[2]))
        except (IndexError, ValueError):
            continue
    return result


def sample_tree(pgid: int) -> tuple[int, dict[int, float]]:
    """One sample of the tree of process group ``pgid``.

    Returns the memory in bytes summed over the live members and, per pid, the CPU seconds used so
    far. Raises nothing for a process that vanishes; it is just not counted.
    """
    pids = list(_members(pgid, _proc_table()))
    if os.path.exists("/proc/self/stat"):
        got = {p: r for p in pids if (r := _read_linux(p)) is not None}
    else:  # pragma: no cover - macOS
        got = _read_ps(pids)
    return sum(m for m, _ in got.values()), {p: c for p, (_, c) in got.items()}


class UsageMeter:
    """A daemon thread that tracks the peak memory and CPU of the tree of group ``pgid``.

    CPU is summed over every pid ever seen (each at its highest value), so a process that ended
    between two samples still counts what it was seen to use. Call :meth:`start` once and
    :meth:`stop` always; it takes a last sample, joins the thread and returns ``(peak_bytes,
    cpu_seconds)``.
    """

    def __init__(
        self,
        pgid: int,
        interval_s: float = DEFAULT_INTERVAL_S,
        sampler: Callable[[int], tuple[int, Mapping[int, float]]] = sample_tree,
    ) -> None:
        self._pgid = pgid
        self._interval = interval_s
        self._sampler = sampler
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._peak = 0
        self._cpu: dict[int, float] = {}
        self._thread = threading.Thread(target=self._run, name="usage-meter", daemon=True)

    @property
    def peak_bytes(self) -> int:
        with self._lock:
            return self._peak

    @property
    def cpu_seconds(self) -> float:
        with self._lock:
            return sum(self._cpu.values())

    def sample_once(self) -> None:
        try:
            mem, cpu = self._sampler(self._pgid)
        except Exception:
            log.debug("usage sample failed", exc_info=True)
            return
        with self._lock:
            self._peak = max(self._peak, mem)
            for pid, secs in cpu.items():
                self._cpu[pid] = max(self._cpu.get(pid, 0.0), secs)

    def _run(self) -> None:
        while True:
            self.sample_once()
            if self._stop.wait(self._interval):
                return

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> tuple[int, float]:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()
        return self.peak_bytes, self.cpu_seconds


# ---------------------------------------------------------------------------------------- store


def _valid(raw: object) -> UsageRecord | None:
    if not isinstance(raw, dict):
        return None
    try:
        rec = UsageRecord(
            peak_bytes=int(raw["peak_bytes"]),
            cpu_seconds=float(raw["cpu_seconds"]),
            duration_s=float(raw["duration_s"]),
            ended_at=float(raw["ended_at"]),
        )
    except (KeyError, TypeError, ValueError):
        return None
    if not all(math.isfinite(x) for x in (rec.cpu_seconds, rec.duration_s, rec.ended_at)):
        return None
    return rec


class UsageStore:
    """The file ``usage.json`` in ``state_dir``: the last :data:`KEEP` jobs per project."""

    def __init__(self, state_dir: Path) -> None:
        self._dir = Path(state_dir)
        self.path = self._dir / FILE_NAME

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        self._dir.mkdir(parents=True, exist_ok=True)
        with open(self._dir / (FILE_NAME + ".lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def _load(self) -> dict[str, list[UsageRecord]]:
        try:
            data = json.loads(self.path.read_text("utf-8"))
        except (OSError, ValueError):
            return {}
        if not isinstance(data, dict):
            return {}
        out: dict[str, list[UsageRecord]] = {}
        for project, items in data.items():
            if isinstance(items, list):
                recs = [r for i in items if (r := _valid(i)) is not None]
                if recs:
                    out[str(project)] = recs
        return out

    def records(self, project: str) -> list[UsageRecord]:
        """The kept jobs of ``project``, oldest first; empty if none or the file is unreadable."""
        return self._load().get(project, [])

    def add(self, project: str, record: UsageRecord) -> None:
        """Append ``record`` to ``project`` and keep its last :data:`KEEP` jobs."""
        with self._locked():
            data = self._load()
            data[project] = [*data.get(project, []), record][-KEEP:]
            payload = json.dumps({p: [asdict(r) for r in rs] for p, rs in data.items()})
            fd, tmp = tempfile.mkstemp(dir=self._dir, prefix=FILE_NAME + ".", suffix=".tmp")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(payload)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, self.path)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise

    def record_job(
        self, project: str, *, peak_bytes: int, cpu_seconds: float, duration_s: float
    ) -> None:
        self.add(project, UsageRecord(peak_bytes, cpu_seconds, duration_s, time.time()))


def expected_peak(records: list[UsageRecord], quantile: float = 0.8) -> int | None:
    """The memory in bytes a new job of the project should be expected to peak at.

    The ``quantile`` (default the 80th percentile, nearest rank) of the peaks of ``records``, or
    ``None`` when there are fewer than :data:`MIN_JOBS` jobs.
    """
    if len(records) < MIN_JOBS:
        return None
    peaks = sorted(r.peak_bytes for r in records)
    return peaks[max(0, math.ceil(quantile * len(peaks)) - 1)]
