"""What a job really used: peak memory and CPU of its process tree, kept per project.

:class:`UsageMeter` is a daemon thread that samples the process tree of a job every few seconds:
every descendant of a root pid (the job core passes its own process, so the agent, the verify
commands and all they start are covered, but never the process of another job, even one that shares
the worker's process group), plus the members of the process groups the job recorded (so an agent
process that moved to another parent still counts). The measuring process itself is never counted.
It keeps the peak of the summed memory, its average over the job (weighted by time, so samples
that are not evenly spaced still count for the time they stand for) and the CPU seconds used. A
failed sample is skipped and never disturbs the job.

Memory: on Linux the proportional set size (PSS, ``/proc/<pid>/smaps_rollup``) is summed, so shared
pages count once across the tree; where that cannot be read, the resident set (RSS) is used. The
kernel walks every page of a process to answer that (about 50 ms of CPU per GiB), so
:class:`TreeSampler` reads the cheap RSS at every sample and the PSS only when the tree may have
reached a new peak: measuring must not load the machine it measures. On
macOS there is no PSS: the RSS from ``ps`` is summed, which counts shared pages once per process
and so may over-state the tree a little.

:class:`UsageStore` is a small JSON file in the worker's state directory with the last
:data:`KEEP` jobs per project. It is written atomically (temp file and rename) under an exclusive
file lock, so jobs that end at once lose no entry; an unreadable file counts as empty.
:func:`expected_peak` turns the records of a project into the memory a new job should be expected
to peak at, :func:`expected_typical` into what it should be expected to use most of the time.
While a job runs, its meter also writes what the tree uses now to :data:`NOW_FILE` in the job
folder (:func:`write_now`, :func:`read_now`), so that SLOTS-AUTO (:mod:`torca.host.slots`) counts
a running job with what it really uses.

Records written before SLOTS-TYPICAL have no ``avg_bytes``; they load with ``None``. A record
without an average is written without the key, and the key is only added: an older torca reads the
new file (it ignores the key) and keeps working, but drops the averages when it adds a record.

SLOTS-REPO-HISTORY adds ``repo`` the same way: the repository of the job (:func:`repo_key` of its
clone URL), ``None`` in older records and written without the key then. :func:`expected` gives a
project with fewer than :data:`MIN_JOBS` records of its own the numbers of all records of its
repository. An older torca reads the new file and drops the key when it adds a record; the records
of a project without a ``repo`` then count for the repository the project is known to use.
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
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

from torca.host.process import _members, _Proc, _proc_table

__all__ = [
    "DEFAULT_INTERVAL_S",
    "EXACT_EVERY_S",
    "EXACT_GROWTH",
    "JOIN_TIMEOUT_S",
    "KEEP",
    "MIN_JOBS",
    "NOW_FILE",
    "NOW_MAX_AGE_S",
    "PS_TIMEOUT_S",
    "TreeSampler",
    "UsageMeter",
    "UsageRecord",
    "UsageStore",
    "expected",
    "expected_peak",
    "expected_typical",
    "project_repos",
    "read_now",
    "repo_key",
    "tree_pids",
    "write_now",
]

log = logging.getLogger(__name__)

DEFAULT_INTERVAL_S = 5.0
#: The PSS is read again once the RSS of the tree is this much above what it was at the last read.
EXACT_GROWTH = 1.1
#: And after this long, if the RSS says that the tree may be above its highest PSS so far (other
#: processes, which share less).
EXACT_EVERY_S = 120.0
#: Jobs kept per project.
KEEP = 20
#: Fewest jobs needed for an expected value.
MIN_JOBS = 3
#: Longest wait for the sampling thread in :meth:`UsageMeter.stop`.
JOIN_TIMEOUT_S = 2.0
#: Longest run of one ``ps`` call (macOS).
PS_TIMEOUT_S = 2.0
FILE_NAME = "usage.json"
#: The file in a job folder with the memory its tree uses now, in bytes (one integer).
NOW_FILE = "mem_now"
#: A present use older than this is unknown: the meter writes it every few seconds.
NOW_MAX_AGE_S = 60.0
_CLK_TCK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


@dataclass(frozen=True)
class UsageRecord:
    """One finished job."""

    peak_bytes: int
    cpu_seconds: float
    duration_s: float
    ended_at: float  # unix time
    avg_bytes: int | None = None
    """The time-weighted average memory of the job; ``None`` in records before SLOTS-TYPICAL."""
    repo: str | None = None
    """The repository of the job (:func:`repo_key`); ``None`` in records before
    SLOTS-REPO-HISTORY."""

    def to_json(self) -> dict[str, float | int | str]:
        data = asdict(self)
        for key in ("avg_bytes", "repo"):
            if data[key] is None:
                del data[key]
        return data


def repo_key(url: object) -> str | None:
    """The repository of a clone URL, so that two spellings of one URL match: without trailing
    ``/`` and ``.git``. ``None`` for anything that is not a non-empty string."""
    if not isinstance(url, str):
        return None
    key = url.strip().rstrip("/")
    key = key.removesuffix(".git").rstrip("/")
    return key or None


# ------------------------------------------------------------------------------------- sampling


def _read_pss(pid: int) -> int | None:
    """The proportional set size in bytes, or None. Expensive: see the module docstring."""
    try:
        with open(f"/proc/{pid}/smaps_rollup", "rb") as f:
            for line in f:
                if line.startswith(b"Pss:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def _read_linux(pid: int) -> tuple[int, float] | None:
    """(resident bytes, cpu seconds) of one process, or None if it is gone or unreadable."""
    try:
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
        timeout=PS_TIMEOUT_S,
    ).stdout
    result: dict[int, tuple[int, float]] = {}
    for line in out.splitlines():
        parts = line.split()
        try:
            result[int(parts[0])] = (int(parts[1]) * 1024, _parse_cputime(parts[2]))
        except (IndexError, ValueError):
            continue
    return result


def _descendants(root: int, table: Mapping[int, _Proc]) -> set[int]:
    """``root`` and all its live descendants, without this process, init and zombies."""
    children: dict[int, list[int]] = {}
    for p in table.values():
        children.setdefault(p.ppid, []).append(p.pid)
    found: set[int] = set()
    seen: set[int] = set()
    stack = [root]
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        stack.extend(children.get(pid, ()))
        proc = table.get(pid)
        if proc is not None and not proc.zombie and pid > 1 and pid != os.getpid():
            found.add(pid)
    return found


def tree_pids(root: int, groups: Iterable[int] = ()) -> set[int]:
    """The pids a job's sample covers: ``root`` and its descendants, and the members of ``groups``
    with their descendants. The worker's own process group and groups ``<= 1`` are ignored."""
    table = _proc_table(timeout=PS_TIMEOUT_S)
    pids = _descendants(root, table)
    own = os.getpgrp()
    for pgid in groups:
        if pgid > 1 and pgid != own:
            pids.update(_members(pgid, table))
    return pids


class TreeSampler:
    """Samples the tree of a job (see :func:`tree_pids`), cheaply.

    Call it with the root pid: it returns the memory in bytes summed over the live processes and,
    per pid, the CPU seconds used so far. A process that vanishes is just not counted.

    On Linux every sample reads the RSS, which costs almost nothing but counts shared pages once
    per process. The PSS is read at the first sample, when the RSS is above :data:`EXACT_GROWTH`
    times its value at the last such read, and at most every :data:`EXACT_EVERY_S` while the RSS is
    above the highest PSS so far. In between, the memory is the RSS scaled by the ratio PSS/RSS of
    the last read: an estimate, at most :data:`EXACT_GROWTH` times the PSS found then.
    """

    def __init__(
        self,
        groups: Callable[[], Iterable[int]] | None = None,
        *,
        read: Callable[[int], tuple[int, float] | None] = _read_linux,
        read_pss: Callable[[int], int | None] = _read_pss,
        pids: Callable[[int, Iterable[int]], Iterable[int]] = tree_pids,
        linux: bool | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._groups = groups
        self._read = read
        self._read_pss = read_pss
        self._pids = pids
        self._linux = os.path.exists("/proc/self/stat") if linux is None else linux
        self._clock = clock
        self._exact_rss = 0
        """The RSS at the last read of the PSS, and when that was."""
        self._exact_at = 0.0
        self._ratio = 1.0
        self._peak_pss = 0

    def __call__(self, root: int) -> tuple[int, dict[int, float]]:
        pids = sorted(self._pids(root, self._groups() if self._groups is not None else ()))
        if not self._linux:  # pragma: no cover - macOS
            got = _read_ps(pids)
            return sum(m for m, _ in got.values()), {p: c for p, (_, c) in got.items()}
        got = {p: r for p in pids if (r := self._read(p)) is not None}
        rss = sum(m for m, _ in got.values())
        now = self._clock()
        if rss > self._exact_rss * EXACT_GROWTH or (
            rss > self._peak_pss and now - self._exact_at >= EXACT_EVERY_S
        ):
            pss = 0
            for pid, (mem, _) in got.items():
                exact = self._read_pss(pid)
                pss += mem if exact is None else exact
            self._exact_rss, self._exact_at, self._ratio = rss, now, min(1.0, pss / rss)
            self._peak_pss = max(self._peak_pss, pss)
        return int(rss * self._ratio), {p: c for p, (_, c) in got.items()}


class UsageMeter:
    """A daemon thread that tracks the peak memory and CPU of the tree of pid ``root``.

    ``sampler(root)`` takes one sample; the default is a :class:`TreeSampler` with the groups
    that ``groups()`` returns at that moment. CPU is summed over every pid ever seen (each at
    its highest value), so a process that ended between two samples still counts what it was seen
    to use.
    Call :meth:`start` once and :meth:`stop` always.
    """

    def __init__(
        self,
        root: int,
        interval_s: float = DEFAULT_INTERVAL_S,
        sampler: Callable[[int], tuple[int, Mapping[int, float]]] | None = None,
        groups: Callable[[], Iterable[int]] | None = None,
        join_timeout_s: float = JOIN_TIMEOUT_S,
        on_sample: Callable[[int], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._root = root
        self._clock = clock
        self._on_sample = on_sample
        """Called with the memory of each successful sample (outside the lock); may raise."""
        self._join_timeout = join_timeout_s
        self._interval = interval_s
        self._sampler = sampler or TreeSampler(groups)
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._peak = 0
        self._samples = 0
        self._first_t = 0.0
        self._last_t = 0.0
        self._last_mem = 0
        self._area = 0.0
        """Memory times seconds between the first and the last sample (trapezoids)."""
        self._cpu: dict[int, float] = {}
        self._thread = threading.Thread(target=self._run, name="usage-meter", daemon=True)

    @property
    def peak_bytes(self) -> int:
        with self._lock:
            return self._peak

    @property
    def avg_bytes(self) -> int | None:
        """The average memory over the time between the first and the last sample, each stretch
        between two samples weighted by its length; ``None`` before the first sample, the one
        sample's memory while no time has passed."""
        with self._lock:
            if self._samples == 0:
                return None
            span = self._last_t - self._first_t
            return self._last_mem if span <= 0 else int(self._area / span)

    @property
    def samples(self) -> int:
        """How many samples succeeded so far."""
        with self._lock:
            return self._samples

    @property
    def cpu_seconds(self) -> float:
        with self._lock:
            return sum(self._cpu.values())

    def sample_once(self) -> None:
        try:
            mem, cpu = self._sampler(self._root)
        except Exception:
            log.debug("usage sample failed", exc_info=True)
            return
        t = self._clock()
        with self._lock:
            if self._samples == 0:
                self._first_t = t
            elif t > self._last_t:
                self._area += (self._last_mem + mem) / 2 * (t - self._last_t)
            self._last_t, self._last_mem = max(t, self._last_t), mem
            self._samples += 1
            self._peak = max(self._peak, mem)
            for pid, secs in cpu.items():
                self._cpu[pid] = max(self._cpu.get(pid, 0.0), secs)
        if self._on_sample is not None:
            try:
                self._on_sample(mem)
            except Exception:
                log.debug("usage sample callback failed", exc_info=True)

    def _run(self) -> None:
        while True:
            self.sample_once()
            if self._stop.wait(self._interval):
                return

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> tuple[int, float]:
        """End the sampling and return ``(peak_bytes, cpu_seconds)``; never raises.

        The thread is joined for at most ``join_timeout_s``. When it has ended, one last sample is
        taken, so a tree that grew since the last tick still counts; when it is still busy (a slow
        sample) it is left to end on its own and no last sample is taken, so stopping never waits
        for more than about ``join_timeout_s``.
        """
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(self._join_timeout)
        if not self._thread.is_alive():
            self.sample_once()
        else:
            log.debug("usage meter still busy after %.1f s; no last sample", self._join_timeout)
        return self.peak_bytes, self.cpu_seconds


def write_now(job_dir: Path, mem_bytes: int) -> None:
    """Write ``mem_bytes`` to :data:`NOW_FILE` in ``job_dir`` (atomically)."""
    tmp = Path(job_dir) / f".{NOW_FILE}.{os.getpid()}"
    tmp.write_text(str(int(mem_bytes)), encoding="ascii")
    os.replace(tmp, Path(job_dir) / NOW_FILE)


def read_now(job_dir: Path, now: float | None = None) -> int | None:
    """The memory a running job uses now, from :data:`NOW_FILE`; ``None`` when it is missing,
    unreadable or older than :data:`NOW_MAX_AGE_S`."""
    path = Path(job_dir) / NOW_FILE
    try:
        age = (time.time() if now is None else now) - path.stat().st_mtime
        value = int(path.read_text(encoding="ascii").strip())
    except (OSError, ValueError):
        return None
    return value if value >= 0 and age <= NOW_MAX_AGE_S else None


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
            avg_bytes=None if raw.get("avg_bytes") is None else int(raw["avg_bytes"]),
            repo=repo_key(raw.get("repo")),
        )
    except (KeyError, TypeError, ValueError, OverflowError):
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

    def all(self) -> dict[str, list[UsageRecord]]:
        """The kept jobs of every project; empty if the file is missing or unreadable."""
        return self._load()

    def records(self, project: str) -> list[UsageRecord]:
        """The kept jobs of ``project``, oldest first; empty if none or the file is unreadable."""
        return self._load().get(project, [])

    def add(self, project: str, record: UsageRecord) -> None:
        """Append ``record`` to ``project`` and keep its last :data:`KEEP` jobs."""
        with self._locked():
            data = self._load()
            data[project] = [*data.get(project, []), record][-KEEP:]
            payload = json.dumps({p: [r.to_json() for r in rs] for p, rs in data.items()})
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
        self,
        project: str,
        *,
        peak_bytes: int,
        cpu_seconds: float,
        duration_s: float,
        avg_bytes: int | None = None,
        repo: str | None = None,
    ) -> None:
        record = UsageRecord(
            peak_bytes, cpu_seconds, duration_s, time.time(), avg_bytes, repo_key(repo)
        )
        self.add(project, record)


def expected_peak(records: list[UsageRecord], quantile: float = 0.8) -> int | None:
    """The memory in bytes a new job of the project should be expected to peak at.

    The ``quantile`` (default the 80th percentile, nearest rank) of the peaks of ``records``, or
    ``None`` when there are fewer than :data:`MIN_JOBS` jobs.
    """
    if len(records) < MIN_JOBS:
        return None
    return _quantile([r.peak_bytes for r in records], quantile)


def _quantile(values: list[int], quantile: float) -> int:
    """The ``quantile`` of ``values`` (not empty), nearest rank."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(quantile * len(ordered)) - 1)]


def expected_typical(records: list[UsageRecord], quantile: float = 0.8) -> int | None:
    """The memory in bytes a new job of the project should be expected to use most of the time.

    The ``quantile`` (default the 80th percentile, nearest rank) of the averages of ``records``,
    never above :func:`expected_peak`. While fewer than :data:`MIN_JOBS` records have an average
    (records before SLOTS-TYPICAL have none), half of :func:`expected_peak`. ``None`` without
    either: SLOTS-AUTO then counts the job with its whole default peak
    (:data:`torca.host.slots.DEFAULT_JOB_BYTES`), because nothing is known of its bursts.
    """
    peak = expected_peak(records, quantile)
    avgs = [r.avg_bytes for r in records if r.avg_bytes is not None]
    if len(avgs) < MIN_JOBS:
        return None if peak is None else peak // 2
    typical = _quantile(avgs, quantile)
    return typical if peak is None else min(typical, peak)


def project_repos(
    records: Mapping[str, list[UsageRecord]], known: Mapping[str, str | None] | None = None
) -> dict[str, str]:
    """The repository of each project: from ``known`` (the specs of running jobs) first, else from
    its newest record that has one. A project with neither has no entry: its repository is never
    guessed (not from its name either)."""
    repos: dict[str, str] = {}
    for project, recs in records.items():
        repo = next((r.repo for r in reversed(recs) if r.repo is not None), None)
        if repo is not None:
            repos[project] = repo
    for project, repo in (known or {}).items():
        if (key := repo_key(repo)) is not None:
            repos[project] = key
    return repos


def expected(
    project: str,
    records: Mapping[str, list[UsageRecord]],
    repos: Mapping[str, str],
) -> tuple[int | None, int | None]:
    """``(expected_peak, expected_typical)`` of a new job of ``project``.

    From its own records when it has :data:`MIN_JOBS` of them. Otherwise from the records of all
    projects of its repository (``repos``, from :func:`project_repos`; a record without ``repo``
    counts for the repository of its project), itself included, but never less than its own jobs
    used: one that is heavier than the rest of its repository counts as heavy. ``(None, None)``
    when these are too few as well, or its repository is unknown: SLOTS-AUTO then counts the
    default, as before.
    """
    own = records.get(project, [])
    if len(own) >= MIN_JOBS:
        return expected_peak(own), expected_typical(own)
    repo = repos.get(project)
    if repo is None:
        return expected_peak(own), expected_typical(own)
    pooled = [
        r
        for name, recs in records.items()
        for r in recs
        if (r.repo if r.repo is not None else repos.get(name)) == repo
    ]
    peak, typical = expected_peak(pooled), expected_typical(pooled)
    if peak is None or typical is None:
        return peak, typical
    # Never below what the project's own few jobs really used: the pool must not thin them out.
    peak = max([peak, *(r.peak_bytes for r in own)])
    typical = max([typical, *(r.avg_bytes for r in own if r.avg_bytes is not None)])
    return peak, min(typical, peak)
