"""SLOTS-TYPICAL: jobs count at their typical memory plus two bursts (:func:`torca.host.slots.fit`).

The measurements behind these tests (memory per job, PSS) are in ticket 3187: worker A (125 GB)
with 7 jobs had 1.3 GB per job at the median, 4.6 at p80, 5.8 at p95; the "web" project peaks at
6.8 GB at the median and up to 12 GB, "api" at 3.2 and up to 4.3 GB. Worker B (40 GB) once ran out
of memory with 15 jobs.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

import pytest

from torca.host.slots import GIB, TORCA_PROCESS_BYTES, Inputs, Running, Slots, fit
from torca.host.usage import KEEP, UsageRecord, expected_peak, expected_typical

GB = GIB
T_GB = TORCA_PROCESS_BYTES / GB


# --------------------------------------------------------------------------------- worker B


def worker_b(now_gb: list[float], *, min_free_gb: float = 6.0, starting: int = 0) -> int:
    """Worker B: 40 GB, 35.5 available when idle, 24 CPUs, limit 16; "web" jobs of typical 2.9
    and peak 7.4 GB. ``now_gb`` is the present use of each running job; it and each job's torca
    process are gone from available memory."""
    used = sum(n + T_GB for n in now_gb)
    available = max(0.0, 35.5 - used)
    inputs = Inputs(
        40 * GB,
        int(available * GB),
        24,
        running=[Running("web", int(n * GB)) for n in now_gb],
        peaks={"web": int(7.4 * GB)},
        typicals={"web": int(2.9 * GB)},
        starting=starting,
    )
    return fit(inputs, limit=16, min_free_bytes=int(min_free_gb * GB))


def test_worker_b_idle_and_filling_up() -> None:
    # Idle: 35.5 - 6 = 29.5 spare; a new job 2.9 + 0.29 = 3.19 GB, its burst 4.5 GB.
    # (29.5 - 2 * 4.5) / 3.19 = 6.4: 6 (before SLOTS-TYPICAL: 29.5 / 7.69 = 3).
    assert worker_b([]) == 6
    # Filling up job by job, the jobs at their typical use or below: still 6 each time.
    for now in (2.9, 1.0, 0.2):
        for running in range(7):
            n = worker_b([now] * running)
            assert 5 <= n <= 9, (now, running, n)
    # With min_free_ram_gb = 14: (21.5 - 9) / 3.19 = 3.9: 3, lower.
    assert worker_b([], min_free_gb=14) == 3
    assert worker_b([2.9] * 2, min_free_gb=14) == 3
    # Starting runs count as new ones: the same number.
    assert worker_b([], starting=4) == 6


def test_worker_b_never_allows_15_jobs() -> None:
    """Whatever its running jobs use now (below, at or above their peak), the number never lets a
    15th job start, and never offers more than idle."""
    rng = random.Random(3187)  # noqa: S311
    for _ in range(20_000):
        running = rng.randrange(0, 15)
        now = [rng.choice([rng.uniform(0.0, 12.0), 2.9, 0.2]) for _ in range(running)]
        n = worker_b(now, min_free_gb=rng.choice([0.0, 2.0, 6.0, 14.0]), starting=0)
        assert n < 15
        assert n <= max(running, 9)
        assert worker_b(now) <= max(running, 6)


# ------------------------------------------------------------------------------- simulation


@dataclass
class Job:
    project: str
    start: float
    folder_at: float
    """Until then it is starting: Prefect has it, there is no job folder yet."""
    end: float
    base_gb: float
    bursts: list[tuple[float, float, float]]
    """(from, to, memory of the tree in GB) of each short peak."""
    samples: list[float] = field(default_factory=list)

    def mem_gb(self, t: float) -> float:
        if t < self.folder_at:
            return 0.0
        return max([self.base_gb, *(m for a, b, m in self.bursts if a <= t < b)])


PROJECTS = {
    # Memory between peaks (lognormal: median, sigma), a peak (triangular: low, high, mode), and
    # a rare heavy peak (5 %, uniform: low, high). Tuned so that the recorded peaks and the memory
    # per job at a random moment come close to the measurements (docstring), see test_model.
    "web": ((1.3, 0.8), (3.0, 8.0, 5.0), (8.0, 12.0)),
    "api": ((0.6, 0.8), (1.5, 3.6, 2.8), (3.6, 4.3)),
}


def new_job(rng: random.Random, t: float, burst_scale: float) -> Job:
    project = rng.choice(list(PROJECTS))
    (median, sigma), (low, high, mode), (rare_low, rare_high) = PROJECTS[project]
    duration = rng.uniform(10, 60) * 60
    base = min(5.0, max(0.1, rng.lognormvariate(0, sigma) * median))
    bursts = []
    at = t + rng.uniform(1, 8) * 60
    while at < t + duration:
        length = rng.uniform(20, 90) * burst_scale
        if rng.random() < 0.05:
            height = rng.uniform(rare_low, rare_high)
        else:
            height = rng.triangular(low, high, mode)
        bursts.append((at, at + length, max(base, height)))
        at += length + rng.uniform(3, 15) * 60
    return Job(project, t, t + 15.0, t + duration, base, bursts)


def test_model() -> None:
    """The simulated jobs come close to the measurements: "web" peaks at 6.8 GB at the median, 7.4
    to 8.4 at p80, at most 12; "api" at 3.2, 3.3 and 4.3; a job uses 1.3 GB at the median (worker
    A; B: 0.2) and 5.8 at p95 at a random moment."""
    rng = random.Random(1)  # noqa: S311
    peaks: dict[str, list[float]] = {"web": [], "api": []}
    avgs: list[float] = []
    moments: list[float] = []
    for _ in range(400):
        job = new_job(rng, 0.0, 1.0)
        samples = [job.mem_gb(t) for t in range(15, int(job.end), 5)]
        peaks[job.project].append(max(samples))
        if job.project == "web":
            avgs.append(sum(samples) / len(samples))
        moments += samples

    def q(values: list[float], p: float) -> float:
        return sorted(values)[int(p * len(values))]

    assert 6.0 <= q(peaks["web"], 0.5) <= 7.5
    assert 7.0 <= q(peaks["web"], 0.8) <= 8.5
    assert max(peaks["web"]) <= 12.0
    assert 2.8 <= q(peaks["api"], 0.5) <= 3.6
    assert max(peaks["api"]) <= 5.0  # 4.3 among the last 20; this is 400 jobs
    assert 2.5 <= q(avgs, 0.8) <= 3.5  # worker B's "web" jobs: typical 2.9
    assert 0.2 <= q(moments, 0.5) <= 1.3
    assert 4.0 <= q(moments, 0.95) <= 6.0


def past_jobs(
    rng: random.Random, burst_scale: float, averages: bool
) -> dict[str, list[UsageRecord]]:
    """:data:`KEEP` finished jobs per project, as the meter records them (with or without their
    average, as before SLOTS-TYPICAL)."""
    history: dict[str, list[UsageRecord]] = {}
    while any(len(history.get(p, [])) < KEEP for p in PROJECTS):
        job = new_job(rng, 0.0, burst_scale)
        samples = [job.mem_gb(t) for t in range(15, int(job.end), 5)] or [job.base_gb]
        avg = int(sum(samples) / len(samples) * GB) if averages else None
        rec = UsageRecord(int(max(samples) * GB), 1.0, job.end, 0.0, avg)
        history[job.project] = [*history.get(job.project, []), rec][-KEEP:]
    return history


def simulate(
    *,
    hours: float,
    burst_scale: float,
    seed: int,
    total_gb: float,
    other_gb: float,
    min_free_gb: float,
    limit: int,
    cpus: int,
    history: str = "new",
) -> tuple[float, int, float]:
    """Jobs start whenever the rule offers a slot (an endless queue), as the worker child takes
    them: at each poll (10 s) ``number - held`` new runs. The meter samples every 5 s. Returns
    the lowest free memory in GB, the most jobs at once and the mean jobs at once."""
    rng = random.Random(seed)  # noqa: S311
    if history == "none":
        records: dict[str, list[UsageRecord]] = {}
    else:
        records = past_jobs(rng, burst_scale, averages=history == "new")
    jobs: list[Job] = []
    last: dict[int, float] = {}  # the present use the meter wrote last, per job
    step, poll = 5.0, 10.0

    def read(held: int) -> Inputs:
        running = [j for j in jobs if j.folder_at <= t]
        used = other_gb + sum(last.get(id(j), 0.0) + T_GB for j in jobs)
        return Inputs(
            int(total_gb * GB),
            int(max(0.0, total_gb - used) * GB),
            cpus,
            running=[Running(j.project, int(last.get(id(j), 0.0) * GB)) for j in running],
            peaks={p: expected_peak(r) for p, r in records.items()},
            typicals={p: expected_typical(r) for p, r in records.items()},
            starting=max(0, held - len(running)),
        )

    slots = Slots(limit, min_free_gb, read)
    lowest, most, job_steps, steps = total_gb, 0, 0, 0
    t = 0.0
    while t < hours * 3600:
        for j in [j for j in jobs if j.end <= t]:
            jobs.remove(j)
            last.pop(id(j), None)
            if j.samples:
                rec = UsageRecord(
                    int(max(j.samples) * GB),
                    1.0,
                    j.end - j.start,
                    t,
                    int(sum(j.samples) / len(j.samples) * GB),
                )
                records[j.project] = [*records.get(j.project, []), rec][-KEEP:]
        if t % poll == 0:
            free = max(0, slots.update(t, held=len(jobs)) - len(jobs))
            jobs += [new_job(rng, t, burst_scale) for _ in range(free)]
        for j in jobs:
            if t >= j.folder_at:
                last[id(j)] = j.mem_gb(t)
                j.samples.append(last[id(j)])
        used = other_gb + sum(j.mem_gb(t) + T_GB for j in jobs)
        lowest = min(lowest, total_gb - used)
        most = max(most, len(jobs))
        job_steps += len(jobs)
        steps += 1
        t += step
    return lowest, most, job_steps / steps


WORKERS = {
    "B": {"total_gb": 40.0, "other_gb": 4.5, "min_free_gb": 6.0, "limit": 16, "cpus": 24},
    "A": {"total_gb": 125.0, "other_gb": 8.0, "min_free_gb": 8.0, "limit": 24, "cpus": 32},
}


@pytest.mark.parametrize("worker", sorted(WORKERS))
@pytest.mark.parametrize("burst_scale", [1.0, 2.0], ids=["short-peaks", "peaks-twice-as-long"])
def test_simulated_hours_never_run_out_of_memory(worker: str, burst_scale: float) -> None:
    lowest, most, mean = simulate(
        hours=24,
        burst_scale=burst_scale,
        seed=3187,
        **WORKERS[worker],  # type: ignore[arg-type]
    )
    print(
        f"worker {worker}, bursts x{burst_scale}: lowest free {lowest:.1f} GB, "
        f"at most {most} jobs, {mean:.1f} on average"
    )
    assert lowest > 0
    if worker == "B":
        assert most < 15
