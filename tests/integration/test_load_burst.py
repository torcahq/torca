"""A burst of 30 runs on two real workers holds together (LOAD-SHOW, docs/hosts.md).

Two Watchkeepers (``torca worker run``) on one machine, ``slots = "auto"``, the load gate on.
Neither measures the machine: each reads an injected load reading (``TORCA_TEST_LOAD_FILE``,
:data:`torca.host.load.TEST_READING_ENV`) that a thread of this test rewrites every 0.1 s from the
stand-in runs (``torca_it_flows:burst``) running on that host. Each run adds a fixed CPU share,
the way real jobs make a machine busy, so the test machine is never loaded.

1. **Heavy jobs.** On ``host-a`` each run adds 35 % CPU, so it is busy (above 70 %) with two
   runs and free again (below 50 %) with one; on ``host-b`` each run adds 8 %, so it is never
   busy and its effective slots (from the injected memory) bind. 30 runs arrive at once. No run
   is taken while its host is busy, no host runs more than its effective slots, every run
   completes and none is declined, retried or failed.
2. **Light jobs.** Both hosts stay free with plenty of memory: after the gradual start (a step of
   two at a time) each host runs as many runs at once as ``limit`` allows (one job per CPU
   bounds it too, as ``slots = "auto"`` always does). The first runs keep their slot until their
   host has been full once, so a slow machine starting processes late cannot hide the peak.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import threading
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pytest
from prefect.client.orchestration import PrefectClient
from prefect.exceptions import PrefectHTTPStatusError

from tests.integration.test_spread import (
    _accepting,
    _all_in,
    _start_keeper,
    _stop,
    configured,  # noqa: F401 - module fixture
)
from torca import prefect_io
from torca.contracts.hostreport import HostReport, host_variable_name
from torca.host.load import TEST_READING_ENV
from torca.host.slots import DEFAULT_JOB_BYTES, GIB, TORCA_PROCESS_BYTES
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = pytest.mark.timeout(900)

HERE = Path(__file__).resolve().parent
QUEUE = "general@fake"
HOSTS = ("host-a", "host-b")
BURST = 30
BUSY_ABOVE = 70.0
RESUME_BELOW = 50.0
STEP = 2
RAMP_MARGIN_S = 30.0

NEW_JOB_GB = (DEFAULT_JOB_BYTES + TORCA_PROCESS_BYTES) / GIB
"""What SLOTS-AUTO counts a new job with on a host without usage records."""

OK_STATES = {"Scheduled", "Late", "Submitting", "Pending", "Running", "Completed"}
"""Every state a run may pass: never declined, retried, failed or crashed."""


@dataclass(frozen=True)
class Model:
    """The injected load of one host: ``base + per_run * runs`` % CPU, fixed memory."""

    base: float
    per_run: float
    mem_free_gb: float
    mem_total_gb: float = 64.0

    def cpu(self, runs: int) -> float:
        return min(100.0, self.base + self.per_run * runs)

    def reading(self, runs: int) -> dict[str, float]:
        used = 100.0 * (1 - self.mem_free_gb / self.mem_total_gb)
        return {
            "cpu_pct": self.cpu(runs),
            "mem_pct": round(used, 1),
            "mem_free_gb": self.mem_free_gb,
            "mem_total_gb": self.mem_total_gb,
        }

    def slots(self, limit: int) -> int:
        """The effective slots SLOTS-AUTO works out from this memory (no usage records)."""
        by_memory = int(self.mem_free_gb // NEW_JOB_GB)
        return max(1, min(limit, by_memory, os.cpu_count() or 1))


def _host_env(
    root: Path, server: PrefectServer, host: str, *, limit: int, settle_s: int
) -> dict[str, str]:
    root.mkdir()
    config = root / "config"
    config.mkdir()
    (config / "host.toml").write_text(
        f'name = "{host}"\n'
        f'scratch = "{root / "scratch"}"\n'
        f"limit = {limit}\n"
        'slots = "auto"\n'
        'routes = "auto"\n'
        "[bridge]\n"
        f'api_url = "{server.api_url}"\n'
        "[guards]\n"
        "min_free_disk_gb = 0\n"
        "min_free_ram_gb = 0\n"
        'max_load_per_cpu = "off"\n'
        f"busy_above_pct = {BUSY_ABOVE}\n"
        f"resume_below_pct = {RESUME_BELOW}\n"
        f"start_step = {STEP}\n"
        f"start_settle_s = {settle_s}\n"
    )
    (config / "torca.toml").write_text('[runners.fake]\ntype = "fake"\n')
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PREFECT_", "TORCA_"))}
    (root / "home").mkdir()
    env.update(
        {
            "TORCA_CONFIG_DIR": str(config),
            "TORCA_DATA_DIR": str(root / "data"),
            "XDG_STATE_HOME": str(root / "xdg-state"),
            "HOME": str(root / "home"),
            "PYTHONPATH": str(HERE),
            "TORCA_IT_HOST": host,
            TEST_READING_ENV: str(root / "load.json"),
        }
    )
    return env


class Injector:
    """Rewrites each host's load file from the runs holding a marker there, every 0.1 s."""

    def __init__(self, marks: Path, files: Mapping[str, Path], models: Mapping[str, Model]):
        self.marks, self.files, self.models = marks, files, models
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self.write()

    def runs(self, host: str) -> int:
        with contextlib.suppress(FileNotFoundError):
            return sum(1 for _ in (self.marks / "running" / host).iterdir())
        return 0

    def write(self) -> None:
        for host, path in self.files.items():
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.models[host].reading(self.runs(host))))
            tmp.replace(path)

    def _loop(self) -> None:
        while not self._stop.wait(0.1):
            self.write()

    def __enter__(self) -> Injector:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join()


async def _deployment(server: PrefectServer) -> uuid.UUID:
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.exceptions import ObjectAlreadyExists

    async with server.client() as client:
        with contextlib.suppress(ObjectAlreadyExists):
            await client.create_work_pool(WorkPoolCreate(name=prefect_io.POOL, type="process"))
        for runner in ("fake", "claude", "codex"):
            with contextlib.suppress(ObjectAlreadyExists):
                await client.create_work_queue(
                    name=prefect_io.queue_for("general", runner),
                    work_pool_name=prefect_io.POOL,
                    description=prefect_io.route_description([]),
                )
        flow_id = await client.create_flow_from_name("torca-it-burst")
        return await client.create_deployment(
            flow_id=flow_id,
            name="burst",
            entrypoint="torca_it_flows:burst",
            work_pool_name=prefect_io.POOL,
            work_queue_name=QUEUE,
            pull_steps=[],
        )


async def _submit(
    server: PrefectServer, deployment: uuid.UUID, n: int, marks: Path, seconds: float, fill: int
) -> list[str]:
    async with server.client() as client:
        # One after another: the test server's SQLite answers 503 to many writes at once.
        return [
            await _create(
                client,
                deployment,
                {"marks": str(marks), "seconds": seconds, "fill": fill},
                key=f"{marks}:{i}",
            )
            for i in range(n)
        ]


async def _create(
    client: PrefectClient, deployment: uuid.UUID, parameters: dict[str, object], *, key: str
) -> str:
    """Create one run. A busy test server may answer 503 (seen in CI); the idempotency key makes
    asking again safe, also when the run was created and only the answer was lost."""
    for attempt in range(5):
        try:
            run = await client.create_flow_run_from_deployment(
                deployment, parameters=parameters, tags=["torca"], idempotency_key=key
            )
            return str(run.id)
        except PrefectHTTPStatusError as error:
            if error.response.status_code != 503 or attempt == 4:
                raise
            await asyncio.sleep(2)
    raise AssertionError("unreachable")


async def _histories(server: PrefectServer, ids: list[str]) -> dict[str, list[tuple[str, float]]]:
    """``(state name, unix time)`` of every state of each run, oldest first."""
    async with server.client() as client:
        found = [await client.read_flow_run_states(uuid.UUID(i)) for i in ids]
    out: dict[str, list[tuple[str, float]]] = {}
    for run_id, states in zip(ids, found, strict=True):
        stamps = [(s.name or s.type.value, _ts(s.timestamp)) for s in states]
        out[run_id] = sorted(stamps, key=lambda x: x[1])
    return out


def _ts(value: datetime | None) -> float:
    return value.timestamp() if value is not None else 0.0


@dataclass(frozen=True)
class Run:
    run_id: str
    host: str
    taken: float
    """When the worker took it (its Pending state)."""
    start: float
    end: float


def _runs(marks: Path, histories: Mapping[str, list[tuple[str, float]]]) -> list[Run]:
    runs = []
    for run_id, states in histories.items():
        done = json.loads((marks / "done" / f"{run_id}.json").read_text())
        taken = next(t for name, t in states if name == "Pending")
        runs.append(Run(run_id, done["host"], taken, done["start"], done["end"]))
    return runs


def _running_at(runs: list[Run], host: str, t: float) -> int:
    return sum(1 for r in runs if r.host == host and r.start <= t < r.end)


def _peak(runs: list[Run], host: str) -> int:
    return max((_running_at(runs, host, r.start) for r in runs if r.host == host), default=0)


def _report(host: str) -> HostReport | None:
    value = prefect_io.read_variable(host_variable_name(host))
    return None if value is None else HostReport.model_validate(value)


def _burst(
    server: PrefectServer,
    tmp_path: Path,
    models: Mapping[str, Model],
    *,
    limit: int,
    settle_s: int,
    seconds: float,
    fill: int = 0,
) -> list[Run]:
    """Two workers, :data:`BURST` runs at once; returns the runs once all completed, after
    checking that none was declined, retried or failed. ``fill``: see ``torca_it_flows.burst``."""
    deployment = asyncio.run(_deployment(server))
    envs = {h: _host_env(tmp_path / h, server, h, limit=limit, settle_s=settle_s) for h in HOSTS}
    files = {h: Path(envs[h][TEST_READING_ENV]) for h in HOSTS}
    marks = tmp_path / "marks"
    marks.mkdir()
    logs = {h: server.home / f"{tmp_path.name}-{h}.log" for h in HOSTS}
    keepers = {}
    with Injector(marks, files, models):
        try:
            keepers = {h: _start_keeper(envs[h], logs[h]) for h in HOSTS}
            wait_until(
                lambda: all(_accepting(h) for h in HOSTS), timeout=120, interval=1, what="hosts"
            )
            ids = asyncio.run(_submit(server, deployment, BURST, marks, seconds, fill))
            wait_until(
                lambda: _all_in(server, ids, "COMPLETED"),
                timeout=600,
                interval=1,
                what="every run of the burst to complete",
            )
        finally:
            for keeper in keepers.values():
                _stop(keeper)
    histories = asyncio.run(_histories(server, ids))
    names = {name for states in histories.values() for name, _ in states}
    assert names <= OK_STATES, names
    for run_id, states in histories.items():
        assert sum(1 for name, _ in states if name == "Pending") == 1, (run_id, states)
    return _runs(marks, histories)


def test_a_burst_of_heavy_jobs_never_overloads_a_worker(
    configured: PrefectServer,  # noqa: F811 - the imported fixture
    tmp_path: Path,
) -> None:
    models = {
        # 10 % alone, 45 % with one run (free), 80 % with two (busy).
        "host-a": Model(base=10, per_run=35, mem_free_gb=NEW_JOB_GB * 5.5),
        # Never busy; its injected memory fits five new jobs.
        "host-b": Model(base=5, per_run=8, mem_free_gb=NEW_JOB_GB * 5.5),
    }
    limit = 8
    if models["host-a"].slots(limit) < 3:
        # With two effective slots host-a never exceeds two runs, gate or no gate: the burst
        # would pass without testing the load gate (one job per CPU, so fewer than 3 CPUs).
        pytest.skip(f"host-a needs at least 3 effective slots, has {models['host-a'].slots(limit)}")
    # settle_s is well above the time a slow CI runner needs to start a run (about 10 s seen): a
    # run that starts after its settling time is not in the reading yet and the gate takes another.
    runs = _burst(configured, tmp_path, models, limit=limit, settle_s=20, seconds=35)

    assert len(runs) == BURST
    for host, model in models.items():
        mine = [r for r in runs if r.host == host]
        effective = model.slots(limit)
        peak = _peak(runs, host)
        print(f"LOAD-SHOW heavy {host}: {len(mine)} runs, peak {peak}, effective {effective}")
        assert peak <= effective, (host, peak, effective)
        for run in mine:
            # The reading the worker saw when it took the run: the runs already going there.
            before = _running_at(runs, host, run.taken)
            assert model.cpu(before) <= BUSY_ABOVE, (host, run, before)
    # host-a did become busy (two runs at once), so the gate was put to the test.
    assert models["host-a"].cpu(_peak(runs, "host-a")) > BUSY_ABOVE
    assert {r.host for r in runs} == set(HOSTS)


def test_a_burst_of_light_jobs_fills_every_slot(
    configured: PrefectServer,  # noqa: F811 - the imported fixture
    tmp_path: Path,
) -> None:
    free = Model(base=5, per_run=0, mem_free_gb=200, mem_total_gb=256)
    models = dict.fromkeys(HOSTS, free)
    limit = 4
    settle_s = 5
    expected = free.slots(limit)
    # How long after its first run a host may take its last one: a settling time per step, plus a
    # margin for the runs both workers reach for (the copy that loses still settles) and a busy
    # machine. Measured on when the worker takes a run, not on when its process is up.
    ramp_s = math.ceil(expected / STEP) * settle_s + RAMP_MARGIN_S
    # The first runs on a host keep their slot until it has had `expected` runs at once: whether
    # the 4th run starts before the 1st one's 20 s are over depends on how fast the machine
    # starts processes and the API answers, not on what the worker takes (CI-FLAKY-APPLY).
    runs = _burst(
        configured, tmp_path, models, limit=limit, settle_s=settle_s, seconds=20, fill=expected
    )

    assert len(runs) == BURST
    for host in HOSTS:
        mine = sorted((r for r in runs if r.host == host), key=lambda r: r.taken)
        peak = _peak(runs, host)
        ramp = mine[expected - 1].taken - mine[0].taken if len(mine) >= expected else math.inf
        print(f"LOAD-SHOW light {host}: {len(mine)} runs, peak {peak} of {expected}, {ramp:.1f} s")
        full = (tmp_path / "marks" / "full" / host).exists()
        assert peak == expected, (host, peak, expected, f"host had {expected} at once: {full}")
        # The hold above must not hide a worker that fills its slots far too slowly.
        assert ramp <= ramp_s, (host, ramp, ramp_s, [r.taken for r in mine[:expected]])
        # Gradually: no more than a step of runs taken within one settling time.
        for i, run in enumerate(mine):
            window = [r for r in mine[i:] if r.taken < run.taken + settle_s - 1]
            assert len(window) <= STEP, (host, [r.taken for r in window])
    report = _report("host-a")
    assert report is not None
    assert report.busy is False
