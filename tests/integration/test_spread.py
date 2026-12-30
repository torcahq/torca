"""Two real Watchkeepers on one machine share a batch of waiting runs (SPREAD, docs/queues.md).

Each host runs ``torca worker run`` with its own config, state and scratch folder, both on the
route ``general`` with the runner ``fake``, eight slots each. The runs are a stand-in flow
(``torca_it_flows:spread``) in the queue ``general@fake`` that tags itself with its host, as the
job flow does, and waits for a gate file.

1. Eight runs arrive at once while both hosts are idle: both hosts get a share. Before SPREAD the
   first worker to poll took all eight.
2. Then ``host-b`` is killed (SIGKILL, so its host report still says ``accepting`` for a while)
   and six more runs arrive: ``host-a`` runs all of them to the end.

The load gate (LOAD-GATE) is off there (``busy_above_pct = "off"``), so a loaded test machine
does not change the shares. A second test makes ``host-b`` busy (a limit far below its memory
use): it still runs one job, as a worker with nothing to do, and every other run starts on
``host-a``, a step at a time, without a decline.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest
from prefect.client.orchestration import PrefectClient
from prefect.exceptions import PrefectHTTPStatusError
from torca_testing.prefect_harness import PrefectServer, scaled, wait_until

from torca import prefect_io
from torca.contracts.hostreport import HostReport, host_variable_name
from torca.contracts.pauses import PausesEnvelope

pytestmark = pytest.mark.timeout(600)

HERE = Path(__file__).resolve().parent
QUEUE = "general@fake"
SLOTS = 8
BATCH = 8
SECOND_BATCH = 6
HOSTS = ("host-a", "host-b")


@pytest.fixture(scope="module")
def configured(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[PrefectServer]:
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
    )
    try:
        yield prefect_server
    finally:
        prefect_io.reset()


def _torca() -> list[str]:
    exe = Path(sys.executable).with_name("torca")
    return [str(exe)] if exe.exists() else [sys.executable, "-m", "torca.cli.main"]


NO_GATE = 'busy_above_pct = "off"\n'


def _host_env(
    root: Path, server: PrefectServer, host: str, guards: str = NO_GATE
) -> dict[str, str]:
    """A private ``host.toml``/``torca.toml`` for ``host``; the environment of its Watchkeeper."""
    root.mkdir()
    config = root / "config"
    config.mkdir()
    (config / "host.toml").write_text(
        f'name = "{host}"\n'
        f'scratch = "{root / "scratch"}"\n'
        f"limit = {SLOTS}\n"
        'slots = "fixed"\n'
        'routes = "auto"\n'
        "[bridge]\n"
        f'api_url = "{server.api_url}"\n'
        "[guards]\n"
        "min_free_disk_gb = 0\n"
        "min_free_ram_gb = 0\n"
        'max_load_per_cpu = "off"\n' + guards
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
            # Reaches the flow-run processes through the worker child.
            "PYTHONPATH": str(HERE),
            "TORCA_IT_HOST": host,
        }
    )
    return env


async def _setup_queue_and_deployment(server: PrefectServer) -> uuid.UUID:
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.exceptions import ObjectAlreadyExists

    async with server.client() as client:
        with contextlib.suppress(ObjectAlreadyExists):
            await client.create_work_pool(WorkPoolCreate(name=prefect_io.POOL, type="process"))
        # A worker polls the queue of every runner it has (the built-in ones too), and Prefect
        # refuses a whole poll that names a missing queue.
        for runner in ("fake", "claude", "codex"):
            with contextlib.suppress(ObjectAlreadyExists):
                await client.create_work_queue(
                    name=prefect_io.queue_for("general", runner),
                    work_pool_name=prefect_io.POOL,
                    description=prefect_io.route_description([]),
                )
        flow_id = await client.create_flow_from_name("torca-it-spread")
        return await client.create_deployment(
            flow_id=flow_id,
            name="spread",
            entrypoint="torca_it_flows:spread",
            work_pool_name=prefect_io.POOL,
            work_queue_name=QUEUE,
            pull_steps=[],
        )


async def create_run(
    client: PrefectClient,
    deployment: uuid.UUID,
    parameters: dict[str, object],
    *,
    key: str,
    tags: tuple[str, ...] = (),
) -> str:
    """Create one run. A busy test server answers 503 (its SQLite, seen in CI); the idempotency
    key makes asking again safe, also when the run was created and only the answer was lost."""
    for attempt in range(5):
        try:
            run = await client.create_flow_run_from_deployment(
                deployment, parameters=parameters, tags=["torca", *tags], idempotency_key=key
            )
            return str(run.id)
        except PrefectHTTPStatusError as error:
            if error.response.status_code != 503 or attempt == 4:
                raise
            await asyncio.sleep(2 * random.uniform(0.5, 1))  # not all at once again  # noqa: S311
    raise AssertionError("unreachable")


async def _submit(
    server: PrefectServer,
    deployment: uuid.UUID,
    n: int,
    gate: Path,
    tags: tuple[str, ...] = (),
) -> list[str]:
    batch = uuid.uuid4()
    async with server.client() as client:
        # All at once: the test is about how two workers share a batch.
        return await asyncio.gather(
            *(
                create_run(client, deployment, {"gate": str(gate)}, key=f"{batch}:{i}", tags=tags)
                for i in range(n)
            )
        )


def _host_of(tags: list[str]) -> str | None:
    prefix = prefect_io.host_tag("")
    hosts = [t.removeprefix(prefix) for t in tags if t.startswith(prefix)]
    return hosts[0] if len(hosts) == 1 else None


async def _runs(server: PrefectServer, ids: list[str]) -> list[tuple[str, str | None]]:
    """``(state type, host)`` of each run."""
    async with server.client() as client:
        runs = await asyncio.gather(*(client.read_flow_run(uuid.UUID(i)) for i in ids))
    return [(r.state.type.value if r.state else "NONE", _host_of(r.tags)) for r in runs]


def _all_in(server: PrefectServer, ids: list[str], state: str) -> list[tuple[str, str | None]]:
    seen = asyncio.run(_runs(server, ids))
    done = all(s == state and h is not None for s, h in seen)
    return seen if done else _Waiting(seen)


class _Waiting(list[tuple[str, str | None]]):
    """A falsy result of :func:`_all_in` that still shows the runs in a timeout message."""

    def __bool__(self) -> bool:
        return False


def _accepting(host: str) -> bool:
    value = prefect_io.read_variable(host_variable_name(host))
    return value is not None and HostReport.model_validate(value).accepting


def _start_keeper(env: dict[str, str], log: Path) -> subprocess.Popen[bytes]:
    with log.open("ab") as out:
        return subprocess.Popen(  # noqa: S603 - our own CLI
            [*_torca(), "--verbose", "worker", "run"],
            env=env,
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )


def _stop(keeper: subprocess.Popen[bytes]) -> None:
    if keeper.poll() is None:
        keeper.send_signal(signal.SIGTERM)
        try:
            keeper.wait(timeout=60)
        except subprocess.TimeoutExpired:
            os.killpg(keeper.pid, signal.SIGKILL)
            keeper.wait()


def _kill_hard(keeper: subprocess.Popen[bytes], state_dir: Path) -> None:
    """SIGKILL the Watchkeeper and its worker child: nothing gets to say it stops."""
    child = json.loads((state_dir / "worker-child.json").read_text())["pgid"]
    for pgid in (keeper.pid, child):
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pgid, signal.SIGKILL)
    keeper.wait()


def test_batch_is_shared_and_survives_a_dead_worker(
    configured: PrefectServer, tmp_path: Path
) -> None:
    deployment = asyncio.run(_setup_queue_and_deployment(configured))
    envs = {host: _host_env(tmp_path / host, configured, host) for host in HOSTS}
    # In the server home, so that the logs of a failed test are kept.
    logs = {host: configured.home / f"spread-{host}.log" for host in HOSTS}
    keepers = {host: _start_keeper(envs[host], logs[host]) for host in HOSTS}
    gate = tmp_path / "gate"
    try:
        wait_until(
            lambda: all(_accepting(h) for h in HOSTS), timeout=120, interval=1, what="hosts up"
        )

        # 1. A batch arrives while both hosts are idle.
        first = asyncio.run(_submit(configured, deployment, BATCH, gate))
        seen = wait_until(
            lambda: _all_in(configured, first, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="the first batch to run",
        )
        shares = Counter(h for _, h in seen)
        print(f"SPREAD first batch: {dict(shares)}")
        assert set(shares) == set(HOSTS), shares
        assert min(shares.values()) >= BATCH // 2 - 1, shares

        gate.touch()
        wait_until(
            lambda: _all_in(configured, first, "COMPLETED"),
            timeout=60,
            what="the first batch to complete",
        )

        # 2. host-b dies without a word; its host report still looks fresh and accepting.
        _kill_hard(keepers["host-b"], tmp_path / "host-b" / "xdg-state" / "torca")
        assert _accepting("host-b")
        started = time.monotonic()
        second = asyncio.run(_submit(configured, deployment, SECOND_BATCH, gate))
        seen = wait_until(
            lambda: _all_in(configured, second, "COMPLETED"),
            timeout=180,
            interval=0.5,
            what="the second batch to complete on host-a",
        )
        took = time.monotonic() - started
        print(f"SPREAD second batch: {dict(Counter(h for _, h in seen))} in {took:.0f} s")
        assert {h for _, h in seen} == {"host-a"}
        # Two poll intervals of grace and one more poll, with room for a slow machine.
        assert took < scaled(60), took
    finally:
        for keeper in keepers.values():
            _stop(keeper)


ALLOWED_STATES = {"Scheduled", "Late", "Submitting", "Pending", "Running"}
"""What a run may have been through while it waits for a free machine: never declined, retried
or failed."""


async def _state_names(server: PrefectServer, ids: list[str]) -> set[str]:
    async with server.client() as client:
        histories = await asyncio.gather(*(client.read_flow_run_states(uuid.UUID(i)) for i in ids))
    return {s.name or s.type.value for states in histories for s in states}


def _busy(host: str) -> bool:
    value = prefect_io.read_variable(host_variable_name(host))
    return value is not None and HostReport.model_validate(value).busy is True


def test_a_busy_worker_leaves_the_runs_to_the_other(
    configured: PrefectServer, tmp_path: Path
) -> None:
    deployment = asyncio.run(_setup_queue_and_deployment(configured))
    guards = {
        # Memory use is always above 0.2 %: busy from the first measurement.
        "host-b": "busy_above_pct = 0.2\nresume_below_pct = 0.1\n",
        # CPU and memory never go above 100 %: never busy, but runs start a step at a time.
        "host-a": "busy_above_pct = 100\nresume_below_pct = 99\nstart_settle_s = 5\n",
    }
    envs = {h: _host_env(tmp_path / h, configured, h, guards[h]) for h in HOSTS}
    logs = {h: configured.home / f"load-gate-{h}.log" for h in HOSTS}
    keepers: dict[str, subprocess.Popen[bytes]] = {}
    gate = tmp_path / "gate"
    try:
        # host-b alone and busy, but idle: it still takes one run (one job always runs).
        keepers["host-b"] = _start_keeper(envs["host-b"], logs["host-b"])
        wait_until(
            lambda: _accepting("host-b") and _busy("host-b"),
            timeout=120,
            interval=1,
            what="host-b up and busy",
        )
        first = asyncio.run(_submit(configured, deployment, 1, gate))
        seen = wait_until(
            lambda: _all_in(configured, first, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="the busy idle host to take one run",
        )
        assert [h for _, h in seen] == ["host-b"]

        # host-a comes up; host-b, busy and running a job, takes nothing more.
        keepers["host-a"] = _start_keeper(envs["host-a"], logs["host-a"])
        wait_until(lambda: _accepting("host-a"), timeout=120, interval=1, what="host-a up")
        batch = asyncio.run(_submit(configured, deployment, BATCH, gate))
        seen = wait_until(
            lambda: _all_in(configured, batch, "RUNNING"),
            timeout=180,
            interval=0.5,
            what="the batch to run on host-a",
        )
        print(f"LOAD-GATE batch: {dict(Counter(h for _, h in seen))}")
        assert {h for _, h in seen} == {"host-a"}
        names = asyncio.run(_state_names(configured, batch + first))
        assert names <= ALLOWED_STATES, names

        gate.touch()
        wait_until(
            lambda: _all_in(configured, batch + first, "COMPLETED"),
            timeout=60,
            what="every run to complete",
        )
    finally:
        for keeper in keepers.values():
            _stop(keeper)


def _set_host_pause(host: str | None) -> None:
    """Pause ``host`` alone (``torca pause host:<host>``), or lift every host pause."""
    from datetime import UTC, datetime

    from torca.model import Pause, PauseReason, PauseScope

    def change(env: PausesEnvelope) -> PausesEnvelope:
        kept = [p for p in env.pauses if p.scope.kind != "host"]
        if host is not None:
            kept.append(
                Pause(
                    scope=PauseScope(kind="host", value=host),
                    reason=PauseReason.MANUAL,
                    since=datetime.now(UTC),
                    set_by="cli:it",
                )
            )
        return env.model_copy(update={"pauses": kept})

    value = prefect_io.read_variable(prefect_io.PAUSES_VARIABLE)
    current = (
        PausesEnvelope(installation="it01")
        if value is None
        else PausesEnvelope.model_validate(value)
    )
    new = change(current).model_dump(mode="json", by_alias=True)
    prefect_io.write_variable(prefect_io.PAUSES_VARIABLE, new)


def test_a_paused_host_leaves_the_waiting_runs_to_the_other(
    configured: PrefectServer, tmp_path: Path
) -> None:
    """HOST-PAUSE-SAFE: pausing a working host lets its job finish, and every run that arrives
    meanwhile starts on the other host of the route, without a decline."""
    deployment = asyncio.run(_setup_queue_and_deployment(configured))
    envs = {h: _host_env(tmp_path / h, configured, h) for h in HOSTS}
    logs = {h: configured.home / f"host-pause-{h}.log" for h in HOSTS}
    keepers: dict[str, subprocess.Popen[bytes]] = {}
    gate = tmp_path / "gate"
    try:
        # host-b alone takes a run and works on it.
        keepers["host-b"] = _start_keeper(envs["host-b"], logs["host-b"])
        wait_until(lambda: _accepting("host-b"), timeout=120, interval=1, what="host-b up")
        first = asyncio.run(_submit(configured, deployment, 1, gate))
        seen = wait_until(
            lambda: _all_in(configured, first, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="host-b to take the first run",
        )
        assert [h for _, h in seen] == ["host-b"]
        keepers["host-a"] = _start_keeper(envs["host-a"], logs["host-a"])
        wait_until(lambda: _accepting("host-a"), timeout=120, interval=1, what="host-a up")

        # host-b is paused while it works: its next check holds its worker child.
        _set_host_pause("host-b")
        wait_until(lambda: not _accepting("host-b"), timeout=120, interval=1, what="host-b to hold")
        waiting = asyncio.run(_submit(configured, deployment, 3, gate))
        seen = wait_until(
            lambda: _all_in(configured, waiting, "RUNNING"),
            timeout=180,
            interval=0.5,
            what="the waiting runs to start on host-a",
        )
        assert {h for _, h in seen} == {"host-a"}
        names = asyncio.run(_state_names(configured, waiting + first))
        assert names <= ALLOWED_STATES, names  # nothing declined, retried or failed

        # The job of the paused host finishes; the resume opens it again, no restart needed.
        gate.touch()
        seen = wait_until(
            lambda: _all_in(configured, first + waiting, "COMPLETED"),
            timeout=60,
            what="every run to complete",
        )
        assert seen[0][1] == "host-b"
        _set_host_pause(None)
        wait_until(lambda: _accepting("host-b"), timeout=120, interval=1, what="host-b resumed")
    finally:
        _set_host_pause(None)
        for keeper in keepers.values():
            _stop(keeper)


BOUND = ("torca-queue:q_bound1", "torca-machines")
"""A run of the ticket queue ``q_bound1``, marked at submission as bound (QUEUES-MACHINES)."""


def test_a_bound_queue_never_starts_on_another_worker(
    configured: PrefectServer, tmp_path: Path
) -> None:
    """``q_bound1`` may use host-a only. host-a is full with its runs for longer than the grace
    of the overdue rule, and host-b idle: the waiting runs of ``q_bound1`` stay Scheduled, while
    an unbound run starts on host-b. With the bindings missing or unreadable, a marked run stays
    and an unmarked one is taken; a marked run of a queue they do not list stays too. Once host-a
    has room, its runs start there."""
    prefect_io.write_variable("torca_machines", {"queues": {"q_bound1": ["host:host-a"]}})
    deployment = asyncio.run(_setup_queue_and_deployment(configured))
    envs = {host: _host_env(tmp_path / host, configured, host) for host in HOSTS}
    logs = {host: configured.home / f"machines-{host}.log" for host in HOSTS}
    keepers = {host: _start_keeper(envs[host], logs[host]) for host in HOSTS}
    gate = tmp_path / "gate"
    try:
        wait_until(
            lambda: all(_accepting(h) for h in HOSTS), timeout=120, interval=1, what="hosts up"
        )
        full = asyncio.run(_submit(configured, deployment, SLOTS, gate, BOUND))
        seen = wait_until(
            lambda: _all_in(configured, full, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="host-a to fill up with its queue",
        )
        assert {h for _, h in seen} == {"host-a"}, seen
        waiting = asyncio.run(_submit(configured, deployment, 3, gate, BOUND))
        free = asyncio.run(_submit(configured, deployment, 1, gate))
        wait_until(
            lambda: _all_in(configured, free, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="the unbound run to start on host-b",
        )
        time.sleep(scaled(45))  # well past the grace of two polls: the runs are overdue
        states = asyncio.run(_state_names(configured, waiting))
        assert states <= {"Scheduled", "Late"}, states

        # Bindings missing (a publish that failed) or unreadable: marked runs stay, unmarked
        # ones are taken.
        prefect_io.delete_variable("torca_machines")
        missing = asyncio.run(_submit(configured, deployment, 1, gate, ("torca-machines",)))
        prefect_io.write_variable("torca_machines", {"queues": "not a map"})
        marked = asyncio.run(_submit(configured, deployment, 1, gate, ("torca-machines",)))
        plain = asyncio.run(_submit(configured, deployment, 1, gate))
        wait_until(
            lambda: _all_in(configured, plain, "RUNNING"),
            timeout=120,
            interval=0.5,
            what="the unmarked run to start without bindings",
        )
        assert asyncio.run(_state_names(configured, marked)) <= {"Scheduled", "Late"}

        # Bindings back, gate open: every run of q_bound1 runs on host-a, none on host-b.
        prefect_io.write_variable("torca_machines", {"queues": {"q_bound1": ["host:host-a"]}})
        gate.touch()
        done = wait_until(
            lambda: _all_in(configured, [*full, *waiting], "COMPLETED"),
            timeout=180,
            interval=0.5,
            what="the queue's runs to complete on host-a",
        )
        assert {h for _, h in done} == {"host-a"}, done
        # Marked runs of a queue the bindings do not list (bound after they were written) stay.
        left = asyncio.run(_state_names(configured, [*marked, *missing]))
        assert left <= {"Scheduled", "Late"}, left
    finally:
        for keeper in keepers.values():
            _stop(keeper)
        prefect_io.delete_variable("torca_machines")
