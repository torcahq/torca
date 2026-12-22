"""Flows run by a worker in the harness tests.

The module name is unique on purpose: a process worker starts the flow-run process in the
deployment's folder, where a module named like a stdlib module would shadow it.
"""

import os
import time
from pathlib import Path

from prefect import flow


def _scratch() -> Path:
    return Path(os.environ["TORCA_SCRATCH_DIR"])


@flow(name="torca-it-hello")
def hello(who: str = "world") -> str:
    host = os.environ["TORCA_HOST_NAME"]
    (_scratch() / "hello.txt").write_text(f"hello {who} from {host} pid={os.getpid()}")
    return who


@flow(name="torca-it-hang")
def hang() -> None:
    (_scratch() / "hang.pid").write_text(str(os.getpid()))
    time.sleep(600)


@flow(name="torca-it-spread")
def spread(gate: str) -> str:
    """Stand-in for a job run: tags itself with its host, like the job flow does, then waits until
    the file ``gate`` exists."""
    from torca import prefect_io

    host = os.environ["TORCA_IT_HOST"]
    prefect_io.add_tags_self([prefect_io.host_tag(host)])
    while not Path(gate).exists():
        time.sleep(0.2)
    return host


@flow(name="torca-it-burst")
def burst(marks: str, seconds: float, fill: int = 0, fill_wait_s: float = 120.0) -> str:
    """Stand-in for a job run of a burst (LOAD-SHOW): tags itself with its host, holds a marker
    file in ``<marks>/running/<host>/`` while it runs (the test turns the markers into the
    host's load reading) and leaves its start and end time in ``<marks>/done/<run id>.json``.

    With ``fill``, a run keeps its slot after ``seconds`` until its host has had ``fill`` runs
    going at once (``<marks>/full/<host>`` then exists), so the peak shows how many runs the
    worker took, not how fast the runs it took started: a run that ends before the host's last
    slot is filled would free that slot again. After ``fill_wait_s`` it ends anyway, and the
    test sees the lower peak."""
    import json

    from prefect.runtime import flow_run

    from torca import prefect_io

    host = os.environ["TORCA_IT_HOST"]
    prefect_io.add_tags_self([prefect_io.host_tag(host)])
    run_id = str(flow_run.id)
    root = Path(marks)
    running = root / "running" / host
    running.mkdir(parents=True, exist_ok=True)
    mark = running / run_id
    started = time.time()
    mark.write_text(str(started))
    try:
        time.sleep(seconds)
        full = root / "full" / host
        deadline = time.monotonic() + fill_wait_s
        while fill and not full.exists() and time.monotonic() < deadline:
            if sum(1 for _ in running.iterdir()) >= fill:
                full.parent.mkdir(exist_ok=True)
                full.touch()
            time.sleep(0.2)
    finally:
        ended = time.time()
        mark.unlink(missing_ok=True)
        done = root / "done"
        done.mkdir(exist_ok=True)
        record = {"host": host, "start": started, "end": ended}
        (done / f"{run_id}.json").write_text(json.dumps(record))
    return host
