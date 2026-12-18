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
