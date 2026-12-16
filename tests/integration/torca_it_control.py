"""Stand-in control flows and a Bridge process that serves them (``python torca_it_control.py``).

The real ``intake`` flow is not written yet; these have the same names and write what happened to
files in ``$TORCA_IT_DIR`` so a test can look at it. The module name is unique on purpose (see
``torca_it_flows``).
"""

import os
import sys
import time
from pathlib import Path

from prefect import flow

from torca.bridge import configure_prefect, serve_control
from torca.config.load import load_config


def _dir() -> Path:
    return Path(os.environ["TORCA_IT_DIR"])


@flow(name="intake")
def intake(hold_s: float = 3.0) -> str:
    """Records when it starts and ends, and keeps running for ``hold_s`` seconds."""
    with (_dir() / "intake.log").open("a", encoding="utf-8") as log:
        log.write(f"start {os.getpid()} {time.time()}\n")
    time.sleep(hold_s)
    with (_dir() / "intake.log").open("a", encoding="utf-8") as log:
        log.write(f"end {os.getpid()} {time.time()}\n")
    return "ok"


@flow(name="reconcile")
def reconcile() -> str:
    return "ok"


@flow(name="report")
def report(result: dict[str, object] | None = None) -> str:
    return "ok"


if __name__ == "__main__":
    cfg = load_config(sys.argv[1])
    configure_prefect(cfg)
    serve_control(cfg, flows={"intake": intake, "reconcile": reconcile, "report": report})
