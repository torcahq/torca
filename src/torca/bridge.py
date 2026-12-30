"""The Bridge process: ``torca bridge run`` serves the control flows (SPEC §8.1, R31, O5).

``intake`` and ``reconcile`` run on an interval, ``report`` only when a job flow submits it. All
three are served by one ``prefect.serve()`` call in this process, so the Bridge needs no work
pool, queue or second worker of its own; only the ``job`` deployment lives on the pool. A tracker
plug-in that has a flow (entry-point group ``torca.tracker_flows``, for example ``github_issues``)
gets it served too when a tracker of its type is configured, on the intake interval.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
from collections.abc import Iterator, Mapping
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca import paths, plugins, prefect_io
from torca.config.schema import TorcaConfig

if TYPE_CHECKING:
    from prefect.deployments.runner import RunnerDeployment
    from prefect.flows import Flow

#: Folder (below the data folder) that holds the Prefect client settings of the Bridge.
PREFECT_HOME_DIR = "prefect-client"

#: The control flows of the core, by the name their deployment has on the server. A tracker
#: plug-in adds its own (:func:`tracker_flows`).
CONTROL_FLOWS = ("intake", "reconcile", "report")

#: File (in the data folder) that a running Bridge holds an exclusive ``flock`` on.
LOCK_NAME = "bridge.lock"


class BridgeRunning(Exception):
    """The Bridge lock is held by another process."""


@contextlib.contextmanager
def bridge_lock(data_dir: Path) -> Iterator[None]:
    """Hold the Bridge lock of ``data_dir``; raise :class:`BridgeRunning` if it is taken.

    The OS releases the lock when the process dies, so the file stays and is never stale.
    """
    data_dir.mkdir(parents=True, exist_ok=True)
    handle = os.open(data_dir / LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BridgeRunning(
                f"another Bridge is running (it holds {data_dir / LOCK_NAME})"
            ) from None
        yield
    finally:
        os.close(handle)


def bridge_running(data_dir: Path) -> bool:
    """Whether the Bridge lock of ``data_dir`` is held. Creates nothing."""
    try:
        handle = os.open(data_dir / LOCK_NAME, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(handle)
    return False


def prefect_home(cfg: TorcaConfig) -> Path:
    """The ``PREFECT_HOME`` of Bridge processes: torca's own, never the user's (SPEC §8, R23)."""
    return paths.data_dir(cfg.bridge.data_dir) / PREFECT_HOME_DIR


def configure_prefect(cfg: TorcaConfig) -> None:
    """Isolate this process from any other Prefect set-up and point it at ``[prefect] api_url``."""
    prefect_io.configure(
        cfg.prefect.api_url,
        prefect_home(cfg),
        state_dir=paths.state_dir(cfg.bridge.state_dir),
        installation=cfg.bridge.installation,
    )


def _default_flows() -> dict[str, Flow[..., Any]]:

    from torca.flows.intake import intake
    from torca.flows.reconcile import reconcile
    from torca.flows.report import report

    return {
        "intake": intake,
        "reconcile": reconcile,
        "report": report,
    }


def tracker_flows(cfg: TorcaConfig) -> dict[str, Flow[..., Any]]:
    """The flow of each installed tracker plug-in that has one and is configured, by flow name."""
    out: dict[str, Flow[..., Any]] = {}
    for type_ in sorted({t.type for t in cfg.trackers.values()}):
        flow = plugins.load_tracker_flow(type_)
        if flow is not None:
            out[flow.name] = flow
    return out


def control_deployments(
    cfg: TorcaConfig, flows: Mapping[str, Flow[..., Any]] | None = None
) -> list[RunnerDeployment]:
    """The deployments ``serve_control`` serves.

    ``intake`` and ``reconcile`` get an interval schedule and a deployment concurrency limit of 1
    that cancels a run that would overlap the running one; ``report`` has neither.
    The flows of tracker plug-ins (:func:`tracker_flows`) are there only for a configured tracker
    of their type, and scheduled as ``intake``. ``flows`` replaces the flow functions (tests
    only), by name; a name that is not a core flow is a tracker flow.
    """
    # Imported here, not from prefect.client, which only torca.prefect_io may import.
    from prefect.deployments.runner import ConcurrencyLimitConfig  # type: ignore[attr-defined]

    chosen = {**_default_flows(), **(flows or {})}
    one_at_a_time = ConcurrencyLimitConfig(limit=1, collision_strategy="CANCEL_NEW")
    name = prefect_io.SERVED_DEPLOYMENT_NAME
    # Called outside an event loop, ``to_deployment`` returns the deployment, not a coroutine.
    deployments = [
        chosen["intake"].to_deployment(
            name,
            interval=timedelta(seconds=cfg.intake.poll_interval_s),
            concurrency_limit=one_at_a_time,
            tags=["torca"],
        ),
        chosen["reconcile"].to_deployment(
            name,
            interval=timedelta(seconds=cfg.reconcile.interval_s),
            concurrency_limit=one_at_a_time,
            tags=["torca"],
        ),
        chosen["report"].to_deployment(name, tags=["torca"]),
    ]
    wanted = tracker_flows(cfg)
    for flow_name in sorted(wanted):
        deployments.append(
            chosen.get(flow_name, wanted[flow_name]).to_deployment(
                name,
                interval=timedelta(seconds=cfg.intake.poll_interval_s),
                concurrency_limit=one_at_a_time,
                tags=["torca"],
            )
        )
    return cast("list[RunnerDeployment]", deployments)


def serve_control(cfg: TorcaConfig, flows: Mapping[str, Flow[..., Any]] | None = None) -> None:
    """Serve the control flows (:func:`control_deployments`) until the process is stopped.

    Call :func:`configure_prefect` first. Blocks; SIGINT and SIGTERM end it cleanly.
    """
    from prefect import serve

    serve(*control_deployments(cfg, flows), pause_on_shutdown=False, print_starting_message=False)
