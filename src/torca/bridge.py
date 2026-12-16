"""The Bridge process: ``torca bridge run`` serves the control flows (SPEC §8.1, R31, O5).

``intake`` and ``reconcile`` run on an interval, ``report`` only when a job flow submits it. All
three are served by one ``prefect.serve()`` call in this process, so the Bridge needs no work
pool, queue or second worker of its own; only the ``job`` deployment lives on the pool.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from torca import paths, prefect_io
from torca.config.schema import TorcaConfig

if TYPE_CHECKING:
    from prefect.deployments.runner import RunnerDeployment
    from prefect.flows import Flow

#: Folder (below the data folder) that holds the Prefect client settings of the Bridge.
PREFECT_HOME_DIR = "prefect-client"

#: The control flows, by the name their deployment has on the server.
CONTROL_FLOWS = ("intake", "reconcile", "report")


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

    return {"intake": intake, "reconcile": reconcile, "report": report}


def control_deployments(
    cfg: TorcaConfig, flows: Mapping[str, Flow[..., Any]] | None = None
) -> list[RunnerDeployment]:
    """The deployments ``serve_control`` serves.

    ``intake`` and ``reconcile`` get an interval schedule and a deployment concurrency limit of 1
    that cancels a run that would overlap the running one; ``report`` has neither. ``flows``
    replaces the flow functions (tests only), by name.
    """
    # Imported here, not from prefect.client, which only torca.prefect_io may import.
    from prefect.deployments.runner import ConcurrencyLimitConfig  # type: ignore[attr-defined]

    chosen = {**_default_flows(), **(flows or {})}
    one_at_a_time = ConcurrencyLimitConfig(limit=1, collision_strategy="CANCEL_NEW")
    name = prefect_io.SERVED_DEPLOYMENT_NAME
    # Called outside an event loop, ``to_deployment`` returns the deployment, not a coroutine.
    return cast(
        "list[RunnerDeployment]",
        [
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
        ],
    )


def serve_control(cfg: TorcaConfig, flows: Mapping[str, Flow[..., Any]] | None = None) -> None:
    """Serve ``intake``, ``reconcile`` and ``report`` until the process is stopped.

    Call :func:`configure_prefect` first. Blocks; SIGINT and SIGTERM end it cleanly.
    """
    from prefect import serve

    serve(*control_deployments(cfg, flows), pause_on_shutdown=False, print_starting_message=False)
