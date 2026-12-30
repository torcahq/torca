"""The ``reconcile`` flow: one repair pass on the Bridge (SPEC §9).

Served by ``torca bridge run`` as :data:`torca.prefect_io.RECONCILE_DEPLOYMENT`, every
``[reconcile] interval_s`` with concurrency 1, so two passes never overlap. A thin wrapper: it
builds the Bridge's real services and calls :func:`torca.core.reconcile.reconcile_pass`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from prefect import flow

from torca import paths, prefect_io
from torca.codestore import CodeStore
from torca.config.load import load_config
from torca.control.promote import promote_target
from torca.core.reconcile import ReconcileDeps, reconcile_pass
from torca.store import Store
from torca.trackers.tickets import TicketsTracker, tracker_name

__all__ = ["bridge_deps", "reconcile"]


def bridge_deps() -> ReconcileDeps:
    """The Bridge's real services: ``torca.toml``, ``torca.db``, torca tickets, Prefect, torca
    repos and the promote targets of ``torca promote``."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    bridge = config.bridge
    installation = bridge.installation or paths.installation_id(paths.data_dir(bridge.data_dir))
    return ReconcileDeps(
        config=config,
        tracker=TicketsTracker(tracker_name(config), store=store, torca_config=config),
        store=store,
        prefect=prefect_io,
        promote_target=lambda project: promote_target(config, project),
        code_store=CodeStore(
            paths.repos_dir(bridge.data_dir, config.repos.path), installation=installation
        ),
    )


deps_factory: Callable[[], ReconcileDeps] = bridge_deps
"""Builds the pass's services; tests replace it."""


@flow(name="reconcile", persist_result=False)
def reconcile() -> dict[str, Any]:
    """Compare tickets, job runs and workers, and repair what disagrees."""
    return reconcile_pass(deps_factory()).as_dict()
