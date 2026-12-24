"""The minimum worker version, from the features an installation uses.

``torca bridge apply`` publishes :func:`required_worker_version` as ``min_worker_version`` in the
``torca_install`` variable; workers check it at ``worker join``, ``worker check`` and on every
Watchkeeper tick (:func:`torca.control.worker.check_compatibility`). A feature that old workers
would get wrong gets a line in :data:`FEATURE_MIN_VERSION` and a test in :func:`features_in_use`,
so the bump follows from the configuration.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from packaging.version import Version

from torca.prefect_io import MIN_WORKER_VERSION

if TYPE_CHECKING:
    from torca.config.schema import TorcaConfig

__all__ = [
    "FEATURE_MIN_VERSION",
    "UPGRADE_COMMAND",
    "features_in_use",
    "required_worker_version",
]

UPGRADE_COMMAND = "torca worker upgrade"
"""How a worker that is too old for the Bridge is fixed (docs/operations.md, "Upgrade"); the
worker's refusal and ``torca status`` both say it."""

FEATURE_MIN_VERSION: dict[str, str] = {
    # A ``type = "repos"`` publisher (Release 1.1): older workers ignore the type and build a
    # ``github`` publisher.
    "repos_publisher": "0.2.0",
    # Work queues ``<route>@<runner>`` (docs/queues.md): older workers poll the bare ``<route>``
    # queue, which gets no new runs. First released in 1.0.0; the minimum is the first development
    # build that has it, so that the 1.0.0 release candidates pass.
    "runner_queues": "0.2.1.dev0",
    # Quota pauses of ``account:<provider>/<label>`` (M2-E7-S3): older workers cannot parse the
    # scope. Any configured runner can be paused that way. Released in 1.0.0; minimum as above.
    "account_scope": "0.2.1.dev0",
    # Queues bound to machines (QUEUES-MACHINES): older workers take a bound queue's runs on any
    # machine. Not raised through ``min_worker_version`` (the binding is in the store, not the
    # config): ``torca queue set --machines`` refuses while such a worker serves the route.
    # 1.5.11 is released without it, so the first version that can have it is 1.5.12.
    "queue_machines": "1.5.12.dev0",
}
"""Feature → the first torca version that understands it."""


def features_in_use(cfg: TorcaConfig) -> set[str]:
    """The features of :data:`FEATURE_MIN_VERSION` that ``cfg`` uses."""
    used: set[str] = {"runner_queues"}  # every installation submits to runner queues
    for project in cfg.projects.values():
        publisher = cfg.publishers.get(project.publisher)
        if publisher is not None and publisher.type == "repos":
            used.add("repos_publisher")
    if cfg.runners:
        used.add("account_scope")
    return used


def required_worker_version(cfg: TorcaConfig) -> str:
    """The oldest torca a worker may run: the highest of :data:`MIN_WORKER_VERSION` and the
    versions of the features in use."""
    candidates = [MIN_WORKER_VERSION, *(FEATURE_MIN_VERSION[f] for f in features_in_use(cfg))]
    return max(candidates, key=Version)
