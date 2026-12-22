"""What the collectors share: where they read from, and what "Prefect is down" means.

Collectors read only through ``torca.control`` and the store. Those that need Prefect (hosts,
pauses, unfinished runs) raise :class:`SourceUnavailable` when it cannot be reached; the others
never touch it, so tickets and projects still collect (SPEC-R3-UI §3.6).

An unavailable source is **not** an empty one: a collector that returned nothing would make the
connector send every host and pause as removed. The connector keeps the last records of a kind
that raised and tries again on the next sync; :func:`collect_all` does exactly that for it.
"""

from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from types import ModuleType

from torca import prefect_io, queue_store
from torca.cloud.registry import Collector, Context, collectors
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.control import ControlError, pauses
from torca.store import Store, StoreError

__all__ = [
    "Collected",
    "SourceUnavailable",
    "collect_all",
    "config_of",
    "open_store",
    "prefect_errors",
    "prefect_for",
    "queue_lookup",
]


class SourceUnavailable(Exception):
    """A source this kind needs cannot be read now; keep the last records of the kind."""


def open_store(config: TorcaConfig) -> Store:
    """The store of this installation."""
    try:
        return Store.in_data_dir(config.bridge.data_dir)
    except (StoreError, sqlite3.Error, OSError) as error:
        raise SourceUnavailable(f"store: {error}") from error


def prefect_for(config: TorcaConfig) -> ModuleType:
    """:mod:`torca.prefect_io` pointed at the configured server (not yet called)."""
    return pauses.connect(config)


@contextlib.contextmanager
def prefect_errors() -> Iterator[None]:
    """Turn every way Prefect can fail into :class:`SourceUnavailable`."""
    try:
        yield
    except (prefect_io.PrefectError, ControlError, OSError) as error:
        raise SourceUnavailable(f"prefect: {error}") from error


def queue_lookup(store: Store, config: TorcaConfig) -> queue_store.QueueMap | None:
    """What decides the queue of every ticket and project, read once for all of them; ``None``
    while the store has no queues yet (the Bridge has not started since queues came)."""
    try:
        return queue_store.queue_map(store, config)
    except queue_store.QueueNotFound:
        return None
    except (StoreError, sqlite3.Error) as error:
        raise SourceUnavailable(f"store: {error}") from error


def config_of(ctx: Context) -> TorcaConfig:
    return load_config(ctx.config_path)


@dataclass
class Collected:
    """The result of one pass over every collector."""

    records: list[KindData] = field(default_factory=list)
    unavailable: dict[str, str] = field(default_factory=dict)
    """Kinds that could not be read, with the reason; their last records must be kept."""


def collect_all(
    ctx: Context, *, kinds: Callable[[], dict[str, type[Collector]]] = collectors
) -> Collected:
    """Run every discovered collector; one that cannot read its source does not stop the others."""
    out = Collected()
    for kind, cls in kinds().items():
        try:
            out.records.extend(cls().collect(ctx))
        except SourceUnavailable as error:
            out.unavailable[kind] = str(error)
    return out
