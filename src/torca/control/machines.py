"""Machine labels, the check for old workers and the publishing of the bindings
(QUEUES-MACHINES, ``docs/ticket-queues.md``).

``torca hosts label`` and the cloud request ``host.labels`` call :func:`set_labels`;
``torca queue set|add --machines`` and ``queue.set|add`` call :func:`check_workers` before they
bind a queue, and every change calls :func:`publish`, which writes the Prefect variable
:data:`torca.machines.MACHINES_VARIABLE` that the workers read at each poll. The intake pass
publishes again at every pass, so a write that failed is made up for.
"""

from __future__ import annotations

import contextlib
import logging
import os
import sqlite3
from collections.abc import Iterable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol

from packaging.version import InvalidVersion, Version

from torca import machine_store
from torca.compat import FEATURE_MIN_VERSION
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.control import PolicyRefused, ViewModel
from torca.machines import FEATURE, MACHINES_VARIABLE, MachinesEnvelope, MachinesError
from torca.prefect_io import JsonValue, PrefectError
from torca.store import Store, StoreError

__all__ = [
    "FRESH_S",
    "LabelsView",
    "MachinesRefused",
    "check_workers",
    "list_labels",
    "marker",
    "publish",
    "set_labels",
]

log = logging.getLogger(__name__)

FRESH_S = 90.0
"""A host report counts as fresh while it is at most this old (three report intervals)."""


class MachinesPort(Protocol):
    def read_variable(self, name: str) -> JsonValue: ...

    def write_variable(self, name: str, value: object) -> None: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


_port: MachinesPort | None = None
"""Set by tests; otherwise :func:`torca.control.pauses.connect`."""


def _prefect(config: TorcaConfig) -> MachinesPort:
    if _port is not None:
        return _port
    from torca.control import pauses

    return pauses.connect(config)


class MachinesRefused(PolicyRefused):
    """A binding that old workers would not keep, or one that cannot be checked."""


class LabelsError(Exception):
    """A label that is not valid, a stale ``expect``, or the store cannot be written (exit 1)."""


class HostLabelsView(ViewModel):
    host: str
    labels: list[str]
    changed_at: datetime | None = None
    changed_by: str | None = None


class LabelsView(ViewModel):
    hosts: list[HostLabelsView]


class LabelChangeView(ViewModel):
    host: str
    old: list[str]
    labels: list[str]
    changed: bool
    changed_at: datetime | None = None
    published: bool = True


def _version(text: str) -> Version | None:
    try:
        return Version(text)
    except InvalidVersion:
        return None


def old_workers(
    reports: Iterable[HostReport], route: str | None, now: datetime
) -> list[HostReport]:
    """The workers with a fresh report that serve ``route`` (any route when ``None``) and run a
    torca that does not know bindings."""
    need = Version(FEATURE_MIN_VERSION[FEATURE])
    fresh = timedelta(seconds=FRESH_S)
    found = []
    for r in reports:
        if abs(now - r.ts) > fresh:
            continue
        if route is not None and route not in r.routes:
            continue
        version = _version(r.version)
        if version is None or version < need:
            found.append(r)
    return sorted(found, key=lambda r: r.host)


def check_workers(config: TorcaConfig, route: str | None, *, now: datetime | None = None) -> None:
    """Refuse to bind a queue while a worker that serves ``route``, with a fresh report, runs a
    torca without bindings: it would take the queue's runs anywhere."""
    try:
        reports = _prefect(config).read_host_reports().values()
    except PrefectError as error:
        raise MachinesRefused(
            f"cannot read the host reports to check the workers' versions: {error}"
        ) from error
    old = old_workers(reports, route, now or datetime.now(UTC))
    if old:
        names = ", ".join(f"{r.host} ({r.version or 'unknown version'})" for r in old)
        need = FEATURE_MIN_VERSION[FEATURE]
        raise MachinesRefused(
            f"worker {names} runs a torca older than {need}, which does not know which machines"
            f" a queue may use and would take its runs; upgrade it (torca worker upgrade) first"
        )


def publish(config: TorcaConfig, store: Store) -> bool:
    """Write the bindings and labels for the workers when they changed; False (logged) when that
    fails: the next intake pass tries again."""
    try:
        return publish_to(_prefect(config), store)
    except Exception as error:
        log.warning("could not publish which machines the queues may use: %s", error)
        return False


def publish_to(prefect: MachinesPort, store: Store) -> bool:
    """:func:`publish` with a given Prefect port. Raises on failure."""
    wanted = machine_store.envelope(store)
    have = prefect.read_variable(MACHINES_VARIABLE)
    if have is not None:
        with contextlib.suppress(Exception):
            if MachinesEnvelope.model_validate(have) == wanted:
                return True
    elif not wanted.bound() and not wanted.labels:
        return True  # nothing to publish: no variable is the same as none bound
    prefect.write_variable(MACHINES_VARIABLE, wanted.model_dump(mode="json", by_alias=True))
    return True


def marker(prefect: object, store: Store, queue: str | None) -> bool:
    """Whether a run submitted now from ``queue`` is marked as bound to machines, with the
    bindings published first: a worker that still reads the binding from before (any machine)
    would take the marked run. Every submission from a queue asks here. Raises what the Prefect
    port raises, as the submission itself would: the run is then not submitted."""
    if not machine_store.is_bound(store, queue):
        return False
    if hasattr(prefect, "read_variable") and hasattr(prefect, "write_variable"):
        publish_to(prefect, store)  # type: ignore[arg-type]
    return True


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except MachinesError as error:
        raise LabelsError(str(error)) from error
    except machine_store.LabelsStale as error:
        raise LabelsError(str(error)) from error
    except (StoreError, sqlite3.Error, OSError) as error:
        raise LabelsError(str(error)) from error


def _open(config_path: str | os.PathLike[str] | None) -> tuple[TorcaConfig, Store]:
    config = load_config(config_path)
    with _errors():
        return config, Store.in_data_dir(config.bridge.data_dir)


def list_labels(config_path: str | os.PathLike[str] | None = None) -> LabelsView:
    _, store = _open(config_path)
    with _errors():
        found = machine_store.host_labels(store)
    return LabelsView(
        hosts=[
            HostLabelsView(
                host=h.host, labels=list(h.labels), changed_at=h.changed_at, changed_by=h.changed_by
            )
            for h in found.values()
        ]
    )


def set_labels(
    config_path: str | os.PathLike[str] | None,
    host: str,
    *,
    add: Sequence[str] = (),
    remove: Sequence[str] = (),
    replace: Sequence[str] | None = None,
    actor: str | None = None,
    guard: machine_store.LabelGuard | None = None,
) -> LabelChangeView:
    """Add and remove labels of ``host`` (or set them all with ``replace``). The host need not
    be online or known: a label of a host that left is kept."""
    from torca.control.hosts import HostsError, check_host
    from torca.control.queues import actor_here

    try:
        check_host(host)
    except HostsError as error:
        raise LabelsError(str(error)) from error
    config, store = _open(config_path)
    with _errors():
        change = machine_store.set_host_labels(
            store,
            host,
            add=add,
            remove=remove,
            replace=replace,
            actor=actor or actor_here(),
            guard=guard,
        )
    published = publish(config, store) if change.changed else True
    return LabelChangeView(
        host=host,
        old=list(change.old),
        labels=list(change.new),
        changed=change.changed,
        changed_at=change.at,
        published=published,
    )
