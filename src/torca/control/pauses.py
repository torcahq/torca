"""``torca pause`` and ``torca resume``: add and remove pauses (SPEC §4.8, §7, R31).

All writes go through ``prefect_io.update_pauses``, which holds the Bridge's pauses lock.
"""

from __future__ import annotations

import getpass
import os
import socket
import sqlite3
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from types import ModuleType
from typing import Protocol

from pydantic import Field

from torca import paths, prefect_io, queue_store
from torca import pauses as pause_ops
from torca.bridge import prefect_home as bridge_prefect_home
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.pauses import PausesEnvelope
from torca.control import ControlError, NotFound, PolicyRefused, ViewModel
from torca.model import Pause, PauseReason, PauseScope
from torca.redact import redact, redact_model
from torca.store import Store, StoreError

__all__ = [
    "MAX_REASON_CHARS",
    "PauseChanged",
    "PauseResult",
    "PauseView",
    "PausesPort",
    "ResumeResult",
    "active_scopes",
    "connect",
    "pause",
    "pause_view",
    "queue_names",
    "resume",
    "resume_host",
]

MAX_REASON_CHARS = 200
"""The pauses variable holds at most 5000 bytes, so a reason is kept short."""


class PausesPort(Protocol):
    """What these commands use of :mod:`torca.prefect_io` (the module, or its double)."""

    def read_pauses(self) -> PausesEnvelope: ...

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


class PauseView(ViewModel):
    """One pause. ``active`` is False once ``until`` has passed."""

    scope: str
    reason: str
    since: datetime
    until: datetime | None
    set_by: str
    auto_resume: bool
    note: str
    active: bool
    changed_at: datetime = Field(exclude=True)
    """The pause's mark (:attr:`torca.model.Pause.mark`): it changes with every pause merged in.
    For the cloud only (record ``pause``, results): not in the JSON of ``torca status``,
    ``pause`` and ``resume``, which stay as they were."""


class PauseResult(ViewModel):
    """What ``pause`` left in force for the scope (it may be merged with an earlier pause)."""

    pause: PauseView
    warning: str = ""
    kept: bool = False
    """The scope was paused already and, with ``keep_held``, that pause was left as it is."""


class PauseChanged(PolicyRefused):
    """A resume named a mark that is not the pause's (any more): nothing was lifted."""


class ResumeResult(ViewModel):
    """The pauses ``resume`` removed and the ones that remain."""

    removed: list[PauseView]
    remaining: list[PauseView]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def connect(config: TorcaConfig, timeout_s: float | None = None) -> ModuleType:
    """Point :mod:`torca.prefect_io` at the configured server, as a Bridge process. ``timeout_s``
    is the budget of one call, retries included (default: ``prefect_io.DEFAULT_TIMEOUT_S``)."""
    data = paths.data_dir(config.bridge.data_dir)
    prefect_io.configure(
        config.prefect.api_url,
        bridge_prefect_home(config),
        timeout_s=prefect_io.DEFAULT_TIMEOUT_S if timeout_s is None else timeout_s,
        state_dir=paths.state_dir(config.bridge.state_dir),
        installation=config.bridge.installation or paths.installation_id(data),
    )
    return prefect_io


def queue_names(config: TorcaConfig) -> dict[str, str]:
    """The present name of every ticket queue by id, deleted ones too; empty when the store
    cannot be read (a pause is then shown with its queue id)."""
    try:
        store = Store.in_data_dir(config.bridge.data_dir)
        return {q.id: q.name for q in queue_store.list_queues(store, deleted=True)}
    except (OSError, StoreError, sqlite3.Error):
        return {}


def shown_scope(scope: PauseScope, names: Mapping[str, str] | None = None) -> str:
    """A scope as people read it: a queue pause with the queue's present name."""
    if scope.kind == "queue" and names and scope.value is not None and scope.value in names:
        return f"queue:{names[scope.value]}"
    return str(scope)


def pause_view(pause: Pause, now: datetime, names: Mapping[str, str] | None = None) -> PauseView:
    """One pause; ``names`` (:func:`queue_names`) shows a queue pause with the queue's name."""
    return PauseView(
        scope=shown_scope(pause.scope, names),
        reason=pause.reason.value,
        since=pause.since,
        until=pause.until,
        set_by=pause.set_by,
        auto_resume=pause.auto_resume,
        note=pause.note,
        active=pause.active_at(now),
        changed_at=pause.mark,
    )


def active_scopes(config: TorcaConfig, *, now: datetime | None = None) -> set[str] | None:
    """The scopes of the pauses in force now (``all``, ``repo:<name>``, ``queue:<id>``, ...), read
    only; ``None`` when the Bridge's pauses cannot be read (then nobody can say what is paused)."""
    from torca.prefect_io import PrefectError

    try:
        held = connect(config, 3.0).read_pauses().pauses
    except (PrefectError, ControlError, OSError):
        return None
    moment = now or _utc_now()
    return {str(p.scope) for p in held if p.active_at(moment)}


def _set_by() -> str:
    try:
        user = getpass.getuser()
    except (OSError, KeyError):  # no login name and no passwd entry
        user = str(os.getuid())
    return f"cli:{user}@{socket.gethostname().split('.')[0].lower()}"


def _check_named(scope: PauseScope, config: TorcaConfig) -> None:
    """Refuse a project or runner that does not exist: pausing a typo would pause nothing."""
    if scope.kind == "repo" and scope.value not in config.projects:
        raise NotFound(f'no repository "{scope.value}" in the configuration')
    if scope.kind == "runner" and scope.value not in config.runners:
        raise NotFound(f'no runner "{scope.value}" in the configuration')


def _queue_scope(config: TorcaConfig, scope: PauseScope, *, deleted: bool) -> PauseScope:
    """A queue scope as stored: with the queue's id, so the pause survives a rename. A person may
    give the queue's name, an old name or its id."""
    if scope.kind != "queue" or scope.value is None:
        return scope
    store = Store.in_data_dir(config.bridge.data_dir)
    try:
        queue, _ = queue_store.find_queue(store, scope.value, deleted=deleted)
    except queue_store.QueueNotFound as error:
        if deleted:
            return scope  # resume: a pause of a queue that is gone, given by its id
        raise NotFound(str(error)) from error
    return PauseScope("queue", queue.id)


def pause(
    config_path: str | os.PathLike[str] | None,
    scope: PauseScope,
    *,
    duration_s: int | None = None,
    until: datetime | None = None,
    reason: str = "",
    set_by: str | None = None,
    known_host_only: bool = False,
    keep_held: bool = False,
    clock: Callable[[], datetime] = _utc_now,
) -> PauseResult:
    """Add a manual pause, which never resumes by itself.

    With ``duration_s``, or ``until`` (a time still to come), it stops holding then, but stays
    listed until resumed. A pause of the same scope that still holds is merged with the new one
    (the longer wins); one that has run out is replaced. With ``keep_held`` a pause that still
    holds is left as it is instead (``kept``), so that lifting the new one never lifts an earlier
    one. With ``known_host_only`` a host scope must name a host that has sent a report (else
    :class:`~torca.control.NotFound`), so a request from outside cannot fill the pauses variable
    with names of hosts that do not exist.
    """
    config = load_config(config_path)
    _check_named(scope, config)
    scope = _queue_scope(config, scope, deleted=False)
    prefect: PausesPort = connect(config)
    now = clock()
    if duration_s is not None:
        until = now + timedelta(seconds=duration_s)
    elif until is not None and until <= now:
        raise ControlError(f"the pause would have ended at {until.isoformat()}; nothing was paused")
    new = Pause(
        scope=scope,
        reason=PauseReason.MANUAL,
        since=now,
        until=until,
        set_by=set_by or _set_by(),
        auto_resume=False,
        note=redact(reason),
    )

    kept = False

    def add(envelope: PausesEnvelope) -> PausesEnvelope:
        nonlocal kept
        kept = keep_held and any(p.scope == scope and p.active_at(now) for p in envelope.pauses)
        if kept:
            return envelope
        held = [p for p in envelope.pauses if p.scope != scope or p.until is None or p.until > now]
        # A mark later than every mark of this scope, also within one clock tick or after the clock
        # went back: else it would pass for a pause merged in before, and its mark would not be
        # new. ``since`` stays the real time: a pause that begins later does not hold yet.
        mark = max([now, *(p.mark + pause_ops.TICK for p in envelope.pauses if p.scope == scope)])
        added = new if mark == now else new.model_copy(update={"changed_at": mark})
        return envelope.model_copy(update={"pauses": pause_ops.add_pause(held, added)})

    # Read before writing: a failure here must not follow a pause that is already in force.
    warning = ""
    if scope.kind == "host" and scope.value not in prefect.read_host_reports():
        if known_host_only:
            raise NotFound(f'no host report from "{scope.value}": check the name')
        warning = f'no host report from "{scope.value}": check the name'
    written = prefect.update_pauses(add)
    result = next(p for p in written.pauses if p.scope == scope)
    names = queue_names(config) if scope.kind == "queue" else None
    return redact_model(
        PauseResult(pause=pause_view(result, now, names), warning=warning, kept=kept)
    )


def resume(
    config_path: str | os.PathLike[str] | None,
    scope: PauseScope | None,
    *,
    expect_mark: datetime | None = None,
    clock: Callable[[], datetime] = _utc_now,
) -> ResumeResult:
    """Remove the pause of ``scope``, or every pause when it is None.

    Raises :class:`~torca.control.NotFound` when there is no pause of that scope. ``all`` is a
    scope of its own: resuming it leaves project, host and runner pauses in place. With
    ``expect_mark`` (a scope must be given) the pause's mark (:attr:`~torca.model.Pause.mark`) is
    compared with it under the pauses lock: no pause of the scope, or another mark, raises
    :class:`PauseChanged` and nothing is lifted.
    """
    if expect_mark is not None and scope is None:
        raise ValueError("expect_mark needs a scope")
    config = load_config(config_path)
    if scope is not None:
        scope = _queue_scope(config, scope, deleted=True)
    prefect: PausesPort = connect(config)
    removed: list[Pause] = []

    def remove(envelope: PausesEnvelope) -> PausesEnvelope:
        kept: list[Pause] = []
        removed.clear()
        for held in envelope.pauses:
            (removed if scope is None or held.scope == scope else kept).append(held)
        if expect_mark is not None and not any(_same_mark(p.mark, expect_mark) for p in removed):
            raise PauseChanged(
                f'the pause of scope "{scope}" changed after it was shown; nothing was lifted'
            )
        if scope is not None and not removed:
            raise NotFound(f'no pause of scope "{scope}"')
        return envelope.model_copy(update={"pauses": kept})

    written = prefect.update_pauses(remove)
    now = clock()
    queued = any(p.scope.kind == "queue" for p in [*removed, *written.pauses])
    names = queue_names(config) if queued else None
    return redact_model(
        ResumeResult(
            removed=[pause_view(p, now, names) for p in removed],
            remaining=[pause_view(p, now, names) for p in written.pauses],
        )
    )


def _same_mark(actual: datetime, given: datetime) -> bool:
    try:
        return actual == given
    except TypeError:  # one with a zone, one without
        return False


def resume_host(
    config_path: str | os.PathLike[str] | None,
    host: str,
    *,
    expect_mark: datetime | None = None,
    clock: Callable[[], datetime] = _utc_now,
) -> ResumeResult:
    """``torca resume host:<host>``: lift the pause of that one host and no other.

    A host name that is not a plain name is refused (``ValueError``), so this can never become
    ``all`` or another scope. :func:`resume` raises :class:`~torca.control.NotFound` when the host
    has no pause.
    """
    scope = PauseScope.parse(f"host:{host}")
    if scope.kind != "host" or scope.value != host:
        raise ValueError(f"not a host name: {host!r}")
    return resume(config_path, scope, expect_mark=expect_mark, clock=clock)
