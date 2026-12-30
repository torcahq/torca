"""``torca project``: list, show and set a project's queue, share and limit
(``docs/ticket-queues.md``, QUEUES-PROJECT-SET).

The command line and the web app (``project.set``) call these functions. ``torca.toml`` holds the
default; a value set here is kept in the store and wins until it is reset
(:func:`torca.project_store.projects_in_effect`).
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import datetime

from torca import project_store, queue_store
from torca import queues as rules
from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control.queues import QueueError, actor_here, open_queues
from torca.model import ItemState
from torca.store import Store, StoreError

__all__ = [
    "WEIGHT_REFUSED",
    "ProjectChangeView",
    "ProjectEventView",
    "ProjectListView",
    "ProjectShowView",
    "ProjectView",
    "StoredView",
    "list_projects",
    "read_projects",
    "set_project",
    "show_project",
]

_RUNNING = (ItemState.CLAIMED, ItemState.RUNNING)
_NOTE = (
    "A project's queue decides its share and limit: see `torca queue set`. A weight or max "
    "running stored for the project is kept, and not used."
)
WEIGHT_REFUSED = (
    "a project has no weight or max running of its own any more: its queue decides its share "
    "and limit. Use `torca queue set <queue> --weight N --max-running N|none` (and `torca "
    "project set <project> --queue <queue>` to choose the queue)"
)


class StoredView(ViewModel):
    """A value a person set. ``value`` ``None`` for ``max_running`` is "no limit"."""

    value: int | None
    set_by: str
    set_at: datetime


class ProjectView(ViewModel):
    name: str
    #: The id and name of the queue of the project's tickets; ``None`` before the store has queues.
    queue: str | None
    queue_name: str | None
    #: True when a person chose the queue (``torca queue assign`` or ``project set --queue``).
    queue_set: bool
    weight: int
    max_running: int | None
    file_weight: int
    file_max_running: int | None
    #: The values a person set, by name (``weight``, ``max_running``).
    stored: dict[str, StoredView]
    running: int
    ready: int
    held: int
    #: Who set the stored value set last, and when; ``None`` when none is stored.
    set_by: str | None = None
    set_at: datetime | None = None


class ProjectListView(ViewModel):
    projects: list[ProjectView]
    note: str = _NOTE


class ProjectEventView(ViewModel):
    ts: datetime
    actor: str
    what: str
    old: dict[str, project_store.Value]
    new: dict[str, project_store.Value]


class ProjectShowView(ViewModel):
    project: ProjectView
    #: Changes of the stored values and of the project's queue, oldest first.
    events: list[ProjectEventView]
    note: str = _NOTE


class ProjectChangeView(ViewModel):
    project: ProjectView
    #: False when the project already was as asked: nothing was written.
    changed: bool
    #: The stored value before of each name that changed (an undo sets it again) ...
    old: dict[str, project_store.Value]
    #: ... and the names that changed and had no stored value (an undo resets them).
    old_unset: list[str]
    #: The old name of a queue given with ``--queue``, if one was.
    old_name: str | None = None


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except (project_store.ProjectNotFound, queue_store.QueueNotFound) as error:
        raise NotFound(str(error.args[0] if error.args else error)) from error
    except (
        project_store.ProjectSettingError,
        project_store.ProjectStale,
        rules.QueueRuleError,
        queue_store.QueueConflict,
    ) as error:
        raise QueueError(str(error)) from error
    except (StoreError, sqlite3.Error, OSError) as error:
        raise QueueError(str(error)) from error


def _views(
    store: Store,
    config: TorcaConfig,
    names: Sequence[str] | None = None,
    change: project_store.ProjectChange | None = None,
) -> list[ProjectView]:
    """``change``: show its project as that change left it, not as someone else's change after it
    did (an undo is built from this)."""
    values = project_store.projects_in_effect(store, config)
    if change is not None:
        values[change.values.project] = change.values
    try:
        lookup: queue_store.QueueMap | None = queue_store.queue_map(store, config)
    except queue_store.QueueNotFound:
        lookup = None
    counts: Counter[tuple[str, str]] = Counter()
    for ticket in store.list_tickets([ItemState.HELD, ItemState.READY, *_RUNNING]):
        kind = "running" if ticket.state in _RUNNING else ticket.state.value
        counts[(ticket.project, kind)] += 1
    out: list[ProjectView] = []
    for name in sorted(values) if names is None else names:
        v = values[name]
        queue = None if lookup is None else lookup.project_queue(name)
        queue_id = None if queue is None else queue.id
        queue_set = lookup is not None and name in lookup.projects
        if change is not None and change.values.project == name:
            queue = None if lookup is None else lookup.queues.get(change.queue or "")
            queue_id, queue_set = change.queue, change.stored_queue is not None
        latest = v.latest()
        out.append(
            ProjectView(
                name=name,
                queue=queue_id,
                queue_name=None if queue is None else queue.name,
                queue_set=queue_set,
                weight=v.weight,
                max_running=v.max_running,
                file_weight=v.file_weight,
                file_max_running=v.file_max_running,
                stored={
                    k: StoredView(value=s.value, set_by=s.set_by, set_at=s.set_at)
                    for k, s in v.stored.items()
                },
                running=counts[(name, "running")],
                ready=counts[(name, "ready")],
                held=counts[(name, "held")],
                set_by=None if latest is None else latest.set_by,
                set_at=None if latest is None else latest.set_at,
            )
        )
    return out


def read_projects(config: TorcaConfig, store: Store) -> list[ProjectView]:
    """Every configured project as ``torca project list`` shows it. Only reads (the cloud
    connector)."""
    with _errors():
        return _views(store, config)


def list_projects(config_path: str | None = None) -> ProjectListView:
    """Every configured project, by name."""
    config, store = open_queues(config_path)
    with _errors():
        return ProjectListView(projects=_views(store, config))


def _queue_events(store: Store, project: str) -> list[ProjectEventView]:
    """The ``queue_events`` that stored or took away the project's queue."""
    out: list[ProjectEventView] = []
    with store.read() as db:
        rows = db.execute(
            "SELECT ts, actor, what, old_json, new_json FROM queue_events"
            " WHERE what IN ('add', 'assign', 'unassign') ORDER BY id"
        ).fetchall()
    for r in rows:
        old = json.loads(r["old_json"]).get("projects", {})
        new = json.loads(r["new_json"]).get("projects", {})
        if project in new:
            out.append(
                ProjectEventView(
                    ts=datetime.fromisoformat(r["ts"]),
                    actor=r["actor"],
                    what="queue",
                    old={"queue": old.get(project)},
                    new={"queue": new[project]},
                )
            )
    return out


def show_project(config_path: str | None, project: str) -> ProjectShowView:
    """One configured project: the values in effect, in the file and stored, and its history."""
    config, store = open_queues(config_path)
    if project not in config.projects:
        raise NotFound(f"no project {project!r} in the config")
    with _errors():
        events = [
            ProjectEventView(ts=e.ts, actor=e.actor, what=e.what, old=e.old, new=e.new)
            for e in project_store.project_events(store, project)
        ]
        events += _queue_events(store, project)
        return ProjectShowView(
            project=_views(store, config, [project])[0],
            events=sorted(events, key=lambda e: e.ts),
        )


def set_project(
    config_path: str | None,
    project: str,
    *,
    queue: str | None = None,
    weight: int | project_store.Keep = project_store.KEEP,
    max_running: int | project_store.Keep | None = project_store.KEEP,
    reset: Sequence[str] = (),
    actor: str | None = None,
    guard: project_store.ProjectGuard | None = None,
) -> ProjectChangeView:
    """Store or reset a project's values and queue in one transaction (:func:`set_project` of
    :mod:`torca.project_store`). ``--queue`` is ``torca queue assign <q> --project <p>``."""
    keeps = weight == project_store.KEEP and max_running == project_store.KEEP
    if not keeps or any(r in ("weight", "max_running") for r in reset):
        raise QueueError(WEIGHT_REFUSED)
    if queue is None and not reset:
        raise QueueError("give --queue or --reset queue")
    config, store = open_queues(config_path)
    with _errors():
        change = project_store.set_project(
            store,
            config,
            project,
            weight=weight,
            max_running=max_running,
            queue=queue,
            reset=reset,
            actor=actor or actor_here(),
            guard=guard,
        )
        return ProjectChangeView(
            project=_views(store, config, [project], change)[0],
            changed=change.changed,
            old=change.old,
            old_unset=change.old_unset,
            old_name=change.queue_alias,
        )
