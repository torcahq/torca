"""A project's share (``weight``) and limit (``max_running``) set by a person, in the Bridge store
(``docs/ticket-queues.md``, QUEUES-PROJECT-SET): tables ``project_settings`` and
``project_events``.

``torca.toml`` holds the default. A value a person set is kept in the store and wins until it is
reset; "no limit" set by a person is a value too (it wins over a limit in the file).
:func:`projects_in_effect` works out the values in effect, and the intake pass (so the forecast),
``torca project`` and the cloud records all use it. A stored value of a project that left the
config is kept but not used.

A change runs in one :meth:`torca.store.Store.transaction` and writes one ``project_events`` row
with who, when, the old and the new value; a change to the value already there writes nothing. The
queue of a project stays where ``torca queue assign`` keeps it (``project_queues``, events in
``queue_events``); :func:`set_project` changes it with the same function.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, get_args

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.store import Store

__all__ = [
    "FILE",
    "KEEP",
    "RESETTABLE",
    "SETTINGS",
    "Keep",
    "ProjectChange",
    "ProjectEvent",
    "ProjectGuard",
    "ProjectNotFound",
    "ProjectSettingError",
    "ProjectStale",
    "ProjectValues",
    "Stored",
    "Value",
    "check_max_running",
    "check_weight",
    "parse_max_running",
    "project_events",
    "projects_in_effect",
    "set_project",
    "stored_in",
    "stored_settings",
    "values_in_effect",
]

Setting = Literal["weight", "max_running"]
#: A stored value, a queue id, or :data:`FILE`.
type Value = int | str | None
SETTINGS: tuple[str, ...] = get_args(Setting)
#: What ``--reset`` (``reset`` of ``project.set``) takes away.
RESETTABLE: tuple[str, ...] = (*SETTINGS, "queue")
Keep = Literal["keep"]
KEEP: Keep = "keep"
#: In an event: no value was stored, the file's value was (or is) in effect.
FILE = "file"
_PAUSE = "to stop a project, pause it (torca pause repo:<r>) instead of setting 0"


class ProjectSettingError(ValueError):
    """A value the rules do not allow. The message is shown to the user."""


class ProjectNotFound(LookupError):
    """No project of that name in the config."""


class ProjectStale(ValueError):
    """The project changed after the person who asked saw it (raised by a :data:`ProjectGuard`)."""


def _whole(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProjectSettingError(f"{name} must be a whole number of 1 or more, not {value!r}")
    if value < 1:
        raise ProjectSettingError(f"{name} must be 1 or more, not {value}; {_PAUSE}")
    return value


def check_weight(value: object) -> int:
    """``value`` if it is a valid weight: a whole number of 1 or more."""
    return _whole("weight", value)


def check_max_running(value: object) -> int | None:
    """``value`` if it is a valid limit: a whole number of 1 or more, or ``None`` (no limit)."""
    return None if value is None else _whole("max running", value)


def parse_max_running(text: str) -> int | None:
    """``N`` or ``none`` (no limit)."""
    if text.strip().lower() == "none":
        return None
    try:
        number = int(text)
    except ValueError:
        raise ProjectSettingError(f'expected a whole number or "none", not {text!r}') from None
    return check_max_running(number)


@dataclass(frozen=True, slots=True)
class Stored:
    """One value a person set."""

    value: int | None
    set_by: str
    set_at: datetime


@dataclass(frozen=True, slots=True)
class ProjectValues:
    """The values of one configured project: in effect, in the file, and stored."""

    project: str
    weight: int
    max_running: int | None
    file_weight: int
    file_max_running: int | None
    stored: Mapping[str, Stored] = field(default_factory=dict)

    def latest(self) -> Stored | None:
        """The stored value set last (``set_by`` and ``set_at`` of the project)."""
        return max(self.stored.values(), key=lambda s: s.set_at, default=None)


@dataclass(frozen=True, slots=True)
class ProjectEvent:
    """One row of ``project_events``."""

    id: int
    project: str
    ts: datetime
    actor: str
    what: str
    old: dict[str, Value]
    new: dict[str, Value]


@dataclass(frozen=True, slots=True)
class ProjectChange:
    """What :func:`set_project` left. ``old`` holds, for each name that changed, the stored value
    before; ``old_unset`` the names that changed and had no stored value (Undo resets them)."""

    values: ProjectValues
    changed: bool
    #: The id of the queue in effect, and of the one a person stored, as this change left them.
    queue: str | None = None
    stored_queue: str | None = None
    old: dict[str, Value] = field(default_factory=dict)
    old_unset: list[str] = field(default_factory=list)
    queue_alias: str | None = None


ProjectGuard = Callable[[ProjectValues, "str | None"], None]
"""Runs inside the transaction of a change with the project's values and the id of the queue a
person stored for it, if one did; raises :class:`ProjectStale` when they are no longer as the
person who asked saw them."""


def _stamp(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def stored_in(db: sqlite3.Connection, project: str | None = None) -> dict[str, dict[str, Stored]]:
    # Two texts: SQLite cannot use the primary key through `? IS NULL OR`.
    if project is None:
        rows = db.execute("SELECT * FROM project_settings ORDER BY project, name")
    else:
        rows = db.execute(
            "SELECT * FROM project_settings WHERE project = ? ORDER BY name", (project,)
        )
    out: dict[str, dict[str, Stored]] = {}
    for r in rows:
        out.setdefault(r["project"], {})[r["name"]] = Stored(
            value=r["value"], set_by=r["set_by"], set_at=datetime.fromisoformat(r["set_at"])
        )
    return out


def stored_settings(store: Store) -> dict[str, dict[str, Stored]]:
    """Every stored value by project and name, of projects in the config or not."""
    with store.read() as db:
        return stored_in(db)


def values_in_effect(
    config: TorcaConfig, stored: Mapping[str, Mapping[str, Stored]]
) -> dict[str, ProjectValues]:
    """The values of every configured project: a stored value wins over the file's. Stored values
    of projects not in the config are left out (kept, not used). No I/O."""
    out: dict[str, ProjectValues] = {}
    for name, project in config.projects.items():
        mine = dict(stored.get(name, {}))
        weight = mine["weight"].value if "weight" in mine else None
        out[name] = ProjectValues(
            project=name,
            weight=project.weight if weight is None else weight,
            max_running=mine["max_running"].value if "max_running" in mine else project.max_running,
            file_weight=project.weight,
            file_max_running=project.max_running,
            stored=mine,
        )
    return out


def projects_in_effect(store: Store, config: TorcaConfig) -> dict[str, ProjectValues]:
    """The values in effect of every configured project: the one function the intake pass, the
    forecast, ``torca project`` and the cloud records use."""
    return values_in_effect(config, stored_settings(store))


def project_events(store: Store, project: str) -> list[ProjectEvent]:
    """The events of one project, oldest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM project_events WHERE project = ? ORDER BY id", (project,)
        ).fetchall()
    return [
        ProjectEvent(
            id=r["id"],
            project=r["project"],
            ts=datetime.fromisoformat(r["ts"]),
            actor=r["actor"],
            what=r["what"],
            old=json.loads(r["old_json"]),
            new=json.loads(r["new_json"]),
        )
        for r in rows
    ]


def _check(
    weight: int | Keep, max_running: int | Keep | None, queue: str | None, reset: list[str]
) -> None:
    unknown = [r for r in reset if r not in RESETTABLE]
    if unknown:
        raise ProjectSettingError(
            f"cannot reset {', '.join(map(repr, unknown))}: use {', '.join(RESETTABLE)}"
        )
    given = {
        "weight": weight != KEEP,
        "max_running": max_running != KEEP,
        "queue": queue is not None,
    }
    both = [r for r in reset if given[r]]
    if both:
        raise ProjectSettingError(f"{', '.join(both)} cannot be set and reset at once")
    if weight != KEEP:
        check_weight(weight)
    if max_running != KEEP:
        check_max_running(max_running)


def set_project(
    store: Store,
    config: TorcaConfig,
    project: str,
    *,
    weight: int | Keep = KEEP,
    max_running: int | Keep | None = KEEP,
    queue: str | None = None,
    reset: Iterable[str] = (),
    actor: str,
    guard: ProjectGuard | None = None,
) -> ProjectChange:
    """Store or reset a project's values, and its queue, in one transaction.

    ``max_running`` ``None`` stores "no limit"; :data:`KEEP` keeps the value. ``queue`` (a name, an
    old name or an id) is the change of ``torca queue assign <q> --project <p>``. ``reset`` takes
    stored values away (``weight``, ``max_running``, ``queue``). A value equal to the one stored
    writes nothing; a reset of a value that is not stored writes nothing.
    """
    names = list(dict.fromkeys(reset))
    _check(weight, max_running, queue, names)
    if project not in config.projects:
        raise ProjectNotFound(f"no project {project!r} in the config")
    now = store.clock()
    stamp = _stamp(now)
    with store.transaction() as db:
        before = stored_in(db, project).get(project, {})
        if guard is not None:
            guard(
                values_in_effect(config, {project: before})[project],
                queue_store.stored_project_queue_in(db, project),
            )
        old: dict[str, Value] = {}
        new: dict[str, Value] = {}
        wanted: dict[str, int | None] = {}
        if weight != KEEP:
            wanted["weight"] = weight
        if max_running != KEEP:
            wanted["max_running"] = max_running
        for name, value in wanted.items():
            had = before.get(name)
            if had is not None and had.value == value:
                continue
            old[name] = FILE if had is None else had.value
            new[name] = value
            db.execute(
                "INSERT INTO project_settings (project, name, value, set_by, set_at)"
                " VALUES (?, ?, ?, ?, ?) ON CONFLICT (project, name) DO UPDATE SET"
                " value = excluded.value, set_by = excluded.set_by, set_at = excluded.set_at",
                (project, name, value, actor, stamp),
            )
        for name in names:
            if name in SETTINGS and name in before:
                old[name] = before[name].value
                new[name] = FILE
                db.execute(
                    "DELETE FROM project_settings WHERE project = ? AND name = ?", (project, name)
                )
        if old:
            db.execute(
                "INSERT INTO project_events (project, ts, actor, what, old_json, new_json)"
                " VALUES (?, ?, ?, 'set', ?, ?)",
                (project, stamp, actor, json.dumps(old), json.dumps(new)),
            )
        undo = {k: v for k, v in old.items() if v != FILE}
        unset = [k for k, v in old.items() if v == FILE]
        # A stored catch-all queue is no choice: the undo of a change forgets the queue.
        had_queue = queue_store.person_queue_in(db, project)
        alias = None
        if queue is not None:
            change = queue_store.assign_project_in(
                db, queue, project, now=now, actor=actor, config=config
            )
            alias = change.alias
            if change.changed:
                if had_queue is None:
                    unset.append("queue")
                else:
                    undo["queue"] = had_queue
        elif "queue" in names and (
            queue_store.unassign_project_in(db, project, now=now, actor=actor) is not None
        ):
            if had_queue is None:
                unset.append("queue")
            else:
                undo["queue"] = had_queue
        after = stored_in(db, project).get(project, {})
        values = values_in_effect(config, {project: after})[project]
        return ProjectChange(
            values=values,
            changed=bool(undo or unset),
            queue=queue_store.project_queue_in(db, config, project),
            stored_queue=queue_store.stored_project_queue_in(db, project),
            old=undo,
            old_unset=unset,
            queue_alias=alias,
        )
