"""The labels of hosts in the Bridge store (tables ``host_labels`` and ``host_events``), and the
bindings the Bridge publishes to the workers (QUEUES-MACHINES, :mod:`torca.machines`).

A change runs in one store transaction, writes one ``host_events`` row with who, when, the old and
the new labels, and writes nothing when the labels stay the same.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from torca.machines import MAX_LABELS, MachinesEnvelope, MachinesError, check_label
from torca.store import Store

__all__ = [
    "HostLabels",
    "LabelChange",
    "LabelsStale",
    "envelope",
    "host_labels",
    "is_bound",
    "label_events",
    "set_host_labels",
]


class LabelsStale(ValueError):
    """The host's labels changed after the person who asked saw them (a request's ``expect``)."""


@dataclass(frozen=True, slots=True)
class HostLabels:
    host: str
    labels: tuple[str, ...]
    changed_at: datetime | None = None
    changed_by: str | None = None


@dataclass(frozen=True, slots=True)
class LabelChange:
    host: str
    old: tuple[str, ...]
    new: tuple[str, ...]
    changed: bool
    at: datetime | None = None


LabelGuard = Callable[[HostLabels], None]


def _stamp(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _read(db: object, host: str | None = None) -> dict[str, HostLabels]:
    sql = "SELECT host, label, set_by, set_at FROM host_labels"
    args: tuple[str, ...] = ()
    if host is not None:
        sql += " WHERE host = ?"
        args = (host,)
    found: dict[str, list[tuple[str, str, str]]] = {}
    for r in db.execute(sql + " ORDER BY host, label", args):  # type: ignore[attr-defined]
        found.setdefault(r["host"], []).append((r["label"], r["set_by"], r["set_at"]))
    out: dict[str, HostLabels] = {}
    for name, rows in found.items():
        last = max(rows, key=lambda r: r[2])
        out[name] = HostLabels(
            name, tuple(r[0] for r in rows), datetime.fromisoformat(last[2]), last[1]
        )
    if host is not None:
        row = db.execute(  # type: ignore[attr-defined]
            "SELECT ts, actor FROM host_events WHERE host = ? ORDER BY id DESC LIMIT 1", (host,)
        ).fetchone()
        have = out.get(host, HostLabels(host, ()))
        if row is not None:
            out[host] = HostLabels(
                host, have.labels, datetime.fromisoformat(row["ts"]), row["actor"]
            )
    return out


def host_labels(store: Store) -> dict[str, HostLabels]:
    """The labels of every host that has any, by host name."""
    with store.read() as db:
        return _read(db)


def labels_of(store: Store, host: str) -> HostLabels:
    with store.read() as db:
        return _read(db, host).get(host, HostLabels(host, ()))


def label_events(store: Store, host: str) -> list[dict[str, object]]:
    with store.read() as db:
        return [
            {
                "ts": datetime.fromisoformat(r["ts"]),
                "actor": r["actor"],
                "what": r["what"],
                "old": json.loads(r["old_json"]),
                "new": json.loads(r["new_json"]),
            }
            for r in db.execute("SELECT * FROM host_events WHERE host = ? ORDER BY id", (host,))
        ]


def set_host_labels(
    store: Store,
    host: str,
    *,
    add: Sequence[str] = (),
    remove: Sequence[str] = (),
    replace: Sequence[str] | None = None,
    actor: str,
    guard: LabelGuard | None = None,
) -> LabelChange:
    """Add and remove labels of ``host``, or set them all (``replace``). A label both added and
    removed is refused. Nothing is written when the labels stay the same."""
    for label in (*add, *remove, *(replace or ())):
        check_label(label)
    both = set(add) & set(remove)
    if both:
        raise MachinesError(f"label {sorted(both)[0]!r} is both added and removed")
    now = store.clock()
    with store.transaction() as db:
        have = _read(db, host).get(host, HostLabels(host, ()))
        if guard is not None:
            guard(have)
        old = have.labels
        wanted = set(replace) if replace is not None else (set(old) | set(add)) - set(remove)
        new = tuple(sorted(wanted))
        if len(new) > MAX_LABELS:
            raise MachinesError(f"a host has at most {MAX_LABELS} labels")
        if new == old:
            return LabelChange(host, old, new, False, have.changed_at)
        db.execute("DELETE FROM host_labels WHERE host = ?", (host,))
        db.executemany(
            "INSERT INTO host_labels (host, label, set_by, set_at) VALUES (?, ?, ?, ?)",
            [(host, label, actor, _stamp(now)) for label in new],
        )
        db.execute(
            "INSERT INTO host_events (host, ts, actor, what, old_json, new_json)"
            " VALUES (?, ?, ?, 'labels', ?, ?)",
            (host, _stamp(now), actor, json.dumps(list(old)), json.dumps(list(new))),
        )
        return LabelChange(host, old, new, True, datetime.fromisoformat(_stamp(now)))


def is_bound(store: Store, queue: str | None) -> bool:
    """Whether the runs submitted now from ``queue`` get :data:`torca.machines.BOUND_TAG`: the
    queue is live and bound to machines. Every submission from a queue (intake, the next run of a
    ticket, the repair of a claim without a run) asks here."""
    if not queue:
        return False
    with store.read() as db:
        row = db.execute(
            "SELECT machines FROM queues WHERE id = ? AND deleted_at IS NULL", (queue,)
        ).fetchone()
    return row is not None and row["machines"] is not None


def envelope(store: Store) -> MachinesEnvelope:
    """What the workers read: every queue (its selectors, or ``None`` for any machine; a deleted
    queue is ``None``) and every host's labels. A worker leaves a marked run of a queue that is not
    listed: it was bound after this was published."""
    with store.read() as db:
        queues = {
            r["id"]: None
            if r["machines"] is None or r["deleted_at"] is not None
            else json.loads(r["machines"])
            for r in db.execute("SELECT id, machines, deleted_at FROM queues ORDER BY id")
        }
        labels = {h: list(v.labels) for h, v in _read(db).items()}
    return MachinesEnvelope(queues=queues, labels=labels)
