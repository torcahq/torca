"""``torca events``: read the history out of the Bridge store."""

import heapq
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, Literal

from torca import paths
from torca.config.load import load_config
from torca.control import NotFound, ViewModel
from torca.redact import redact_model
from torca.store import DB_NAME, Store

StrPath = str | os.PathLike[str]

# Both queries give the same columns. Stored times are fixed-width UTC strings, so text order is
# time order. A filter that is NULL is off.
_QUERIES = {
    "events": (
        "SELECT e.ts, e.id, e.type AS kind, e.ticket_id, e.job_key, NULL AS body, e.data_json,"
        " t.created_by FROM events e LEFT JOIN tickets t ON t.id = e.ticket_id"
        " WHERE (:since IS NULL OR e.ts >= :since) AND (:ticket IS NULL OR e.ticket_id = :ticket)"
        " AND (:kind IS NULL OR e.type = :kind) ORDER BY e.ts, e.id"
    ),
    "ticket_events": (
        "SELECT e.ts, e.id, e.kind, e.ticket_id, NULL AS job_key, e.body, e.data_json,"
        " t.created_by FROM ticket_events e JOIN tickets t ON t.id = e.ticket_id"
        " WHERE (:since IS NULL OR e.ts >= :since) AND (:ticket IS NULL OR e.ticket_id = :ticket)"
        " AND (:kind IS NULL OR e.kind = :kind) ORDER BY e.ts, e.id"
    ),
}


class ExportedEvent(ViewModel):
    """One row of ``events`` or ``ticket_events``."""

    ts: datetime
    table: Literal["events", "ticket_events"]
    id: int
    #: ``events.type`` or ``ticket_events.kind``.
    kind: str
    ticket_id: int | None
    job_key: str | None
    #: Who did it, where the row records that.
    source: str | None
    #: Who added the row's ticket.
    created_by: str | None
    body: str | None
    data: dict[str, Any]


class EventExportView(ViewModel):
    """``events export``, oldest first."""

    events: list[ExportedEvent]


def _matches(actor: str, event: ExportedEvent) -> bool:
    return any(
        name is not None and (name == actor or (actor.endswith(":") and name.startswith(actor)))
        for name in (event.source, event.created_by)
    )


def _rows(
    store: Store, table: Literal["events", "ticket_events"], params: dict[str, Any]
) -> Iterator[ExportedEvent]:
    with store.read() as db:
        for row in db.execute(_QUERIES[table], params):
            data = json.loads(row["data_json"])
            source = data.get("source")
            yield ExportedEvent(
                ts=datetime.fromisoformat(row["ts"]),
                table=table,
                id=row["id"],
                kind=row["kind"],
                ticket_id=row["ticket_id"],
                job_key=row["job_key"],
                source=None if source is None else str(source),
                created_by=row["created_by"],
                body=row["body"],
                data=data,
            )


def export(
    config_path: StrPath | None,
    *,
    since: datetime | None = None,
    ticket: int | None = None,
    kind: str | None = None,
    actor: str | None = None,
) -> EventExportView:
    """Both histories merged by time. The filters combine; ``since`` needs a time zone.

    ``actor`` matches ``source`` or ``created_by``: exactly, or as a prefix if it ends in ``:``.
    Raises :class:`NotFound` when there is no store yet.
    """
    cfg = load_config(config_path)
    path = paths.data_dir(cfg.bridge.data_dir) / DB_NAME
    if not path.is_file():
        raise NotFound(f"there is no store at {path}")
    store = Store(path)
    params = {
        # The format of the stored times.
        "since": since and since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "ticket": ticket,
        "kind": kind,
    }
    merged = heapq.merge(
        _rows(store, "events", params),
        _rows(store, "ticket_events", params),
        key=lambda e: e.ts,
    )
    events = [e for e in merged if actor is None or _matches(actor, e)]
    return redact_model(EventExportView(events=events))
