"""What changed since a cursor: the changes a caller acts on, oldest first (``changes_since``).

The cursor is opaque text that holds the newest ``events`` id and the newest ``ticket_events`` id
the caller has seen. Both ids only grow, so a page never loses or repeats a row, also when two
rows have the same time: the order of a page is (time, table, id) and the cursor moves each table
forward by whole rows. Nothing is stored for the caller: the cursor is all the state there is.

Only what a caller acts on is a change. :data:`CHANGE_TABLE` is the whole mapping from the rows to
the kinds; ``docs/mcp.md`` lists the same table.

A wait polls with one ``SELECT`` of two ``MAX(id)`` (a primary key lookup) about once a second and
opens a connection only for the length of each poll, never across the wait.
"""

import base64
import binascii
import json
import sqlite3
import threading
import time
import zlib
from collections.abc import Collection
from datetime import datetime

from pydantic import ConfigDict, Field

from torca import queue_store
from torca.control import ControlError, ViewModel
from torca.control import tickets as tickets_control
from torca.redact import redact
from torca.store import Store
from torca.ticket_find import queue_expression

__all__ = [
    "CHANGE_TABLE",
    "LIMIT_DEFAULT",
    "LIMIT_MAX",
    "POLL_S",
    "WAIT_MAX_S",
    "Change",
    "ChangesView",
    "changes_since",
    "decode_cursor",
    "encode_cursor",
]

LIMIT_DEFAULT = 50
LIMIT_MAX = 200
WAIT_MAX_S = 50
#: Seconds between two polls of the store while waiting.
POLL_S = 1.0
#: Tickets named in one ``tickets`` filter, at most.
TICKETS_MAX = 500

#: (table, what the row is, kind of the change). The rows of ``ticket_events`` are told by the
#: state they moved a ticket to (``data.to``) and, for ``requeued`` and ``approved``, from.
CHANGE_TABLE: tuple[tuple[str, str, str], ...] = (
    ("ticket_events", "state event with no `from` (a held ticket was made)", "added"),
    ("events", "`ticket.added`: a ready ticket was made (written by the store itself)", "added"),
    ("ticket_events", "state/release event held → ready", "approved"),
    ("ticket_events", "state/release event → held", "held"),
    ("events", "`job.submitted`: a run was handed to a host", "started"),
    ("ticket_events", "state/release event → in_review", "in_review"),
    ("ticket_events", "state/release event → done", "done"),
    ("ticket_events", "state/release event → blocked", "blocked"),
    ("ticket_events", "state/release event → cancelled", "cancelled"),
    (
        "ticket_events",
        "state/release event → ready from a state but held (not a claim handed back)",
        "requeued",
    ),
    ("ticket_events", "state/release event → retry", "retry"),
    ("ticket_events", "`link` event with an address: a pull request was linked", "pull_request"),
)

_TO_KIND = {
    "held": "held",
    "in_review": "in_review",
    "done": "done",
    "blocked": "blocked",
    "cancelled": "cancelled",
    "retry": "retry",
}
_EVENT_KINDS = {"job.submitted": "started", "ticket.added": "added"}
_TO_STATES = ("ready", *_TO_KIND)
_PREFIX = "c1"


class Change(ViewModel):
    """One change. Every field is always there; ``None`` when not known or not meant."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    at: datetime
    ticket: int | None
    external_ref: str | None
    kind: str
    #: The state before and after, for a change of state; ``None`` otherwise. Dumped as ``from``.
    from_: str | None = Field(alias="from")
    to: str | None
    #: The note or address that came with the change. Written by others: quote it.
    text: str | None


class ChangesView(ViewModel):
    cursor: str
    more: bool
    changes: list[Change]


def encode_cursor(events_id: int, ticket_events_id: int) -> str:
    """The opaque cursor for the two ids."""
    body = f"{events_id}.{ticket_events_id}"
    check = zlib.crc32(body.encode()) & 0xFFFFFFFF
    return (
        f"{_PREFIX}.{base64.urlsafe_b64encode(f'{body}.{check:x}'.encode()).decode().rstrip('=')}"
    )


def _bad_cursor(why: str) -> ControlError:
    return ControlError(
        f"the cursor {why}: call changes_since again without a cursor to start from now"
    )


def decode_cursor(cursor: str) -> tuple[int, int]:
    """The ``(events id, ticket_events id)`` of a cursor; :class:`ControlError` if damaged."""
    prefix, _, rest = cursor.strip().partition(".")
    if prefix != _PREFIX or not rest:
        raise _bad_cursor("is not one this server gave")
    try:
        text = base64.urlsafe_b64decode(rest + "=" * (-len(rest) % 4)).decode("ascii")
        first, second, check = text.split(".")
        ids = (int(first), int(second))
        ok = int(check, 16) == zlib.crc32(f"{first}.{second}".encode()) & 0xFFFFFFFF
    except (ValueError, binascii.Error):
        raise _bad_cursor("is damaged") from None
    if not ok or min(ids) < 0 or str(ids[0]) != first or str(ids[1]) != second:
        raise _bad_cursor("is damaged")
    return ids


class _Filter:
    """The one filter as SQL: ``ticket_id IN (SELECT t.id FROM tickets t WHERE ...)``."""

    def __init__(
        self, prefix: str, prefix_params: list[object], where: str, params: list[object]
    ) -> None:
        self.prefix = prefix
        self.prefix_params = prefix_params
        self.where = where
        self.params = params

    def clause(self, column: str) -> str:
        if self.where == "1":
            return "1"
        # ``where`` is built from constants in :func:`_filter`; values are parameters.
        return f"{column} IN (SELECT t.id FROM tickets t WHERE {self.where})"  # noqa: S608


def _names(names: Collection[str]) -> str:
    ordered = sorted(names)
    return ", ".join(ordered[:30]) + (
        f", and {len(ordered) - 30} more" if len(ordered) > 30 else ""
    )


def _filter(
    ctx: tickets_control._Context,
    tickets: Collection[int] | None,
    group: str | None,
    queue: str | None,
    repo: str | None,
    batch: str | None,
) -> _Filter:
    given = [
        n
        for n, v in (
            ("tickets", tickets),
            ("group", group),
            ("queue", queue),
            ("repo", repo),
            ("batch", batch),
        )
        if v is not None
    ]
    if len(given) > 1:
        raise ControlError(
            f"give one filter, not {len(given)} ({', '.join(given)}): "
            "call again with one of tickets, group, queue, repo or batch, "
            "or with none for every ticket"
        )
    if tickets is not None:
        ids = sorted({int(i) for i in tickets})
        if not ids:
            raise ControlError("tickets is empty: name at least one ticket id, or leave it out")
        if len(ids) > TICKETS_MAX:
            raise ControlError(f"tickets names {len(ids)} ids; name at most {TICKETS_MAX}")
        return _Filter("", [], "t.id IN (SELECT value FROM json_each(?))", [json.dumps(ids)])
    if group is not None:
        return _Filter("", [], "t.grp = ?", [group])
    if batch is not None:
        return _Filter("", [], "t.batch = ?", [batch])
    if repo is not None:
        if repo not in ctx.config.projects:
            raise ControlError(
                f"no repository {repo!r}; valid repositories: "
                f"{_names(ctx.config.projects) or 'none yet'}"
            )
        return _Filter("", [], "t.project = ?", [repo])
    if queue is not None:
        with tickets_control._errors():
            try:
                found, _old = queue_store.find_queue(ctx.store, queue)
            except queue_store.QueueNotFound:
                names = [q.name for q in queue_store.list_queues(ctx.store)]
                raise ControlError(
                    f"no queue {queue!r}; valid queues: {_names(names) or 'none yet'}"
                ) from None
        cte, cte_params, expression, expression_params = queue_expression(
            {n: p.route for n, p in ctx.config.projects.items() if p.route},
            ctx.config.defaults.route,
        )
        return _Filter(
            f"WITH {cte} ", cte_params, f"{expression} = ?", [*expression_params, found.id]
        )
    return _Filter("", [], "1", [])


def _maxima(db: sqlite3.Connection) -> tuple[int, int]:
    row = db.execute(
        "SELECT (SELECT COALESCE(MAX(id), 0) FROM events),"
        " (SELECT COALESCE(MAX(id), 0) FROM ticket_events)"
    ).fetchone()
    return int(row[0]), int(row[1])


def _kind_of_state(data: dict[str, object]) -> str | None:
    to, before = data.get("to"), data.get("from")
    if not isinstance(to, str):
        return None
    if to == "ready" and before == "claimed" and data.get("counted") == "none":
        return None  # intake handed a deferred claim back: the caller never saw a start
    if before is None:
        return "added"
    if to == "ready":
        return "approved" if before == "held" else "requeued"
    return _TO_KIND.get(to)


def _rows(
    db: sqlite3.Connection, flt: _Filter, after: tuple[int, int], top: tuple[int, int], limit: int
) -> tuple[list[tuple[str, str, int, Change]], tuple[bool, bool]]:
    """Candidates of both tables, each by id, at most ``limit + 1`` of each, with ``(ts, table,
    id, change)``; and whether each table gave all it had up to ``top``."""
    marks = ", ".join("?" * len(_TO_STATES))
    # The text is built from constants; every value is a parameter.
    sql_events = (
        f"{flt.prefix}SELECT e.id, e.ts, e.type, e.ticket_id, e.data_json, t.external_ref"  # noqa: S608
        " FROM events e LEFT JOIN tickets t ON t.id = e.ticket_id"
        f" WHERE e.id > ? AND e.id <= ? AND e.type IN ({', '.join('?' * len(_EVENT_KINDS))})"
        f" AND e.ticket_id IS NOT NULL AND {flt.clause('e.ticket_id')} ORDER BY e.id LIMIT ?"
    )
    sql_tickets = (
        f"{flt.prefix}SELECT e.id, e.ts, e.kind, e.ticket_id, e.body, e.data_json, t.external_ref"  # noqa: S608
        " FROM ticket_events e LEFT JOIN tickets t ON t.id = e.ticket_id"
        " WHERE e.id > ? AND e.id <= ? AND ((e.kind = 'link' AND e.body <> '')"
        " OR (e.kind IN ('state', 'release')"
        f" AND json_extract(e.data_json, '$.to') IN ({marks}))"
        # An intake hand-back (claimed -> ready, nothing counted) is no change. Drop it here, so it
        # never fills a page and stalls the cursor.
        " AND NOT (json_extract(e.data_json, '$.to') = 'ready'"
        " AND json_extract(e.data_json, '$.from') = 'claimed'"
        " AND json_extract(e.data_json, '$.counted') = 'none'))"
        f" AND {flt.clause('e.ticket_id')} ORDER BY e.id LIMIT ?"
    )
    out: list[tuple[str, str, int, Change]] = []
    events = db.execute(
        sql_events,
        [*flt.prefix_params, after[0], top[0], *_EVENT_KINDS, *flt.params, limit + 1],
    ).fetchall()
    for r in events:
        out.append(
            (
                r["ts"],
                "a",
                r["id"],
                Change(
                    at=datetime.fromisoformat(r["ts"]),
                    ticket=r["ticket_id"],
                    external_ref=_ref(r["external_ref"]),
                    kind=_EVENT_KINDS[r["type"]],
                    **{"from": None},
                    to=None,
                    text=None,
                ),
            )
        )
    tickets = db.execute(
        sql_tickets,
        [*flt.prefix_params, after[1], top[1], *_TO_STATES, *flt.params, limit + 1],
    ).fetchall()
    for r in tickets:
        data = json.loads(r["data_json"])
        if r["kind"] == "link":
            kind, before, to, text = "pull_request", None, None, r["body"]
        else:
            kind = _kind_of_state(data) or ""
            before, to, text = data.get("from"), data.get("to"), r["body"]
        if not kind:
            continue
        out.append(
            (
                r["ts"],
                "b",
                r["id"],
                Change(
                    at=datetime.fromisoformat(r["ts"]),
                    ticket=r["ticket_id"],
                    external_ref=_ref(r["external_ref"]),
                    kind=kind,
                    **{"from": before},
                    to=to,
                    text=redact(text) if text else None,
                ),
            )
        )
    return out, (len(events) <= limit, len(tickets) <= limit)


def _ref(value: str | None) -> str | None:
    return None if value is None else redact(value)


def read_page(
    store: Store, flt: _Filter, cursor: tuple[int, int], limit: int
) -> tuple[ChangesView, bool]:
    """One page after ``cursor`` (a short read, closed before it returns), and whether there is
    anything to return or the cursor moved."""
    with store.read() as db:
        top = _maxima(db)
        if top[0] < cursor[0] or top[1] < cursor[1]:
            raise _bad_cursor("is from another store or a store that was rebuilt")
        if top == cursor:
            return ChangesView(cursor=encode_cursor(*cursor), more=False, changes=[]), False
        rows, complete = _rows(db, flt, cursor, top, limit)
    # A page is the first ``limit`` of the rows in (time, table, id) order. Per table the order is
    # that of the id, so the rows taken from one table are always its first ones.
    rows.sort(key=lambda r: (r[0], r[1], r[2]))
    # Make the order within a table follow the id even if a clock stepped back.
    last: dict[str, str] = {}
    fixed = []
    for ts, table, rid, change in sorted(rows, key=lambda r: (r[1], r[2])):
        ts = max(ts, last.get(table, ts))
        last[table] = ts
        fixed.append((ts, table, rid, change))
    fixed.sort(key=lambda r: (r[0], r[1], r[2]))
    taken, rest = fixed[:limit], fixed[limit:]
    ids = [cursor[0], cursor[1]]
    for _ts, table, rid, _c in taken:
        index = 0 if table == "a" else 1
        ids[index] = max(ids[index], rid)
    left = {t for _ts, t, _i, _c in rest}
    # A table with nothing left over has been read up to ``top``, rows that match nothing too.
    if "a" not in left and complete[0]:
        ids[0] = top[0]
    if "b" not in left and complete[1]:
        ids[1] = top[1]
    more = bool(rest) or not all(complete)
    view = ChangesView(
        cursor=encode_cursor(ids[0], ids[1]), more=more, changes=[c for _t, _a, _i, c in taken]
    )
    return view, True


def changes_since(
    config_path: str | None,
    *,
    cursor: str | None = None,
    tickets: Collection[int] | None = None,
    group: str | None = None,
    queue: str | None = None,
    repo: str | None = None,
    batch: str | None = None,
    limit: int = LIMIT_DEFAULT,
    wait_s: int = 0,
    stop: threading.Event | None = None,
    poll_s: float = POLL_S,
) -> ChangesView:
    """The changes after ``cursor``, oldest first, at most ``limit``; ``more`` says there are more.

    Without ``cursor`` nothing is returned but the cursor of now. With ``wait_s`` (0 to 50) the call
    returns as soon as there is a change, else after that time with no changes and a cursor that
    is valid. ``stop``, once set, ends the wait early (a client that went away). One filter at
    most. Raises :class:`ControlError` for a bad argument or cursor, saying what to do.
    """
    if not 1 <= limit <= LIMIT_MAX:
        raise ControlError(f"limit must be from 1 to {LIMIT_MAX}; got {limit}")
    if not 0 <= wait_s <= WAIT_MAX_S:
        raise ControlError(f"wait_s must be from 0 to {WAIT_MAX_S}; got {wait_s}")
    ctx = tickets_control._open(config_path)
    flt = _filter(ctx, tickets, group, queue, repo, batch)
    stopper = stop or threading.Event()
    with tickets_control._errors():
        if cursor is None:
            with ctx.store.read() as db:
                current = _maxima(db)
            position = current
            first = ChangesView(cursor=encode_cursor(*current), more=False, changes=[])
            if wait_s == 0:
                return first
        else:
            position = decode_cursor(cursor)
            first, _changed = read_page(ctx.store, flt, position, limit)
            if first.changes or wait_s == 0:
                return first
            position = decode_cursor(first.cursor)
        deadline = time.monotonic() + wait_s
        view = first
        while True:
            left = deadline - time.monotonic()
            if left <= 0 or stopper.wait(min(poll_s, left)):
                return ChangesView(cursor=encode_cursor(*position), more=view.more, changes=[])
            view, _changed = read_page(ctx.store, flt, position, limit)
            position = decode_cursor(view.cursor)
            if view.changes:
                return view
