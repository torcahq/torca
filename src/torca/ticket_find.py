"""Find tickets with the filters, the counts and the page done by SQLite, never in Python.

A caller that wants a page of a few tickets out of thousands must not read them all: the filter,
the per-state counts, the order and the ``LIMIT`` are one query each. The queue of a ticket is
decided as :meth:`torca.queue_store.QueueMap.of` does (see :func:`queue_expression`).
"""

import sqlite3
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime

from torca.model import ItemState
from torca.queue_store import FINISHED_STATES
from torca.store import TICKET_ORDER, Store

#: The columns of a short row, in the order of the SELECT below.
_COLUMNS = (
    "t.id, t.title, t.state, t.project, t.grp, t.external_ref, t.priority, t.pr_url, t.updated_at,"
    " t.delivers, t.verdict"
)


@dataclass(frozen=True, slots=True)
class Row:
    """One ticket as the short list shows it."""

    id: int
    title: str
    state: ItemState
    project: str
    group: str | None
    external_ref: str | None
    priority: int
    pr_url: str | None
    updated_at: datetime
    #: The id of the queue the ticket is in; ``None`` while the store has no default queue.
    queue_id: str | None
    delivers: str = "change"
    verdict: str | None = None


@dataclass(frozen=True, slots=True)
class Found:
    """A page: ``total`` rows match, ``counts`` is per state without the state filter."""

    total: int
    counts: dict[ItemState, int]
    rows: list[Row]


def queue_expression(
    project_routes: Mapping[str, str], default_route: str
) -> tuple[str, list[object], str, list[object]]:
    """``(cte, cte params, expression, expression params)``: the expression is the id of a
    ticket's queue, or NULL while there is no default queue.

    The same order as :func:`torca.queues.pick_queue`: the queue a person moved the ticket to, its
    project's stored queue, the oldest live queue made for its route, the default queue; a
    deleted queue counts as absent, except for its finished tickets, which stay in it.
    The route is the ticket's own, else its project's (from the
    configuration), else the default one.
    """
    live = "(SELECT id FROM queues WHERE deleted_at IS NULL)"
    finished = ", ".join(f"'{state.value}'" for state in FINISHED_STATES)
    routes = list(project_routes.items())
    if routes:
        values = ", ".join("(?, ?)" for _ in routes)
        cte = f"proute(project, route) AS (VALUES {values})"
        cte_params: list[object] = [x for pair in routes for x in pair]
    else:
        cte = "proute(project, route) AS (SELECT NULL, NULL WHERE 0)"
        cte_params = []
    expression = (
        "COALESCE((SELECT q.queue_id FROM ticket_queues q WHERE q.ticket_id = t.id"  # noqa: S608
        f" AND (q.queue_id IN {live} OR (t.state IN ({finished})"
        " AND q.queue_id IN (SELECT id FROM queues)))),"
        " (SELECT q.queue_id FROM project_queues q WHERE q.project = t.project"
        f" AND q.queue_id IN {live}),"
        " (SELECT r.id FROM queues r WHERE r.deleted_at IS NULL AND r.route = COALESCE("
        "json_extract(t.overrides_json, '$.route'),"
        " (SELECT p.route FROM proute p WHERE p.project = t.project), ?)"
        " ORDER BY r.created_at LIMIT 1),"
        " (SELECT d.id FROM queues d WHERE d.deleted_at IS NULL AND d.is_default = 1 LIMIT 1))"
    )
    return cte, cte_params, expression, [default_route]


def find(
    store: Store,
    *,
    states: Collection[ItemState] = (),
    project: str | None = None,
    queue_id: str | None = None,
    project_routes: Mapping[str, str] | None = None,
    default_route: str = "",
    group: str | None = None,
    external_ref: str | None = None,
    branch: str | None = None,
    pr_url: str | None = None,
    pr_number: int | None = None,
    batch: str | None = None,
    order: str = "updated",
    limit: int,
    offset: int = 0,
) -> Found:
    """The page of tickets that match every filter given.

    ``pr_url`` is the whole address; ``pr_number`` the number at its end (``/pull/N``,
    ``/pulls/N`` or ``/merge_requests/N``, with or without a trailing ``/``, the way a forge
    writes it). ``order`` is ``updated`` (newest change first) or ``priority`` (the line
    order). ``queue_id`` needs ``project_routes`` (the route of each configured project) and
    the ``default_route`` of the configuration.
    """
    where: list[str] = []
    params: list[object] = []
    cte, prefix_params, expression, expression_params = queue_expression(
        project_routes or {}, default_route
    )
    prefix = f"WITH {cte} "
    for column, value in (
        ("t.project", project),
        ("t.grp", group),
        ("t.external_ref", external_ref),
        ("t.branch", branch),
        ("t.batch", batch),
    ):
        if value is not None:
            where.append(f"{column} = ?")
            params.append(value)
    if pr_url is not None:  # a stored address may end in "/"
        where.append("rtrim(t.pr_url, '/') = ?")
        params.append(pr_url.rstrip("/"))
    if pr_number is not None:  # GLOB: "_" is no wildcard; the number is an int
        number = int(pr_number)
        where.append("(" + " OR ".join(["rtrim(t.pr_url, '/') GLOB ?"] * 3) + ")")
        params += [f"*/pull/{number}", f"*/pulls/{number}", f"*/merge_requests/{number}"]
    if queue_id is not None:
        where.append(f"{expression} = ?")
        params += [*expression_params, queue_id]
    base = " AND ".join(where) or "1"
    state_where, state_params = base, list(params)
    if states:
        state_where += f" AND t.state IN ({', '.join('?' * len(states))})"
        state_params += [ItemState(s).value for s in states]
    sequence = "t.updated_at DESC, t.id DESC" if order == "updated" else TICKET_ORDER
    # `base`, `state_where` and `sequence` are built from constants above; values are parameters.
    with store.read() as db:
        counts = dict.fromkeys(ItemState, 0)
        for r in db.execute(
            f"{prefix}SELECT t.state, COUNT(*) AS n FROM tickets t WHERE {base} GROUP BY t.state",  # noqa: S608
            [*prefix_params, *params],
        ):
            counts[ItemState(r["state"])] = r["n"]
        total = sum(counts[s] for s in set(states)) if states else sum(counts.values())
        rows = _rows(
            db,
            f"{prefix}SELECT {_COLUMNS}, {expression} AS qid FROM tickets t"  # noqa: S608
            f" WHERE {state_where} ORDER BY {sequence} LIMIT ? OFFSET ?",
            [*prefix_params, *expression_params, *state_params, limit, offset],
        )
    return Found(total=total, counts=counts, rows=rows)


def _rows(db: sqlite3.Connection, query: str, params: list[object]) -> list[Row]:
    return [
        Row(
            id=r["id"],
            title=r["title"],
            state=ItemState(r["state"]),
            project=r["project"],
            group=r["grp"],
            external_ref=r["external_ref"],
            priority=r["priority"],
            pr_url=r["pr_url"],
            updated_at=datetime.fromisoformat(r["updated_at"]),
            queue_id=r["qid"],
            delivers=r["delivers"],
            verdict=r["verdict"],
        )
        for r in db.execute(query, params)
    ]
