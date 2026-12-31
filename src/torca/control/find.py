"""Find tickets: short rows, counts per state and a page, all read by SQL (``mcp`` tool
``tickets_find``; the CLI can use it too)."""

from collections.abc import Collection, Iterable
from datetime import datetime

from torca import queue_store, ticket_find
from torca.control import ControlError, ViewModel
from torca.control import tickets as tickets_control
from torca.model import ItemState
from torca.redact import redact_model

LIMIT_DEFAULT = 20
LIMIT_MAX = 100
#: A title longer than this is cut in a short row; ``ticket show`` gives all of it.
TITLE_MAX = 200
_NAMES_SHOWN = 30


class TicketRow(ViewModel):
    """One short row. Every field is always there; ``None`` when unknown."""

    id: int
    title: str
    state: ItemState
    repo: str
    queue: str | None
    group: str | None
    external_ref: str | None
    priority: int
    pr_url: str | None
    updated_at: datetime
    delivers: str = "change"
    verdict: str | None = None


class TicketPage(ViewModel):
    total: int
    #: Tickets per state for the same filter without ``state``; every state is there.
    counts: dict[str, int]
    tickets: list[TicketRow]
    #: ``offset`` for the next call; ``None`` on the last page.
    next_offset: int | None


def _names(names: Iterable[str]) -> str:
    ordered = sorted(names)
    shown = ", ".join(ordered[:_NAMES_SHOWN])
    return shown + (
        f", and {len(ordered) - _NAMES_SHOWN} more" if len(ordered) > _NAMES_SHOWN else ""
    )


def _short(title: str) -> str:
    return title if len(title) <= TITLE_MAX else title[: TITLE_MAX - 1] + "…"


def find_tickets(
    config_path: str | None,
    *,
    states: Collection[str] = (),
    repo: str | None = None,
    queue: str | None = None,
    group: str | None = None,
    external_ref: str | None = None,
    branch: str | None = None,
    pr: str | int | None = None,
    batch: str | None = None,
    limit: int = LIMIT_DEFAULT,
    offset: int = 0,
    order: str = "updated",
    check_repo: bool = True,
) -> TicketPage:
    """A page of tickets, newest change first (``order="priority"``: the line order).

    The filters combine. ``pr`` is a pull request URL or a number; a number needs ``repo``.
    Raises :class:`ControlError` for an unknown state, repository or queue (naming the valid
    ones), a ``limit`` outside 1 to 100, a negative ``offset`` or a ``pr`` number without
    ``repo``. ``check_repo=False`` lets an unknown ``repo`` match nothing, as ``ticket list`` does.
    """
    if not 1 <= limit <= LIMIT_MAX:
        raise ControlError(f"limit must be from 1 to {LIMIT_MAX}; got {limit}")
    if offset < 0:
        raise ControlError(f"offset must be 0 or more; got {offset}; use next_offset of the answer")
    try:
        wanted = [ItemState(s) for s in states]
    except ValueError:
        valid = ", ".join(s.value for s in ItemState)
        raise ControlError(f"unknown state; valid states: {valid}") from None
    pr_url: str | None = None
    pr_number: int | None = None
    if pr is not None:
        text = str(pr).strip().removeprefix("#")
        if text.isdecimal():
            if repo is None:
                raise ControlError(
                    "a pull request number needs repo: give repo as well, or the whole pull "
                    "request URL as pr"
                )
            pr_number = int(text)
        else:
            pr_url = text.rstrip("/")
    ctx = tickets_control._open(config_path)
    config = ctx.config
    if repo is not None and check_repo and repo not in config.projects:
        raise ControlError(
            f"no repository {repo!r}; valid repositories: {_names(config.projects) or 'none yet'}"
        )
    queue_id: str | None = None
    with tickets_control._errors():
        if queue is not None:
            try:
                found, _old = queue_store.find_queue(ctx.store, queue)
            except queue_store.QueueNotFound:
                names = [q.name for q in queue_store.list_queues(ctx.store)]
                raise ControlError(
                    f"no queue {queue!r}; valid queues: {_names(names) or 'none yet'}"
                ) from None
            queue_id = found.id
        result = ticket_find.find(
            ctx.store,
            states=wanted,
            project=repo,
            queue_id=queue_id,
            project_routes={n: p.route for n, p in config.projects.items() if p.route},
            default_route=config.defaults.route,
            group=group,
            external_ref=external_ref,
            branch=branch,
            pr_url=pr_url,
            pr_number=pr_number,
            batch=batch,
            order=order,
            limit=limit,
            offset=offset,
        )
        queue_names = {q.id: q.name for q in queue_store.list_queues(ctx.store, deleted=True)}
    rows = [
        TicketRow(
            id=r.id,
            title=_short(r.title),
            state=r.state,
            repo=r.project,
            queue=queue_names.get(r.queue_id) if r.queue_id else None,
            group=r.group,
            external_ref=r.external_ref,
            priority=r.priority,
            pr_url=r.pr_url,
            updated_at=r.updated_at,
            delivers=r.delivers,
            verdict=r.verdict,
        )
        for r in result.rows
    ]
    end = offset + len(rows)
    return redact_model(
        TicketPage(
            total=result.total,
            counts={s.value: n for s, n in result.counts.items()},
            tickets=rows,
            next_offset=end if end < result.total else None,
        )
    )
