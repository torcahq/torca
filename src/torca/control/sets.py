"""``torca group`` and ``torca release``: the progress and cost of the tickets that share a name.

A set is nothing but its tickets: it appears when a ticket names it, and nothing creates, nests or
orders sets. The counts therefore cover only the tickets torca has; the tracker they came from may
have more.
"""

from collections import defaultdict
from datetime import datetime
from typing import Literal

from torca.config.load import load_config
from torca.control import NotFound, ViewModel
from torca.control.tickets import TicketView, _errors, list_tickets
from torca.model import ItemState
from torca.redact import redact_model
from torca.store import Store, Ticket

SetKind = Literal["group", "release"]

_ENDED = (ItemState.DONE, ItemState.CANCELLED)


class SetView(ViewModel):
    """One group or release. ``done`` of ``total`` tickets are done; ``cancelled`` ones are apart
    from both."""

    kind: SetKind
    key: str
    projects: list[str]
    done: int
    total: int
    cancelled: int
    #: Tickets by state, only the states that occur.
    states: dict[str, int]
    #: What all its tickets cost, the cancelled ones too; ``None`` when no cost is known.
    cost_usd: float | None
    #: How many tickets have a known cost.
    costed: int
    #: Pull requests of the tickets that are neither done nor cancelled.
    open_prs: list[str]
    updated_at: datetime


class SetListView(ViewModel):
    sets: list[SetView]


class SetDetailView(SetView):
    tickets: list[TicketView]


def _view(kind: SetKind, key: str, tickets: list[Ticket]) -> SetView:
    states = {s.value: n for s in ItemState if (n := sum(t.state is s for t in tickets))}
    cancelled = states.get(ItemState.CANCELLED.value, 0)
    costs = [t.cost_usd for t in tickets if t.cost_usd is not None]
    return SetView(
        kind=kind,
        key=key,
        projects=sorted({t.project for t in tickets}),
        done=states.get(ItemState.DONE.value, 0),
        total=len(tickets) - cancelled,
        cancelled=cancelled,
        states=states,
        cost_usd=sum(costs) if costs else None,
        costed=len(costs),
        open_prs=sorted({t.pr_url for t in tickets if t.pr_url and t.state not in _ENDED}),
        updated_at=max(t.updated_at for t in tickets),
    )


def list_sets(config_path: str | None, kind: SetKind, project: str | None = None) -> SetListView:
    """Every set, the last changed first. ``project`` counts only that project's tickets."""
    config = load_config(config_path)
    found: defaultdict[str, list[Ticket]] = defaultdict(list)
    with _errors():
        for ticket in Store.in_data_dir(config.bridge.data_dir).list_tickets():
            key = ticket.group if kind == "group" else ticket.release
            if key is not None and project in (None, ticket.project):
                found[key].append(ticket)
    views = [_view(kind, key, tickets) for key, tickets in sorted(found.items())]
    views.sort(key=lambda v: v.updated_at, reverse=True)
    return redact_model(SetListView(sets=views))


def show_set(config_path: str | None, kind: SetKind, key: str) -> SetDetailView:
    """One set with its tickets; :class:`NotFound` when no ticket names it."""
    config = load_config(config_path)
    with _errors():
        every = Store.in_data_dir(config.bridge.data_dir).list_tickets()
    tickets = [t for t in every if (t.group if kind == "group" else t.release) == key]
    if not tickets:
        raise NotFound(f"no ticket names the {kind} {key}")
    listed = (
        list_tickets(config_path, group=key)
        if kind == "group"
        else list_tickets(config_path, release=key)
    )
    summary = _view(kind, key, tickets)
    return redact_model(SetDetailView(**summary.model_dump(), tickets=listed.tickets))
