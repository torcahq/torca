"""``torca intake``: start a dispatcher pass, or show what one would do (SPEC §7, §8.4)."""

from __future__ import annotations

import dataclasses
import os

from pydantic import Field

from torca.config.load import load_config
from torca.control import NotFound, ViewModel, pauses
from torca.core.intake import default_deps, intake_pass
from torca.plugins import TrackerUnavailable
from torca.prefect_io import INTAKE_DEPLOYMENT, PrefectError, PrefectUnavailable
from torca.redact import redact_model

__all__ = [
    "DryRunView",
    "TicketPlanView",
    "TrackerDown",
    "TriggerView",
    "dry_run",
    "trigger_now",
]


class TrackerDown(Exception):
    """The tracker cannot be read, so there is no plan to show. The command exits 1."""


class TriggerView(ViewModel):
    """The intake run that ``--now`` created."""

    deployment: str
    run_id: str
    run_name: str


class TicketPlanView(ViewModel):
    """One ready ticket: it would start, or it waits for ``reason``."""

    ticket: str
    would_start: bool
    reason: str = ""
    #: The name of the ticket's queue (``docs/ticket-queues.md``), given when the ready tickets are
    #: in more than one queue (one queue says nothing); left out of the JSON otherwise.
    queue: str | None = Field(default=None, exclude_if=lambda v: v is None)


class DryRunView(ViewModel):
    tickets: list[TicketPlanView]


def trigger_now(config_path: str | os.PathLike[str] | None) -> TriggerView:
    """Start a run of the served intake deployment."""
    prefect = pauses.connect(load_config(config_path))
    try:
        run = prefect.trigger(INTAKE_DEPLOYMENT)
    except PrefectUnavailable:
        raise
    except PrefectError as error:
        if "does not exist" not in str(error):
            raise
        raise NotFound(f"{error} (is `torca bridge run` set up and running?)") from error
    return TriggerView(deployment=INTAKE_DEPLOYMENT, run_id=run.id, run_name=run.name)


def _ticket_order(ticket: TicketPlanView) -> tuple[str, int, str]:
    tracker, _, ident = ticket.ticket.partition("/")
    return (tracker, int(ident) if ident.isdigit() else 0, ident)


def dry_run(config_path: str | os.PathLike[str] | None) -> DryRunView:
    """Run one intake pass here without claiming or submitting anything."""
    config = load_config(config_path)
    deps = dataclasses.replace(default_deps(config), prefect=pauses.connect(config))
    # The pass itself answers an unreadable tracker with an empty plan, which would read as
    # "nothing is waiting".
    try:
        deps.tracker.list_ready(1)
    except TrackerUnavailable as error:
        raise TrackerDown(f"tracker {deps.tracker.name} is unavailable: {error}") from error
    plan = intake_pass(deps, dry_run=True)
    tickets = [
        TicketPlanView(
            ticket=f"{c.item.ref.tracker}/{c.item.ref.id}",
            would_start=True,
            queue=plan.queue_of.get(c.item.ref),
        )
        for c in plan.selected
    ]
    tickets += [
        TicketPlanView(
            ticket=f"{ref.tracker}/{ref.id}",
            would_start=False,
            reason=reason,
            queue=plan.queue_of.get(ref),
        )
        for ref, reason in plan.waiting.items()
    ]
    if len({q for q in plan.queue_of.values()}) < 2:
        tickets = [t.model_copy(update={"queue": None}) for t in tickets]
    return redact_model(DryRunView(tickets=sorted(tickets, key=_ticket_order)))
