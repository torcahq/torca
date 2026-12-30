"""What the connector may send: the fields of every record kind and event type (SPEC-R3-UI §4.3).

Everything that leaves the Bridge passes through here, so there is one place to read what is
shared. Each field belongs to a shared section (``state`` is always shared); a field whose section
is not shared is dropped and takes its default (``null``). Every string is redacted with
:mod:`torca.redact` after filtering, whatever the section.

An event type that is not listed is *reduced*: type, time and ids only, no ``data`` (§4.3).
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

from torca.contracts.cloud.base import EventRow, KindData
from torca.merger_model import MergerEventType
from torca.redact import redact_model

__all__ = [
    "EVENT_FIELDS",
    "KIND_FIELDS",
    "allowed_event_data",
    "allowed_kind_fields",
    "reduce_event_row",
    "restrict",
]

STATE = "state"
TICKETS = "tickets"
CONFIG = "config"
LOGS = "logs"

# Field -> shared section, per record kind. A field that is not listed is never sent.
KIND_FIELDS: Mapping[str, Mapping[str, str]] = {
    "host": dict.fromkeys(
        (
            "host",
            "version",
            "report_at",
            "accepting",
            "draining",
            "slots_used",
            "slots_limit",
            "disk_free_gb",
            "disk_total_gb",
            "memory_free_gb",
            "memory_total_gb",
            "guards",
            "runners",
            "capabilities",
            "slots_max",
            "cpu_pct",
            "mem_pct",
            "busy",
            "busy_reason",
            "settings",
            "labels",
        ),
        STATE,
    ),
    "project": {
        "name": STATE,
        "repo": CONFIG,
        "publisher": CONFIG,
        "base_branch": CONFIG,
        "weight": STATE,
        "max_running": STATE,
        "limits": CONFIG,
        "queue": STATE,
        "running": STATE,
        "ready": STATE,
        "held": STATE,
        "set_by": STATE,
        "set_at": STATE,
        "digest": STATE,
    },
    "ticket": {
        **dict.fromkeys(
            (
                "id",
                "project",
                "state",
                "priority",
                "after",
                "batch",
                "runs",
                "attempts",
                "cost_usd",
                "waiting_reason",
                "author",
                "digest",
                "created_at",
                "updated_at",
                "source_system",
                "source_type",
                "queue",
                "band",
                "base",
                "priority_set_by",
                "priority_set_at",
                "follows_tracker",
            ),
            STATE,
        ),
        # The tracker's word is text of the tracker, shared as its other fields are.
        "tracker_priority": TICKETS,
        "title": TICKETS,
        "branch": TICKETS,
        "pr_url": TICKETS,
        "touches": TICKETS,
        "source_id": TICKETS,
        "source_key": TICKETS,
        "source_parent": TICKETS,
        "source_url": TICKETS,
        "source_rev": TICKETS,
        # A group is often the key of the source's parent, so it is shared no wider than that.
        "group": TICKETS,
        "release": TICKETS,
    },
    "ticket_text": dict.fromkeys(("ticket_id", "body", "summary_md", "digest"), TICKETS),
    "run": dict.fromkeys(
        (
            "job_key",
            "run_id",
            "ticket_id",
            "run_number",
            "state",
            "phase",
            "host",
            "runner",
            "model",
            "route",
            "started_at",
            "ended_at",
            "outcome",
            "cost_usd",
            "cost_estimated",
            "verify",
        ),
        STATE,
    ),
    "tqueue": dict.fromkeys(
        (
            "id",
            "name",
            "priority",
            "weight",
            "share_pct",
            "max_running",
            "route",
            "default",
            "paused",
            "projects",
            "running",
            "ready",
            "held",
            "changed_at",
            "changed_by",
            "deleted_at",
            "closed_at",
            "origin",
            "old_names",
            "machines",
            "machine_hosts",
            "machines_ok",
            "base",
        ),
        STATE,
    ),
    "pause": dict.fromkeys(
        (
            "scope",
            "reason",
            "since",
            "until",
            "set_by",
            "auto_resume",
            "note",
            "active",
            "changed_at",
        ),
        STATE,
    ),
    "budget": dict.fromkeys(
        ("scope", "period", "limit_usd", "spent_usd", "resets_at", "exceeded"), STATE
    ),
    "quota": dict.fromkeys(
        ("runner", "window", "used_pct", "status", "resets_at", "observed_at"), STATE
    ),
    # The merger: ids, counts, states, times and commit ids are state; titles, branch names,
    # pull request links, logins and reasons are tickets; test output, failing test names and
    # failure signatures (made from the output) are logs. A proof's host is never
    # sent (the collector leaves it out).
    "merge_lane": {
        **dict.fromkeys(
            (
                "project",
                "state",
                "paused",
                "paused_by",
                "paused_at",
                "head_sha",
                "head_seen_at",
                "green_sha",
                "green_at",
                "api_remaining",
                "api_limit",
                "api_resets_at",
                "last_round_at",
                "updated_at",
                "settings",
                "entries",
                "oldest_ready_at",
                "numbers",
            ),
            STATE,
        ),
        "pause_reason": TICKETS,
    },
    "merge_entry": {
        **dict.fromkeys(
            (
                "id",
                "project",
                "pr_number",
                "ticket_id",
                "kind",
                "head_sha",
                "state",
                "proof",
                "first_seen_at",
                "ready_at",
                "merged_at",
                "merge_sha",
                "landed_at",
                "held_by",
                "held_at",
                "cause_id",
                "updated_at",
            ),
            STATE,
        ),
        **dict.fromkeys(("pr_url", "title", "author", "head_branch", "base", "reason"), TICKETS),
    },
    "merge_run": {
        **dict.fromkeys(
            (
                "id",
                "project",
                "kind",
                "sha",
                "green_sha",
                "covers",
                "state",
                "job_key",
                "host",
                "tries",
                "cause_id",
                "queued_at",
                "started_at",
                "finished_at",
                "updated_at",
            ),
            STATE,
        ),
        "signature": LOGS,
        "failing": LOGS,
        "output_tail": LOGS,
    },
    "merge_cause": {
        **dict.fromkeys(
            (
                "id",
                "project",
                "state",
                "closed_as",
                "first_run_id",
                "red_sha",
                "green_sha",
                "culprit_entry_id",
                "culprit_sha",
                "fix_attempts",
                "fix_ticket_id",
                "opened_at",
                "closed_at",
                "updated_at",
            ),
            STATE,
        ),
        "signature": LOGS,
        "needs_you_reason": TICKETS,
    },
    # Reason texts in ``tickets`` are cut down without the ``tickets`` section by the collector.
    "plan": dict.fromkeys(
        ("at", "horizon_s", "lookahead", "placed", "cut", "old", "tickets"), STATE
    ),
}

# Event type -> {data field: shared section}, per event table. Fields of the stored event that are
# not listed (claim ids, commit ids, free-text details) are never sent.
_JOB_FINISHED: Mapping[str, str] = {
    **dict.fromkeys(
        (
            "outcome",
            "decided",
            "target",
            "counted",
            "requeue",
            "runner",
            "project",
            "host",
            "cost_usd",
            "verify_ran",
            "verify_passed",
        ),
        STATE,
    ),
    "branch": TICKETS,
    "pr_url": TICKETS,
    "summary_md": TICKETS,
}
_WATCH: Mapping[str, str] = {"subject": STATE, "since": STATE}
# The merger's events: ids, counts, states and commit ids are state; titles, branch names, pull
# request links and reasons are tickets. A run's output is never sent; its failure signature only
# with ``logs``.
_MERGER: Mapping[str, str] = {
    **dict.fromkeys(
        (
            "project",
            "from",
            "state",
            "by",
            "kind",
            "paused",
            "entry_id",
            "pr_number",
            "head_sha",
            "merge_sha",
            "run_id",
            "sha",
            "green_sha",
            "red_sha",
            "covers",
            "tries",
            "job_key",
            "cause_id",
            "closed_as",
            "culprit_entry_id",
            "culprit_sha",
            "fix_attempts",
            "fix_ticket_id",
            "attempt",
            "ticket_id",
            "count",
        ),
        STATE,
    ),
    **dict.fromkeys(("pr_url", "title", "head_branch", "base", "reason"), TICKETS),
    "signature": LOGS,  # the failing command and a line of its output
}
# The merge gate and the landing steps: commit ids, counts, keys and ticket numbers are state;
# branch names, links, file paths, check names and reasons are tickets. Test output (``detail``),
# repository addresses and a rebuild's ``previous_attempt`` are never sent.
_BATCH: Mapping[str, str] = {
    **dict.fromkeys(
        ("project", "tickets", "base", "key", "commit", "run", "passed", "head"), STATE
    ),
    **dict.fromkeys(("branch", "reason"), TICKETS),
}
_LANDING: Mapping[str, str] = {
    **dict.fromkeys(("base", "run", "runner", "result", "rebuilds"), STATE),
    **dict.fromkeys(
        ("branch", "paths", "pr_url", "superseded_by", "ref", "how", "landed", "skipped"), TICKETS
    ),
}
_GATE_LANDING: Mapping[str, Mapping[str, str]] = {
    "gate.merged": {"pr_url": TICKETS, "sha": STATE, "method": STATE},
    "gate.blocked": {"pr_url": TICKETS, "reason": TICKETS, "failing": TICKETS},
    "gate.denied": {"pr_url": TICKETS},
    "gate.waiting": {"pr_url": TICKETS, "since": STATE},
    **dict.fromkeys(
        (
            "gate.batch_started",
            "gate.batch_landed",
            "gate.batch_failed",
            "gate.batch_red",
            "gate.batch_submitted",
            "gate.batch_tested",
            "gate.batch_test_lost",
        ),
        _BATCH,
    ),
    **dict.fromkeys(
        (
            "landing.checked",
            "landing.conflict",
            "landing.landed",
            "landing.landed_checked",
            "landing.merge_queued",
            "landing.ready_checked",
            "landing.rebuild",
            "landing.rebuild_wanted",
            "landing.blocked",
            "landing.superseded",
            "landing.superseded_closed",
        ),
        _LANDING,
    ),
}

EVENT_FIELDS: Mapping[tuple[str, str], Mapping[str, str]] = {
    ("events", "job.finished"): _JOB_FINISHED,
    ("events", "job.submitted"): {"route": STATE, "runner": STATE, "flow_run_id": STATE},
    ("events", "item.claimed"): {"run": STATE, "project": STATE},
    ("events", "item.released"): {"run": STATE, "to": STATE, "reason": STATE},
    ("events", "item.promoted"): {
        "mode": STATE,
        "source": STATE,
        "branch": TICKETS,
        "pr_url": TICKETS,
    },
    ("events", "watch.auth_failed"): _WATCH,
    ("events", "watch.auth_cleared"): _WATCH,
    ("events", "watch.route_served"): _WATCH,
    ("events", "watch.route_unserved"): _WATCH,
    ("events", "watch.route_starved"): _WATCH,
    ("events", "reconcile.host_offline"): {"host": STATE, "last_seen": STATE},
    ("events", "reconcile.work_stuck"): {"waiting": STATE, "roots": STATE, "since": STATE},
    ("events", "reconcile.queue_idle"): {
        "queue": STATE,
        "name": STATE,
        "waiting": STATE,
        "since": STATE,
        "reason": STATE,
    },
    ("events", "reconcile.queue_idle_ended"): {"queue": STATE, "why": STATE},
    **{("events", type_): fields for type_, fields in _GATE_LANDING.items()},
    **{("events", what.type): _MERGER for what in MergerEventType},
    # Ticket events: the kind is the type; ``body`` is the text a person wrote (comment, flag,
    # PR link, reset note) and so belongs to ``tickets``.
    ("ticket_events", "state"): {"to": STATE},
    ("ticket_events", "comment"): {"body": TICKETS},
    ("ticket_events", "flag"): {"body": TICKETS},
    ("ticket_events", "link"): {"body": TICKETS, "branch": TICKETS},
    ("ticket_events", "reset"): {"body": TICKETS},
    ("ticket_events", "claim"): {},
    ("ticket_events", "release"): {},
}


def allowed_kind_fields(kind: str, shared: Collection[str]) -> frozenset[str]:
    """The fields of ``kind`` that may be sent when ``shared`` sections are shared."""
    fields = KIND_FIELDS.get(kind, {})
    return frozenset(name for name, section in fields.items() if section in shared)


def restrict[K: KindData](data: K, shared: Collection[str]) -> K:
    """``data`` with every field outside the allow-list reset to its default, then redacted.

    The result is validated again, so it is a legal record of its kind.
    """
    allowed = allowed_kind_fields(data.KIND, shared)
    kept = {name: getattr(data, name) for name in type(data).model_fields if name in allowed}
    return redact_model(type(data).model_validate(kept))


def allowed_event_data(
    table: str, type_: str, data: Mapping[str, Any], shared: Collection[str]
) -> dict[str, Any] | None:
    """The allow-listed part of an event's ``data``, or ``None`` for an event type not listed."""
    fields = EVENT_FIELDS.get((table, type_))
    if fields is None:
        return None
    return {
        name: value
        for name, value in data.items()
        if (section := fields.get(name)) is not None and section in shared
    }


def reduce_event_row(row: EventRow, shared: Collection[str]) -> EventRow:
    """``row`` with ``data`` cut to the allow-list (none at all for an unknown type), redacted."""
    kept = allowed_event_data(row.table, row.type, row.data, shared)
    return redact_model(row.model_copy(update={"data": kept or {}, "actor": None}))
