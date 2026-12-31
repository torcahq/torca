"""torca tickets, the built-in tracker (``type = "tickets"``, SPEC §5.1, §5.1a).

The tickets live in the Bridge store (:mod:`torca.store`), which checks every state change against
the item state machine. A ticket's id as an :class:`~torca.plugins.ItemRef` is its row number.

How the write methods behave when called again, or late:

* ``claim`` with the claim id that holds the ticket succeeds again without a second marker; a claim
  id that was already released is refused.
* ``release`` does nothing unless ``claim_id`` still holds the ticket, so it counts a run once. It
  never takes a ticket out of ``done``, ``blocked`` or ``cancelled``; from ``in_review`` it can only
  move it to ``blocked``.
* ``set_state`` to the current state does nothing.

A ticket with prerequisites (``after``) is listed as ready only once all of them are ``done``. Its
overrides travel on the :class:`~torca.plugins.WorkItem`, where job resolution applies them.

``requeue(..., once=NextRun(...))`` sets a one-run override (the landing step, ``docs/landing.md``):
the event :data:`NEXT_RUN_EVENT` names a run number, and only while the ticket waits for that run
or runs it does the work item carry the override's runner, ``start_ref``, ``push_to`` and
previous-attempt text. The ticket's own overrides are not changed.

A change that the state machine does not allow raises :class:`~torca.plugins.TrackerError`; a locked
database raises :class:`~torca.plugins.TrackerUnavailable`.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC
from typing import TYPE_CHECKING, Any, Literal

from torca.model import Delivers
from torca.plugins import (
    CheckResult,
    ClaimResult,
    Counted,
    ItemRef,
    ItemState,
    SecretResolver,
    TrackerError,
    TrackerUnavailable,
    WorkItem,
)
from torca.queue_store import queue_bases
from torca.store import Store, StoreError, Ticket

if TYPE_CHECKING:
    from torca.config.schema import TorcaConfig

__all__ = [
    "DEFAULT_NAME",
    "NEXT_RUN_EVENT",
    "NextRun",
    "TicketsTracker",
    "previous_attempt_text",
    "tracker_name",
]

DEFAULT_NAME = "tickets"
"""The tracker name when ``torca.toml`` declares no ``type = "tickets"`` tracker."""


def tracker_name(config: TorcaConfig) -> str:
    """The name of the Bridge's torca tickets tracker: the first ``[trackers.<name>]`` (by name)
    with ``type = "tickets"``, else :data:`DEFAULT_NAME`.

    It is the ``<tracker>`` of every job key and ``torca-ticket:<tracker>/<id>`` run tag, so
    intake, report and the ``torca ticket`` commands must all use this one rule."""
    names = sorted(n for n, t in config.trackers.items() if t.type == "tickets")
    return names[0] if names else DEFAULT_NAME


NEXT_RUN_EVENT = "ticket.next_run"
"""The event that holds a one-run override (:class:`NextRun`)."""


@dataclass(frozen=True)
class NextRun:
    """A one-run override: what run number ``run`` of a ticket does differently.

    ``runner`` replaces the ticket's runner override, ``start_ref`` and ``push_to`` its own;
    ``previous_attempt`` (``branch``, ``base``, ``paths``) is added to the task text and to
    ``WorkItem.extra["previous_attempt"]`` (a rebuild, ``docs/landing.md``).
    """

    run: int
    runner: str | None = None
    start_ref: str | None = None
    push_to: str | None = None
    previous_attempt: dict[str, Any] | None = None

    @classmethod
    def from_data(cls, data: Mapping[str, Any]) -> NextRun | None:
        """The override stored in a :data:`NEXT_RUN_EVENT`; ``None`` if it is malformed."""
        run = data.get("run")
        if not isinstance(run, int):
            return None
        prev = data.get("previous_attempt")

        def text(key: str) -> str | None:
            value = data.get(key)
            return value if isinstance(value, str) and value else None

        return cls(
            run=run,
            runner=text("runner"),
            start_ref=text("start_ref"),
            push_to=text("push_to"),
            previous_attempt=dict(prev) if isinstance(prev, Mapping) else None,
        )


def previous_attempt_text(prev: Mapping[str, Any]) -> str:
    """The paragraph a rebuild adds to the task: reuse the old branch's work, do not push."""
    branch, base = str(prev.get("branch") or ""), str(prev.get("base") or "")
    if prev.get("why") == "verify_failed":
        return (
            "## Previous attempt\n\n"
            f"An earlier run of this ticket produced the branch `{branch}`, whose verify "
            "commands failed, so its pull request stayed a draft and was not merged. This run "
            "starts from the current base. Look at what failed in the earlier pull request, "
            "reuse the earlier work where it is right, and make the verify commands pass. "
            "Do not push: torca publishes the result."
        )
    paths = [str(p) for p in prev.get("paths") or []]
    named = ", ".join(f"`{p}`" for p in paths[:20]) or "not known"
    if len(paths) > 20:
        named += f" and {len(paths) - 20} more"
    return (
        "## Previous attempt\n\n"
        f"An earlier run of this ticket produced the branch `{branch}`, which no longer merges "
        f"into the base branch (at `{base[:12]}`). Conflicting files: {named}. This run starts "
        "from the current base. Reuse the earlier work where it still fits: see it with "
        f"`git diff {base}...origin/{branch}` (fetch the branch first if needed) and redo it on "
        "top of the current base. Do not push: torca publishes the result."
    )


_CLAIMABLE = (ItemState.READY, ItemState.RETRY)
_CLAIMED = (ItemState.CLAIMED, ItemState.RUNNING, ItemState.IN_REVIEW)
#: States a run that ends no longer decides: ``release`` leaves them alone.
_SETTLED = (ItemState.IN_REVIEW, ItemState.DONE, ItemState.BLOCKED, ItemState.CANCELLED)


_BUSY_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})
"""SQLite's codes for "another connection holds the lock; try again"."""


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    """Turn store and state machine errors into the tracker errors of SPEC §5.1."""
    try:
        yield
    except sqlite3.OperationalError as exc:
        # The primary code is the low byte; SQLITE_BUSY_TIMEOUT and the like extend it.
        # Only SQLite sets the code; an error raised by Python code has none.
        if (getattr(exc, "sqlite_errorcode", None) or 0) & 0xFF in _BUSY_CODES:
            raise TrackerUnavailable(f"ticket store is busy: {exc}") from exc
        raise TrackerError(f"ticket store: {exc}") from exc
    except (sqlite3.Error, StoreError, OSError, ValueError) as exc:
        raise TrackerError(str(exc)) from exc


def _ticket_id(ref_id: str) -> int | None:
    # Only the canonical form, so that "1", "01" and " 1" do not all name one ticket.
    if ref_id.isascii() and ref_id.isdigit() and len(ref_id) <= 18 and str(int(ref_id)) == ref_id:
        return int(ref_id)
    return None


class TicketsTracker:
    """:class:`~torca.plugins.TrackerAdapter` over the Bridge store.

    ``config`` may carry ``data_dir`` (``[bridge].data_dir``); ``TORCA_DATA_DIR`` wins over it.
    Pass ``store`` to use an open store instead.
    """

    def __init__(
        self,
        name: str = DEFAULT_NAME,
        config: Mapping[str, object] | None = None,
        secrets: SecretResolver | None = None,
        *,
        store: Store | None = None,
        torca_config: TorcaConfig | None = None,
    ) -> None:
        self.name = name
        self.torca_config = torca_config
        if store is None:
            configured = (config or {}).get("data_dir")
            with _errors():
                store = Store.in_data_dir(None if configured is None else str(configured))
        self.store = store

    # ------------------------------------------------------------------------------------ reading

    def list_ready(self, limit: int) -> list[WorkItem]:
        """``ready`` tickets whose prerequisites are all ``done``, by priority, then age.

        When more are ready than ``limit``, the limit is shared out so that every project's best
        tickets are in it (:meth:`Store.list_tickets` with ``per_project``).
        """
        with _errors():
            ready = self.store.list_tickets(
                [ItemState.READY], limit=limit, unblocked=True, per_project=True
            )
            return self._items(ready)

    def list_claimed(self) -> list[WorkItem]:
        """Claimed, running and in-review tickets; ``extra["claim_id"]`` is None once released."""
        with _errors():
            return self._items(self.store.list_tickets(_CLAIMED))

    def get(self, ref: ItemRef) -> WorkItem | None:
        """The ticket as a work item, or ``None``."""
        ticket_id = self._id(ref)
        if ticket_id is None:
            return None
        with _errors():
            ticket = self.store.get_ticket(ticket_id)
        return None if ticket is None else self._items([ticket])[0]

    # ----------------------------------------------------------------------------------- claiming

    def claim(self, item: WorkItem, claim_id: str, run: int) -> ClaimResult:
        """Claim a ``ready`` or retry-held ticket as run number ``run``, which must be new."""
        if not claim_id:
            raise TrackerError("claim_id must not be empty")
        ticket_id = self._id(item.ref)
        if ticket_id is None:
            return ClaimResult(ok=False, reason="no such ticket")
        marker = f"claim:{claim_id}"
        with _errors(), self.store.transaction() as db:
            before = self.store.find_ticket(db, ticket_id)
            if before is None:
                return ClaimResult(ok=False, reason="no such ticket")
            if before.claim_id == claim_id:
                return ClaimResult(ok=True)
            if db.execute("SELECT 1 FROM ticket_events WHERE dedup_key = ?", (marker,)).fetchone():
                return ClaimResult(ok=False, reason="claim id already used")
            # The compare-and-swap: of two claimers, only one finds the row unclaimed.
            won = db.execute(
                "UPDATE tickets SET state = ?, claim_id = ?, runs = ?,"
                # The base it resolved to is kept from the first claim on (LEAN-TICKET-BASE).
                " base_pin_from = CASE WHEN base_pin IS NULL THEN ? ELSE base_pin_from END,"
                " base_pin = COALESCE(base_pin, ?)"
                " WHERE id = ? AND state IN (?, ?) AND claim_id IS NULL AND runs < ?",
                (
                    ItemState.CLAIMED,
                    claim_id,
                    run,
                    item.base_source if item.base else None,
                    item.base or "",
                    ticket_id,
                    *_CLAIMABLE,
                    run,
                ),
            ).rowcount
            if not won:
                if before.claim_id is not None:
                    reason = "already claimed"
                elif before.state not in _CLAIMABLE:
                    reason = f"not ready: {before.state.value}"
                else:
                    reason = f"run {run} is not new"
                return ClaimResult(ok=False, reason=reason)
            data = {"claim_id": claim_id, "run": run, "from": before.state, "to": "claimed"}
            self.store.record(db, ticket_id, "claim", dedup_key=marker, data=data)
        return ClaimResult(ok=True)

    def confirm_claim(self, ref: ItemRef, claim_id: str) -> bool:
        """Read back: does ``claim_id`` hold the ticket?"""
        item = self.get(ref)
        return bool(claim_id) and item is not None and item.extra["claim_id"] == claim_id

    def release(
        self,
        ref: ItemRef,
        claim_id: str,
        to: Literal["ready", "blocked", "retry"],
        reason_md: str,
        counted: Literal["attempt", "infra", "none"],
    ) -> None:
        """End the run that holds ``claim_id``, count it and move the ticket to ``to``.

        A counted attempt also resets ``infra_failures``.
        """
        with _errors():
            target, how = ItemState(to), Counted(counted)
            if target not in (ItemState.READY, ItemState.BLOCKED, ItemState.RETRY):
                raise ValueError(f"cannot release to {to!r}")
            with self.store.transaction() as db:
                ticket = self._require(db, ref)
                if not claim_id or ticket.claim_id != claim_id:
                    return
                state = ticket.state
                rejected = state is ItemState.IN_REVIEW and target is ItemState.BLOCKED
                if state not in _SETTLED or rejected:
                    state = target
                self.store.move(
                    db,
                    ticket,
                    state,
                    kind="release",
                    body=reason_md,
                    data={"claim_id": claim_id, "counted": how.value},
                    clear_claim=True,
                )
                if how is Counted.ATTEMPT:
                    db.execute(
                        "UPDATE tickets SET attempts = attempts + 1, infra_failures = 0"
                        " WHERE id = ?",
                        (ticket.id,),
                    )
                elif how is Counted.INFRA:
                    db.execute(
                        "UPDATE tickets SET infra_failures = infra_failures + 1 WHERE id = ?",
                        (ticket.id,),
                    )

    # ------------------------------------------------------------------------------------ writing

    def set_state(
        self,
        ref: ItemRef,
        state: ItemState,
        note: str = "",
        *,
        verdict: Literal["pass", "block"] | None = None,
    ) -> None:
        """Move the ticket to ``state``; a review's ``verdict`` is stored in the same transaction.

        ``claimed`` and ``retry`` are set by ``claim`` and ``release`` only. Moving to ``ready`` or
        ``cancelled`` ends any claim without counting the run.
        """
        with _errors(), self.store.transaction() as db:
            ticket = self._require(db, ref)
            if state == ticket.state:
                return
            if state in (ItemState.CLAIMED, ItemState.RETRY):
                raise TrackerError(f"set_state cannot set {state.value!r}: use claim or release")
            ends_claim = state in (ItemState.READY, ItemState.CANCELLED)
            self.store.move(db, ticket, state, body=note, clear_claim=ends_claim)
            if verdict is not None:
                self.store.set_verdict(db, ticket.id, verdict)

    def finish_landed(
        self, seen: WorkItem, note: str, body_md: str, dedup_key: str, *, exact: bool = False
    ) -> bool:
        """Make the ticket ``done`` because its work is proven in the base branch, with the comment
        ``body_md``, in one transaction.

        ``False``, with nothing changed, if the ticket is no longer in the state and run of
        ``seen``: a person requeued or cancelled it while the proof was read, or intake claimed
        it. With ``exact`` the ticket must also be unchanged since ``seen`` was read (no claim, no
        new ticket event): a ``ready`` ticket that was cancelled and requeued in between is left
        alone. This is the only way to take ``blocked → done`` and ``ready → done`` (T17).
        """
        with _errors(), self.store.transaction() as db:
            ticket = self._require(db, seen.ref)
            if ticket.state != seen.state or ticket.runs != seen.runs:
                return False
            if exact and (
                ticket.claim_id != seen.extra.get("claim_id")
                or ticket.updated_at != seen.updated_at
            ):
                return False
            self.store.move(db, ticket, ItemState.DONE, body=note, landed=True)
            key = f"comment:{ticket.id}:{dedup_key}"
            self.store.record(db, ticket.id, "comment", body=body_md, dedup_key=key)
        return True

    def comment(self, ref: ItemRef, body_md: str, dedup_key: str) -> None:
        """Add a comment once per ``dedup_key`` and ticket."""
        with _errors(), self.store.transaction() as db:
            ticket = self._require(db, ref)
            key = f"comment:{ticket.id}:{dedup_key}"
            self.store.record(db, ticket.id, "comment", body=body_md, dedup_key=key)

    def link_pr(self, ref: ItemRef, pr_url: str) -> None:
        """Set the ticket's pull request."""
        with _errors(), self.store.transaction() as db:
            ticket = self._require(db, ref)
            if ticket.pr_url == pr_url:
                return
            db.execute("UPDATE tickets SET pr_url = ? WHERE id = ?", (pr_url, ticket.id))
            self.store.record(db, ticket.id, "link", body=pr_url)

    def cancel(self, ref: ItemRef, note: str = "") -> None:
        """Cancel a held, ready, claimed, running, retry-held, in-review or blocked ticket (T13).

        This only changes the ticket; stopping its job run is the caller's task.
        """
        self.set_state(ref, ItemState.CANCELLED, note)

    def requeue(
        self, ref: ItemRef, *, reset: bool = False, note: str = "", once: NextRun | None = None
    ) -> None:
        """Make a ``blocked`` or ``cancelled`` ticket ``ready`` again (T11, T14).

        ``reset`` also sets ``attempts`` and ``infra_failures`` to zero; ``runs`` is never reset,
        because run numbers name branches. A ``ready`` ticket stays as it is (apart from ``reset``).

        ``once`` sets a one-run override for run ``once.run``, which must be the next run, and
        also requeues an ``in_review`` ticket (T10, then T11: its result is merged or redone).
        The override is recorded once per ticket and run number.
        """
        with _errors(), self.store.transaction() as db:
            ticket = self._require(db, ref)
            allowed = [ItemState.BLOCKED, ItemState.CANCELLED, ItemState.READY]
            if once is not None:
                allowed.append(ItemState.IN_REVIEW)
                if once.run != ticket.runs + 1:
                    raise TrackerError(f"run {once.run} is not the next run of ticket {ticket.id}")
            if ticket.state not in allowed:
                raise TrackerError(f"cannot requeue a ticket that is {ticket.state.value}")
            if once is not None:
                db.execute(
                    "INSERT INTO events (ts, type, job_key, ticket_id, dedup_key, data_json)"
                    " VALUES (?, ?, NULL, ?, ?, ?) ON CONFLICT (dedup_key) DO NOTHING",
                    (
                        self.store.clock().astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        NEXT_RUN_EVENT,
                        ticket.id,
                        f"{NEXT_RUN_EVENT}:{ticket.id}:{once.run}",
                        json.dumps(asdict(once)),
                    ),
                )
            if ticket.state is ItemState.IN_REVIEW:
                self.store.move(db, ticket, ItemState.BLOCKED, body=note)
                ticket = self._require(db, ref)
            if ticket.state is not ItemState.READY:
                self.store.move(db, ticket, ItemState.READY, body=note, clear_claim=True)
            if reset:
                db.execute(
                    # A fresh start also takes the base again from the ticket, its queue or the
                    # project (LEAN-TICKET-BASE).
                    "UPDATE tickets SET attempts = 0, infra_failures = 0,"
                    " base_pin = NULL, base_pin_from = NULL WHERE id = ?",
                    (ticket.id,),
                )
                self.store.record(db, ticket.id, "reset", body=note)

    def healthcheck(self) -> CheckResult:
        """Can the store be written?"""
        try:
            with _errors(), self.store.transaction() as db:
                db.execute("SELECT COUNT(*) FROM tickets")
        except (TrackerError, TrackerUnavailable) as exc:
            return CheckResult(ok=False, detail=str(exc))
        return CheckResult(ok=True, detail=str(self.store.path))

    # ------------------------------------------------------------------------------------ helpers

    def _id(self, ref: ItemRef) -> int | None:
        return _ticket_id(ref.id) if ref.tracker == self.name else None

    def _require(self, db: sqlite3.Connection, ref: ItemRef) -> Ticket:
        ticket_id = self._id(ref)
        ticket = None if ticket_id is None else self.store.find_ticket(db, ticket_id)
        if ticket is None:
            raise TrackerError(f"no such ticket: {ref}")
        return ticket

    def _next_run(self, t: Ticket) -> NextRun | None:
        """The one-run override of ``t`` if it applies now: the ticket waits for or runs it."""
        waiting = t.state in _CLAIMABLE
        if not waiting and t.state not in (ItemState.CLAIMED, ItemState.RUNNING):
            return None
        with self.store.read() as db:
            row = db.execute(
                "SELECT data_json FROM events WHERE ticket_id = ? AND type = ?"
                " ORDER BY id DESC LIMIT 1",
                (t.id, NEXT_RUN_EVENT),
            ).fetchone()
        if row is None:
            return None
        once = NextRun.from_data(json.loads(row[0]))
        if once is None or once.run != (t.runs + 1 if waiting else t.runs):
            return None
        return once

    def _items(self, tickets: list[Ticket]) -> list[WorkItem]:
        """The work items of ``tickets``; the queues' base branches are read once."""
        # A ticket that was claimed keeps what it resolved to (``base_pin``).
        open_ones = [t for t in tickets if not t.base and t.base_pin is None]
        queues = queue_bases(self.store, open_ones, self.torca_config)
        return [self._item(t, queues.get(t.id)) for t in tickets]

    def _item(self, t: Ticket, queue_base: tuple[str, str] | None = None) -> WorkItem:
        item = self._plain_item(t)
        if t.base_pin is not None:  # ``""``: it resolved to its project's base
            item = item.model_copy(
                update={
                    "base": t.base_pin or None,
                    "base_source": (t.base_pin_from or "ticket") if t.base_pin else None,
                    "base_kept": True,
                }
            )
        elif t.base:
            item = item.model_copy(update={"base": t.base, "base_source": "ticket"})
        elif queue_base is not None:
            name, base = queue_base
            item = item.model_copy(update={"base": base, "base_source": f"queue:{name}"})
        once = self._next_run(t)
        if once is None:
            return item
        update: dict[str, Any] = {}
        if once.runner is not None:
            update["overrides"] = item.overrides.model_copy(update={"runner": once.runner})
        if once.start_ref is not None:
            update["start_ref"] = once.start_ref
        if once.push_to is not None:
            update["push_to"] = once.push_to
        if once.previous_attempt is not None:
            text = previous_attempt_text(once.previous_attempt)
            update["body"] = f"{item.body.rstrip()}\n\n{text}" if item.body.strip() else text
            update["extra"] = {**item.extra, "previous_attempt": once.previous_attempt}
        return item.model_copy(update=update)

    def _plain_item(self, t: Ticket) -> WorkItem:
        return WorkItem(
            ref=ItemRef(tracker=self.name, id=str(t.id), external_ref=t.external_ref),
            repo=t.repo,
            project=t.project,
            title=t.title,
            body=t.body,
            labels=list(t.labels),
            priority=t.priority,
            created_at=t.created_at,
            updated_at=t.updated_at,
            runs=t.runs,
            attempts=t.attempts,
            infra_failures=t.infra_failures,
            state=t.state,
            start_ref=t.start_ref,
            push_to=t.push_to,
            delivers=Delivers(t.delivers),
            from_ref=t.from_ref,
            overrides=t.overrides,
            touches=list(t.touches),
            source=t.source,
            place=t.place,
            extra={
                "claim_id": t.claim_id,
                "branch": t.branch,
                "pr_url": t.pr_url,
                "cost_usd": t.cost_usd,
                "created_by": t.created_by,
            },
        )
