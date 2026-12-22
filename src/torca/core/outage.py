"""Notice a forge outage once: count the failed passes of the feeder and of promote.

A *source* is ``feeder:<tracker>`` or ``forge:<publisher>``. Its counter lives in the store's
events (:data:`STATE_EVENT`, the latest one wins). After :data:`THRESHOLD` consecutive failed
passes :func:`record` returns one ``feeder_down`` or ``forge_down`` notice; on the first success
after that it returns one ``resumed`` notice. Sending is the caller's job. Nothing is paused.

A rejected token is not an outage: callers record nothing for it.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, ValidationError

from torca.codestore import CodeStoreError
from torca.plugins import Notification, PublisherAuthError, PublisherError, PublisherUnavailable
from torca.redact import redact
from torca.store import Store

__all__ = ["STATE_EVENT", "THRESHOLD", "forge_name", "is_outage", "record"]

_log = logging.getLogger(__name__)

STATE_EVENT = "outage.state"
THRESHOLD = 3
"""Consecutive failed passes before the operator is told."""

_FORGE_NAMES = {"github": "GitHub", "gitea": "Gitea", "gitlab": "GitLab"}
# Every forge client says "not now" with PublisherUnavailable; git only says it in its output.
_GIT_DOWN = re.compile(
    r"could not resolve host|failed to connect|couldn't connect"
    r"|connection (refused|timed out|reset)|operation timed out|push timed out after"
    r"|returned error: (5\d\d|429)|rpc failed|hung up unexpectedly",
    re.IGNORECASE,
)


def forge_name(publisher_type: str) -> str:
    """How a notice names the forge of a publisher type: ``gitea`` is "Gitea"."""
    return _FORGE_NAMES.get(publisher_type, publisher_type or "the forge")


def is_outage(error: Exception) -> bool:
    """True if a failed promote says that the forge could not serve it.

    A rejected token, a refused push or a bad request is not an outage.
    """
    if isinstance(error, PublisherAuthError):
        return False
    if isinstance(error, PublisherError):
        return isinstance(error, PublisherUnavailable)
    return isinstance(error, CodeStoreError) and _GIT_DOWN.search(str(error)) is not None


def record(
    store: Store,
    source: str,
    ok: bool,
    now: datetime,
    detail: str = "",
    forge: str = "GitHub",
) -> Notification | None:
    """Count one pass of ``source``; return the notice that is now due, if any.

    ``forge`` is how the notices name the server that ``source`` talks to (:func:`forge_name`).

    The down notice is returned on every failed pass from the :data:`THRESHOLD`-th on until its
    dedup key is marked sent in ``store``, so one that no channel delivered is tried again.
    """
    failures, since = _state(store, source)
    if ok:
        if not failures:
            return None
        _save(store, source, 0, None, "")
        return _resumed(source, failures, since, forge) if failures >= THRESHOLD else None
    failures += 1
    since = since or now.isoformat()
    _save(store, source, failures, since, detail)
    if failures < THRESHOLD:
        return None
    notice = _down(source, failures, since, detail, forge)
    # The longest cooldown there is: once per outage.
    return notice if store.should_notify(notice.dedup_key, timedelta.max, now) else None


class _State(BaseModel):
    """The fields of an :data:`STATE_EVENT` that the counter reads back."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    failures: int = 0
    since: str | None = None


def _state(store: Store, source: str) -> tuple[int, str | None]:
    with store.read() as db:
        row = db.execute(
            "SELECT data_json FROM events WHERE type = ?"
            " AND json_extract(data_json, '$.source') = ? ORDER BY id DESC LIMIT 1",
            (STATE_EVENT, source),
        ).fetchone()
    if row is None:
        return 0, None
    try:
        state = _State.model_validate_json(row[0])
    except ValidationError:
        # Unreadable counter: start counting again rather than stop every pass.
        _log.warning(
            "outage: the %s event of %s cannot be read; counting anew", STATE_EVENT, source
        )
        return 0, None
    return state.failures, state.since


def _save(store: Store, source: str, failures: int, since: str | None, detail: str) -> None:
    data = {"source": source, "failures": failures, "since": since, "detail": detail}
    store.append_event(STATE_EVENT, data=data)


def _down(source: str, failures: int, since: str, detail: str, forge: str) -> Notification:
    feeder = source.startswith("feeder:")
    what = "importing and syncing issues" if feeder else "promoting results"
    body = (
        f"{failures} passes in a row failed while {what} ({source}), the first at {since}. "
        "Nothing is paused or lost: every pass tries again."
    )
    if detail:
        body += f"\n\nLast error: {redact(detail)}"
    return Notification(
        kind="feeder_down" if feeder else "forge_down",
        severity="warning",
        title=f"{forge} unreachable ({source})",
        body_md=body,
        dedup_key=f"outage:{source}:{since}",
        facts={"source": source, "since": since},
    )


def _resumed(source: str, failures: int, since: str | None, forge: str) -> Notification:
    return Notification(
        kind="resumed",
        severity="info",
        title=f"{forge} reachable again ({source})",
        body_md=f"{forge} reachable again; {failures} passes failed.",
        dedup_key=f"outage_resumed:{source}:{since}",
        facts={"source": source},
    )
