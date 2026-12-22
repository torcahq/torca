"""Notice a GitHub outage once: count the failed passes of the feeder and of promote.

A *source* is ``feeder:<tracker>`` or ``forge:<publisher>``. Its counter lives in the store's
events (:data:`STATE_EVENT`, the latest one wins). After :data:`THRESHOLD` consecutive failed
passes :func:`record` returns one ``feeder_down`` or ``forge_down`` notice; on the first success
after that it returns one ``resumed`` notice. Sending is the caller's job. Nothing is paused.

A rejected token is not an outage: callers record nothing for it.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta

from torca.codestore import CodeStoreError
from torca.plugins import Notification, PublisherAuthError, PublisherError, PublisherUnavailable
from torca.redact import redact
from torca.store import Store

__all__ = ["STATE_EVENT", "THRESHOLD", "is_outage", "record"]

STATE_EVENT = "outage.state"
THRESHOLD = 3
"""Consecutive failed passes before the operator is told."""

# PublisherUnavailable says "GitHub is down"; for older raisers and git, these are the messages.
_API_DOWN = re.compile(
    r"GitHub is unreachable|GitHub answered (5\d\d|429)\b|GitHub answered 403 .*rate limit",
    re.IGNORECASE,
)
_GIT_DOWN = re.compile(
    r"could not resolve host|failed to connect|couldn't connect"
    r"|connection (refused|timed out|reset)|operation timed out|push timed out after"
    r"|returned error: (5\d\d|429)|rpc failed|hung up unexpectedly",
    re.IGNORECASE,
)


def is_outage(error: Exception) -> bool:
    """True if a failed promote says that GitHub could not serve it.

    A rejected token, a refused push or a bad request is not an outage.
    """
    if isinstance(error, PublisherAuthError):
        return False
    if isinstance(error, PublisherUnavailable):
        return True
    if isinstance(error, PublisherError):
        return _API_DOWN.search(str(error)) is not None
    return isinstance(error, CodeStoreError) and _GIT_DOWN.search(str(error)) is not None


def record(
    store: Store, source: str, ok: bool, now: datetime, detail: str = ""
) -> Notification | None:
    """Count one pass of ``source``; return the notice that is now due, if any.

    The down notice is returned on every failed pass from the :data:`THRESHOLD`-th on until its
    dedup key is marked sent in ``store``, so one that no channel delivered is tried again.
    """
    failures, since = _state(store, source)
    if ok:
        if not failures:
            return None
        _save(store, source, 0, None, "")
        return _resumed(source, failures, since) if failures >= THRESHOLD else None
    failures += 1
    since = since or now.isoformat()
    _save(store, source, failures, since, detail)
    if failures < THRESHOLD:
        return None
    notice = _down(source, failures, since, detail)
    # The longest cooldown there is: once per outage.
    return notice if store.should_notify(notice.dedup_key, timedelta.max, now) else None


def _state(store: Store, source: str) -> tuple[int, str | None]:
    with store.read() as db:
        row = db.execute(
            "SELECT data_json FROM events WHERE type = ?"
            " AND json_extract(data_json, '$.source') = ? ORDER BY id DESC LIMIT 1",
            (STATE_EVENT, source),
        ).fetchone()
    if row is None:
        return 0, None
    data = json.loads(row[0])
    return int(data["failures"]), data["since"]


def _save(store: Store, source: str, failures: int, since: str | None, detail: str) -> None:
    data = {"source": source, "failures": failures, "since": since, "detail": detail}
    store.append_event(STATE_EVENT, data=data)


def _down(source: str, failures: int, since: str, detail: str) -> Notification:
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
        title=f"GitHub unreachable ({source})",
        body_md=body,
        dedup_key=f"outage:{source}:{since}",
        facts={"source": source, "since": since},
    )


def _resumed(source: str, failures: int, since: str | None) -> Notification:
    return Notification(
        kind="resumed",
        severity="info",
        title=f"GitHub reachable again ({source})",
        body_md=f"GitHub reachable again; {failures} passes failed.",
        dedup_key=f"outage_resumed:{source}:{since}",
        facts={"source": source},
    )
