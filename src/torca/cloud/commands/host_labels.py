"""``host.labels``: set the labels of one host; the same as ``torca hosts label add|rm``
(QUEUES-MACHINES). Under ``[cloud] queue_actions``, like the queue requests."""

from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import Iterator

from torca import machine_store
from torca.cloud.commands._common import same_time, sentence, writable_store
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals
from torca.cloud.registry import HandlerError, RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect, RefusalCode
from torca.contracts.cloud.requests.host_actions import SetHostLabelsArgs
from torca.control import machines as control
from torca.store import StoreError


def _guard(expect: Expect) -> machine_store.LabelGuard | None:
    """``expect.changed_at``, when given, is the time of the host's last label change as shown
    (the result of an earlier ``host.labels``); a host with no change yet has none."""
    changed_at = expect.changed_at
    if changed_at is None:
        return None

    def guard(have: machine_store.HostLabels) -> None:
        if have.changed_at is None or not same_time(changed_at, have.changed_at):
            raise machine_store.LabelsStale(
                f"the labels of host {have.host!r} changed after they were shown;"
                " nothing was changed"
            )

    return guard


@contextlib.contextmanager
def _label_refusals() -> Iterator[None]:
    """A label that is not valid or a stale ``expect`` is ``changed``; a store error ``failed``."""
    try:
        yield
    except control.LabelsError as error:
        code = (
            RefusalCode.FAILED
            if isinstance(error.__cause__, (StoreError, sqlite3.Error, OSError))
            else RefusalCode.CHANGED
        )
        raise HandlerError(code, sentence(str(error))) from None


class SetHostLabels(RequestHandler[SetHostLabelsArgs]):
    NAME = SetHostLabelsArgs.NAME
    SCOPE = SetHostLabelsArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = SetHostLabelsArgs

    def run(
        self, ctx: RequestContext, args: SetHostLabelsArgs, expect: Expect
    ) -> dict[str, object]:
        request = ctx.request
        with queue_refusals(), writable_store(), _label_refusals():
            view = control.set_labels(
                ctx.config_path,
                args.host,
                replace=args.labels,
                actor=request.created_by,
                guard=_guard(expect),
            )
        ctx.record_event(
            "cloud.host_labels",
            {
                "host": args.host,
                "changed": view.changed,
                "request_id": request.id,
                "requested_by": request.created_by,
            },
        )
        # Undo: ``host.labels`` with ``old`` and this ``changed_at`` as ``expect.changed_at``.
        return {
            "host": view.host,
            "labels": view.labels,
            "old": view.old,
            "changed": view.changed,
            "changed_at": None if view.changed_at is None else view.changed_at.isoformat(),
        }
