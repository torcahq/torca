"""``project.set``: the same as ``torca project set``."""

from __future__ import annotations

from collections.abc import Mapping

from torca import project_store
from torca.cloud.collect._projects import project_digest
from torca.cloud.collect._tickets import digest_key
from torca.cloud.commands._common import same_digest, same_time, writable_store
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals
from torca.cloud.registry import RequestContext, RequestHandler
from torca.config.load import load_config
from torca.contracts.cloud.requests.projects import SetProjectArgs
from torca.control import projects as control


def project_guard(expect: Mapping[str, object], key: bytes) -> project_store.ProjectGuard | None:
    """Compares the members of ``expect`` that are given with the project, inside the transaction
    of the change.

    ``digest`` covers everything the request can change, the queue and "nothing stored" included.
    ``changed_at`` is the project's ``set_at`` (when its stored value set last was set): a project
    with no stored value has none, so any ``changed_at`` is stale then, and it says nothing about
    the queue."""
    changed_at, digest = expect.get("changed_at"), expect.get("digest")
    if changed_at is None and digest is None:
        return None

    def guard(values: project_store.ProjectValues, stored_queue: str | None) -> None:
        latest = values.latest()
        stale = changed_at is not None and (
            latest is None or not same_time(changed_at, latest.set_at)
        )
        if digest is not None and not stale:
            now = project_digest(
                values.project,
                weight=values.weight,
                max_running=values.max_running,
                stored=values.stored,
                stored_queue=stored_queue,
                key=key,
            )
            stale = not same_digest(str(digest), now)
        if stale:
            raise project_store.ProjectStale(
                f"project {values.project!r} changed after it was shown; nothing was changed"
            )

    return guard


class SetProject(RequestHandler[SetProjectArgs]):
    NAME = SetProjectArgs.NAME
    SCOPE = SetProjectArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = SetProjectArgs

    def run(
        self, ctx: RequestContext, args: SetProjectArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        key = digest_key(load_config(ctx.config_path))
        with queue_refusals(), writable_store():
            view = control.set_project(
                ctx.config_path,
                args.project,
                queue=args.queue,
                weight=project_store.KEEP if args.weight is None else args.weight,
                max_running=project_store.KEEP if args.keeps_max_running else args.max_running,
                reset=args.reset,
                actor=ctx.request.created_by,
                guard=project_guard(expect, key),
            )
        p = view.project
        request = ctx.request
        ctx.record_event(
            "cloud.project_set",
            {
                "project": p.name,
                "changed": view.changed,
                "request_id": request.id,
                "requested_by": request.created_by,
            },
        )
        # Undo: ``project.set`` with ``old`` and ``reset`` of ``old_unset``, and ``digest`` as its
        # ``expect.digest``: refused when someone changed the project in between.
        return {
            "project": p.name,
            "changed": view.changed,
            "queue": p.queue,
            "weight": p.weight,
            "max_running": p.max_running,
            "set_at": None if p.set_at is None else p.set_at.isoformat(),
            "digest": project_digest(
                p.name,
                weight=p.weight,
                max_running=p.max_running,
                stored=p.stored,
                stored_queue=p.queue if p.queue_set else None,
                key=key,
            ),
            "old": dict(view.old),
            "old_unset": list(view.old_unset),
        }
