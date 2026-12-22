"""``project.set``: the same as ``torca project set``."""

from __future__ import annotations

from collections.abc import Mapping

from torca import project_store
from torca.cloud.commands._common import same_time, writable_store
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.projects import SetProjectArgs
from torca.control import projects as control


def project_guard(expect: Mapping[str, object]) -> project_store.ProjectGuard | None:
    """Compares ``expect.changed_at``, when given, with the project's ``set_at`` (when its stored
    value set last was set) inside the transaction of the change. A project with no stored value
    has no ``set_at``: any ``changed_at`` is stale then."""
    changed_at = expect.get("changed_at")
    if changed_at is None:
        return None

    def guard(values: project_store.ProjectValues, queue: str | None) -> None:
        latest = values.latest()
        if latest is None or not same_time(changed_at, latest.set_at):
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
        with queue_refusals(), writable_store():
            view = control.set_project(
                ctx.config_path,
                args.project,
                queue=args.queue,
                weight=project_store.KEEP if args.weight is None else args.weight,
                max_running=project_store.KEEP if args.keeps_max_running else args.max_running,
                reset=args.reset,
                actor=ctx.request.created_by,
                guard=project_guard(expect),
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
        # Undo: ``project.set`` with ``old`` and ``reset`` of ``old_unset``.
        return {
            "project": p.name,
            "changed": view.changed,
            "queue": p.queue,
            "weight": p.weight,
            "max_running": p.max_running,
            "set_at": None if p.set_at is None else p.set_at.isoformat(),
            "old": dict(view.old),
            "old_unset": list(view.old_unset),
        }
