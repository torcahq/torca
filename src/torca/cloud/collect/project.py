"""Collector for ``project``: the configured projects; the details only with ``config``, the
queue, the values in effect (:func:`torca.project_store.projects_in_effect`) and the ticket counts
only with ``state``."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import SourceUnavailable, config_of, open_store
from torca.cloud.collect._projects import project_digest, shown_actor
from torca.cloud.collect._tickets import digest_key
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.project import ProjectData
from torca.control import ControlError
from torca.control import projects as control
from torca.control.queues import QueueError


class ProjectCollector(Collector):
    KIND = "project"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        try:
            views = {v.name: v for v in control.read_projects(config, open_store(config))}
        except (ControlError, QueueError) as error:
            raise SourceUnavailable(f"store: {error}") from error
        key = digest_key(config)
        out: list[KindData] = []
        for name, project in sorted(config.projects.items()):
            v = views[name]
            out.append(
                restrict(
                    ProjectData(
                        name=name,
                        repo=project.repo,
                        publisher=project.publisher,
                        base_branch=project.base_branch,
                        weight=v.weight,
                        max_running=v.max_running,
                        queue=v.queue,
                        running=v.running,
                        ready=v.ready,
                        held=v.held,
                        set_by=shown_actor(v.set_by),
                        set_at=v.set_at,
                        digest=project_digest(
                            name,
                            weight=v.weight,
                            max_running=v.max_running,
                            stored=v.stored,
                            stored_queue=v.queue if v.queue_set else None,
                            key=key,
                        ),
                    ),
                    ctx.shared,
                )
            )
        return out
