"""Collector for ``project``: the configured projects, sent beside ``repo`` for this release; the
details only with ``config``, the queue and the ticket counts only with ``state``.

The share and limit moved to the queue (``tqueue``): ``weight``, ``max_running``, ``set_by``,
``set_at`` and ``digest`` are always the values of "not set" (``null``), so an older web app shows
no share and limit that no longer decide anything.
"""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import SourceUnavailable, config_of, open_store
from torca.cloud.collect.repo import public_address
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
        out: list[KindData] = []
        for name, project in sorted(config.projects.items()):
            v = views[name]
            out.append(
                restrict(
                    ProjectData(
                        name=name,
                        repo=public_address(project.repo),
                        publisher=project.publisher,
                        base_branch=project.base_branch,
                        queue=v.queue,
                        running=v.running,
                        ready=v.ready,
                        held=v.held,
                    ),
                    ctx.shared,
                )
            )
        return out
