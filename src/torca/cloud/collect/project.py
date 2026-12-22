"""Collector for ``project``: the configured projects; the details only with ``config``."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store, queue_lookup
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.project import ProjectData


class ProjectCollector(Collector):
    KIND = "project"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        queues = queue_lookup(open_store(config), config)
        # The store has no project weights or limits yet, so they stay empty.
        return [
            restrict(
                ProjectData(
                    name=name,
                    repo=project.repo,
                    publisher=project.publisher,
                    base_branch=project.base_branch,
                    queue=None if queues is None else queues.project_queue(name).id,
                ),
                ctx.shared,
            )
            for name, project in sorted(config.projects.items())
        ]
