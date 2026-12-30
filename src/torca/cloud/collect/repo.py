"""Collector for ``repo``: the repository profiles, beside ``project`` for this release; the
details only with ``config``, the ticket counts only with ``state``."""

from __future__ import annotations

from collections.abc import Iterable
from urllib.parse import urlsplit, urlunsplit

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import SourceUnavailable, config_of, open_store
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.repo import RepoData
from torca.control import ControlError
from torca.control import repos as control
from torca.control.queues import QueueError


def public_address(address: str) -> str:
    """``address`` without a user name or password (a URL with a ``user:token@`` part loses it;
    the ``git@host:path`` form keeps its fixed user, which is no secret)."""
    if "://" not in address:
        return address
    parts = urlsplit(address)
    if "@" not in parts.netloc:
        return address
    host = parts.netloc.rpartition("@")[2]
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


class RepoCollector(Collector):
    KIND = "repo"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        try:
            views = control.read_repos(config, open_store(config))
        except (ControlError, QueueError) as error:
            raise SourceUnavailable(f"store: {error}") from error
        out: list[KindData] = []
        for v in views:
            profile = config.projects[v.name]
            publisher = config.publishers.get(profile.publisher)
            out.append(
                restrict(
                    RepoData(
                        name=v.name,
                        address=public_address(v.address),
                        route=profile.route or config.defaults.route,
                        base_branch=v.base_branch,
                        publisher=v.publisher,
                        publisher_type=None if publisher is None else publisher.type,
                        running=v.running,
                        ready=v.ready,
                        held=v.held,
                    ),
                    ctx.shared,
                )
            )
        return out
