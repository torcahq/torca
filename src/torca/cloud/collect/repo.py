"""Collector for ``repo``: the repository profiles, beside ``project`` for this release; the
details only with ``config``, the ticket counts only with ``state``."""

from __future__ import annotations

import re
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

# ``[user@]host:path``, as git reads it: no slash before the first colon, and a host of more than
# one letter (``C:/src`` is a Windows path).
_SCP = re.compile(r"(?:(?P<user>[^@/:\\]+)@)?(?P<host>[A-Za-z0-9][A-Za-z0-9.-]+):(?P<path>[^:].*)")


def public_address(address: str) -> str | None:
    """``address`` as the service may see it, or ``None`` when it names no network host (a local
    path or a ``file:`` address says how a machine is laid out).

    A URL loses its user name, password, query and fragment. The ``git@host:path`` form keeps its
    user when that is ``git``, which is no secret; any other user is left out."""
    if "://" in address:
        parts = urlsplit(address)
        host = parts.netloc.rpartition("@")[2]
        if parts.scheme.lower() == "file" or not host:
            return None
        return urlunsplit((parts.scheme, host, parts.path, "", ""))
    scp = _SCP.match(address)
    if scp is None:
        return None
    user, host, path = scp["user"], scp["host"], scp["path"]
    return f"git@{host}:{path}" if user == "git" else f"{host}:{path}"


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
