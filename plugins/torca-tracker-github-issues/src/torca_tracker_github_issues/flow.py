"""The ``github_issues`` flow: one GitHub Issues feeder and sync pass on the Bridge (SPEC R14).

A thin wrapper: it loads ``torca.toml``, opens the store, builds the real GitHub clients and calls
:func:`torca_tracker_github_issues.feeder.import_pass`, then
:func:`torca_tracker_github_issues.feeder.sync_pass`. ``torca bridge run`` serves it only when a
``github_issues`` tracker is configured, with concurrency limit 1, so two passes never overlap.

Each pass is also recorded per tracker for :mod:`torca.core.outage`: it failed if any request
found GitHub unavailable (:class:`~torca.plugins.TrackerUnavailable`). A pass in which GitHub only
refused requests (a rejected token) counts neither way.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from prefect import flow

from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.core import outage
from torca.notify import notify
from torca.plugins import TrackerUnavailable
from torca.store import Store
from torca_tracker_github_issues.api import GithubIssuesApi
from torca_tracker_github_issues.feeder import feeds_for, import_pass, sync_pass

_log = logging.getLogger(__name__)


@dataclass
class _Reach:
    """What one tracker's requests of this pass met."""

    answered: bool = False
    unavailable: str = ""


def _watch(api: GithubIssuesApi) -> _Reach:
    """Note how every request of ``api`` ends.

    The passes keep their errors to themselves, as text, so the client is watched instead.
    """
    reach = _Reach()
    send = api._request

    def watched(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 - passed through
        try:
            response = send(*args, **kwargs)
        except TrackerUnavailable as e:
            reach.unavailable = str(e)
            raise
        reach.answered = True
        return response

    api._request = watched  # type: ignore[method-assign]
    return reach


def _record(config: TorcaConfig, store: Store, reached: dict[str, _Reach]) -> None:
    now = datetime.now(UTC)
    for name, reach in reached.items():
        if not (reach.answered or reach.unavailable):
            continue
        ok = not reach.unavailable
        notice = outage.record(store, f"feeder:{name}", ok, now, reach.unavailable)
        if notice is not None:
            notify(notice, config.notify, store, now)


@flow(name="github_issues", persist_result=False, log_prints=False)
def github_issues() -> dict[str, object]:
    """Import trusted issues, then mirror progress back; return the counts and what was left."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    feeds = feeds_for(config)
    reached = {name: _watch(feed.api) for name, feed in feeds.items()}
    done = import_pass(config, store, feeds)
    # Skipped issues and unmapped repos only show here; say so where the operator looks.
    for name, why in done.skipped.items():
        _log.warning("github issues: %s skipped: %s", name, why)
    for repo, why in done.unmapped.items():
        _log.warning("github issues: %s is not imported: %s", repo, why)
    synced = sync_pass(config, store, {name: feed.api for name, feed in feeds.items()})
    for name, why in synced.failed.items():
        _log.warning("github issues: %s not synced: %s", name, why)
    if synced.unavailable:
        _log.warning("github issues: sync stopped: %s", synced.unavailable)
    _record(config, store, reached)
    return {
        **done.counts(),
        **synced.counts(),
        "unmapped_repos": done.unmapped,
        "skipped_issues": done.skipped,
    }
