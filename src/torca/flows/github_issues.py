"""The ``github_issues`` flow: one GitHub Issues feeder and sync pass on the Bridge (SPEC R14).

A thin wrapper: it loads ``torca.toml``, opens the store, builds the real GitHub clients and calls
:func:`torca.core.github_feeder.import_pass`, then
:func:`torca.core.github_feeder.sync_pass`. ``torca bridge run`` serves it only when a
``github_issues`` tracker is configured, with concurrency limit 1, so two passes never overlap.
"""

from __future__ import annotations

import logging

from prefect import flow

from torca.config.load import load_config
from torca.core.github_feeder import feeds_for, import_pass, sync_pass
from torca.store import Store

_log = logging.getLogger(__name__)


@flow(name="github_issues", persist_result=False, log_prints=False)
def github_issues() -> dict[str, object]:
    """Import trusted issues, then mirror progress back; return the counts and what was left."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    feeds = feeds_for(config)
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
    return {
        **done.counts(),
        **synced.counts(),
        "unmapped_repos": done.unmapped,
        "skipped_issues": done.skipped,
    }
