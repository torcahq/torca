"""The ``github_issues`` flow: one GitHub Issues feeder pass on the Bridge (SPEC R14).

A thin wrapper: it loads ``torca.toml``, opens the store, builds the real GitHub clients and calls
:func:`torca.core.github_feeder.import_pass`. ``torca bridge run`` serves it only when a
``github_issues`` tracker is configured, with concurrency limit 1, so two passes never overlap.
"""

from __future__ import annotations

import logging

from prefect import flow

from torca.config.load import load_config
from torca.core.github_feeder import feeds_for, import_pass
from torca.store import Store


_log = logging.getLogger(__name__)


@flow(name="github_issues", persist_result=False, log_prints=False)
def github_issues() -> dict[str, object]:
    """Import the trusted, labelled issues as tickets; return the counts and unmapped repos."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    done = import_pass(config, store, feeds_for(config))
    # Skipped issues and unmapped repos only show here; say so where the operator looks.
    for name, why in done.skipped.items():
        _log.warning("github issues: %s skipped: %s", name, why)
    for repo, why in done.unmapped.items():
        _log.warning("github issues: %s is not imported: %s", repo, why)
    return {**done.counts(), "unmapped_repos": done.unmapped, "skipped_issues": done.skipped}
