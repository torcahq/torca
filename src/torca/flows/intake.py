"""The ``intake`` flow: one dispatcher pass on the Bridge (SPEC §3.3, §8.4).

A thin wrapper: it loads ``torca.toml``, builds the real dependencies and calls
:func:`torca.core.intake.intake_pass`. ``torca bridge run`` serves it with concurrency limit 1, so
two passes never overlap (SPEC §3.6, barrier 1).
"""

from __future__ import annotations

from prefect import flow

from torca.config.load import load_config
from torca.core.intake import default_deps, intake_pass


@flow(name="intake", persist_result=False, log_prints=False)
def intake() -> dict[str, object]:
    """Claim and submit the ready tickets that have capacity; return what was done."""
    done = intake_pass(default_deps(load_config()), dry_run=False)
    return {
        "submitted": [c.spec.job_key for c in done.selected],
        "waiting": {str(ref): reason for ref, reason in done.waiting.items()},
    }
