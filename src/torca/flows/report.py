"""The ``report`` flow: records a finished job on the Bridge (SPEC §3.2, §8.7).

Served by ``torca bridge run`` as :data:`torca.prefect_io.REPORT_DEPLOYMENT`. The name and
parameter are final; the body is not written yet.
"""

from __future__ import annotations

from typing import Any

from prefect import flow


@flow(name="report")
def report(result: dict[str, Any]) -> object:
    """Record ``result`` (a ``torca.jobresult/1`` payload, SPEC §4.3)."""
    raise NotImplementedError("the report flow is not implemented yet")
