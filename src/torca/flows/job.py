"""The ``job`` flow: runs one job on a worker (SPEC §8.5).

Deployed on the pool as ``job/pool`` by :func:`torca.prefect_io.apply` with this module as its
entrypoint (:data:`torca.prefect_io.JOB_ENTRYPOINT`). The name and parameter are final; the body is
not written yet.
"""

from __future__ import annotations

from typing import Any

from prefect import flow


@flow(name="job")
def job(spec: dict[str, Any]) -> object:
    """Run the job described by ``spec`` (a ``torca.jobspec/1`` payload, SPEC §4.2)."""
    raise NotImplementedError("the job flow is not implemented yet")
