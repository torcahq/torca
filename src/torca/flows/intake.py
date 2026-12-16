"""The ``intake`` flow: one dispatcher pass on the Bridge (SPEC §8.4).

Served by ``torca bridge run`` as :data:`torca.prefect_io.INTAKE_DEPLOYMENT`. The name and
parameters are final; the body is not written yet.
"""

from __future__ import annotations

from prefect import flow


@flow(name="intake")
def intake() -> object:
    """Hand ready tickets out as job runs."""
    raise NotImplementedError("the intake flow is not implemented yet")
