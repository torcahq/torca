"""The ``reconcile`` flow: one repair pass on the Bridge (SPEC §9).

Served by ``torca bridge run`` as :data:`torca.prefect_io.RECONCILE_DEPLOYMENT`. The name and
parameters are final; the body is not written yet.
"""

from __future__ import annotations

from prefect import flow


@flow(name="reconcile")
def reconcile() -> object:
    """Compare tickets, job runs and workers, and repair what disagrees."""
    raise NotImplementedError("the reconcile flow is not implemented yet")
