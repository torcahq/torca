"""Named fault hooks for chaos tests (SPEC §12.2, cases C1 and C7).

The hooks themselves stay in the core, as :mod:`torca.faults`: the Bridge and the job code call
:func:`hit` at the points where a crash would hurt. This module re-exports them for tests.
"""

from torca.faults import ENV_VAR, FaultInjected, hit

__all__ = ["ENV_VAR", "FaultInjected", "hit"]
