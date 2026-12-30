"""Conformance suites for torca plug-ins: the public, versioned API.

Import from this package::

    from torca.testing.conformance import ForgeConformance, NotifierConformance

A forge with the optional merger methods also passes :class:`MergerForgeConformance`.

The names in ``__all__``, and the public names of :mod:`torca.testing.feeder`, are stable while
:data:`SUITE_VERSION` stays the same: none is removed or renamed, and no suite gains a required hook
or changes the signature of one. A suite may gain tests that check what its Protocol already
requires. Anything else changes :data:`SUITE_VERSION`. Every other name under ``torca.testing`` may
change in any release.

``pytest`` must be installed to import this package; torca does not depend on it.
"""

from torca.testing.conformance.forge import ForgeConformance
from torca.testing.conformance.merger import MergerForgeConformance
from torca.testing.conformance.notifier import FAILURES, MAX_SEND_S, NotifierConformance
from torca.testing.conformance.runner import RunnerConformance

SUITE_VERSION = "1"
"""The version of the public API of the suites and the feeder kit."""

__all__ = [
    "FAILURES",
    "MAX_SEND_S",
    "SUITE_VERSION",
    "ForgeConformance",
    "MergerForgeConformance",
    "NotifierConformance",
    "RunnerConformance",
]
