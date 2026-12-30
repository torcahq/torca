"""What is left of promote: the ``item.promoted`` event name.

``torca promote`` (pushing a result branch from torca repos to a forge) was removed with torca
repos: workers push to the forge themselves. Old ``item.promoted`` events stay in the store and are
still shown.
"""

from __future__ import annotations

__all__ = ["PROMOTED_EVENT"]

PROMOTED_EVENT = "item.promoted"
"""Recorded once per ticket and branch (dedup key ``item.promoted:<ticket id>:<branch>``)."""
