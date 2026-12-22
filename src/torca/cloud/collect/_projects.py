"""Project facts shared by the ``project`` collector and the ``project.set`` request."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Mapping
from datetime import UTC

from torca.control.projects import StoredView
from torca.project_store import Stored


def project_digest(
    name: str,
    *,
    weight: int,
    max_running: int | None,
    stored: Mapping[str, Stored | StoredView],
    stored_queue: str | None,
    key: bytes,
) -> str:
    """The digest of what a ``project.set`` can change: the share and limit in effect, each stored
    value with when it was set, and the queue a person stored.

    HMAC-SHA256 with this installation's ``digest_key``, like the digest of a ticket. The Bridge
    computes it again inside the transaction of a change that names it (``expect.digest``).
    """
    picture = [
        "project",
        name,
        weight,
        max_running,
        {k: [v.value, v.set_at.astimezone(UTC).isoformat()] for k, v in stored.items()},
        stored_queue,
    ]
    text = json.dumps(picture, sort_keys=True, separators=(",", ":")).encode()
    return hmac.new(key, text, hashlib.sha256).hexdigest()


def shown_actor(actor: str | None) -> str | None:
    """Who set a value, as the service may see it: a member (``cloud:<member>``) as is, anyone
    else as ``cli``. The store holds ``cli:<user>@<host>``: a local user and host name."""
    if actor is None or actor.startswith("cloud:"):
        return actor
    return "cli"
