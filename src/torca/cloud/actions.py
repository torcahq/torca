"""Host actions: the only requests this torca runs (``pause_host`` and ``resume_host``).

The service may put signed requests in ``sync_answer.requests``. The connector runs them only when
the owner set ``[cloud] host_actions = true`` and accepts the ``tickets`` scope, and only these two
names. This module holds the checks that need no connector state, in the order of SPEC-R3-UI §7.2,
and the two actions themselves, which call the same code as ``torca pause host:H`` and
``torca resume host:H``. :class:`torca.cloud.loop.Connector` keeps the ledger (a request id runs at
most once, also after a restart) and sends the results.

Nothing from a request reaches a shell, a path or a query: the only argument is a host name that
must match a strict pattern, and the scope is built here as ``host:<name>``, never parsed from the
request.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timedelta
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from pydantic import ValidationError

from torca.contracts.cloud.messages import ULID_PATTERN, RefusalCode, Request
from torca.contracts.cloud.requests import RequestArgs
from torca.contracts.cloud.requests.host_actions import PauseHostArgs, ResumeHostArgs
from torca.contracts.cloud.signing import CanonicalJsonError, from_b64url, signed_bytes
from torca.control import ControlError, NotFound, pauses
from torca.model import PauseScope
from torca.prefect_io import PrefectError
from torca.redact import redact

__all__ = [
    "ACTIONS",
    "MAX_LIFETIME",
    "MAX_SKEW",
    "Refused",
    "check",
    "is_request_id",
    "perform",
]

log = logging.getLogger(__name__)

SCOPE = "tickets"
"""The scope a host action needs: granted to the token and in ``[cloud] accept``."""

ACTIONS: dict[str, type[RequestArgs]] = {
    PauseHostArgs.NAME: PauseHostArgs,
    ResumeHostArgs.NAME: ResumeHostArgs,
}
"""The request names this torca runs. Any other name is refused."""

MAX_LIFETIME = timedelta(hours=1)
"""Longest ``expires_at - created_at`` accepted, so a ledger entry can be dropped soon after."""

MAX_SKEW = timedelta(minutes=5)
"""How far ahead of the Bridge's corrected time ``created_at`` may be."""

_REQUESTER = re.compile(r"cloud:[A-Za-z0-9][A-Za-z0-9._@+-]{0,62}")
_ID = re.compile(ULID_PATTERN)


class Refused(Exception):
    """A check failed; nothing ran. ``code`` is a ``RefusalCode`` value."""

    def __init__(self, code: str, reason: str, request: Request | None = None) -> None:
        super().__init__(f"{code}: {reason}")
        self.code = code
        self.reason = reason
        self.request = request
        """Set once the signature verified: the refusal is then about a real request."""


def is_request_id(value: object) -> bool:
    """True when ``value`` is a ULID, the form of every request id."""
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def _verify(raw: Mapping[str, Any], keys: Iterable[Mapping[str, Any]], now: datetime) -> None:
    """Check the Ed25519 signature against a key pinned at ``torca cloud connect``."""
    key_id, signature = raw.get("key_id"), raw.get("signature")
    if not isinstance(key_id, str) or not isinstance(signature, str):
        raise Refused(RefusalCode.BAD_SIGNATURE, "the request is not signed")
    for key in keys:
        if key.get("key_id") != key_id:
            continue
        if key.get("alg", "ed25519") != "ed25519":
            break
        not_after = key.get("not_after")
        if isinstance(not_after, str):
            try:
                if now > datetime.fromisoformat(not_after):
                    raise Refused(RefusalCode.BAD_SIGNATURE, "the signing key has expired")
            except (TypeError, ValueError):
                raise Refused(RefusalCode.BAD_SIGNATURE, "the signing key is not valid") from None
        try:
            public = Ed25519PublicKey.from_public_bytes(from_b64url(str(key.get("public_key"))))
            public.verify(from_b64url(signature), signed_bytes(raw, "request"))
        except (InvalidSignature, ValueError, CanonicalJsonError):
            raise Refused(RefusalCode.BAD_SIGNATURE, "the signature does not verify") from None
        return
    raise Refused(RefusalCode.BAD_SIGNATURE, "the request is signed with a key that is not pinned")


def check(
    raw: Mapping[str, Any],
    *,
    keys: Iterable[Mapping[str, Any]],
    now: datetime,
    local: datetime,
    bridge_id: str | None,
    epoch: str,
    token_scopes: Iterable[str],
    accept: Iterable[str],
) -> tuple[Request, RequestArgs]:
    """The request and its arguments, or :class:`Refused` for the first check that fails.

    ``now`` is the Bridge's time corrected by the service's clock, ``local`` its own clock. A
    request is expired when either says so, so a service (or a man in the middle) that sets its
    clock back cannot bring an old request to life. The signature is checked before anything else
    is believed; a ``Refused`` with ``request`` set is about a request that verified.
    """
    try:
        request = Request.model_validate(raw)
    except ValidationError:
        raise Refused(RefusalCode.BAD_REQUEST, "the request does not match the schema") from None
    _verify(raw, keys, now)
    try:
        return request, _after_signature(
            request, now, local, bridge_id, epoch, token_scopes, accept
        )
    except Refused as refused:
        refused.request = request
        raise


def _after_signature(
    request: Request,
    now: datetime,
    local: datetime,
    bridge_id: str | None,
    epoch: str,
    token_scopes: Iterable[str],
    accept: Iterable[str],
) -> RequestArgs:
    if bridge_id is None or request.bridge_id != bridge_id or request.epoch != epoch:
        raise Refused(RefusalCode.WRONG_BRIDGE, "the request is for another Bridge or epoch")
    if request.expires_at.tzinfo is None or request.created_at.tzinfo is None:
        raise Refused(RefusalCode.BAD_REQUEST, "times must carry a zone")
    if request.created_at - now > MAX_SKEW:
        raise Refused(RefusalCode.BAD_REQUEST, "the request is dated in the future")
    if request.expires_at - request.created_at > MAX_LIFETIME:
        raise Refused(RefusalCode.EXPIRED, "a request may not live longer than one hour")
    if now >= request.expires_at or local - MAX_SKEW >= request.expires_at:
        raise Refused(RefusalCode.EXPIRED, "the request has expired")
    if request.not_before is not None and (
        request.not_before.tzinfo is None or now < request.not_before
    ):
        raise Refused(RefusalCode.EXPIRED, "the request is not valid yet")
    model = ACTIONS.get(request.name)
    if model is None:
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "this torca does not know that request")
    if request.scope != SCOPE or SCOPE not in set(token_scopes) or SCOPE not in set(accept):
        raise Refused(
            RefusalCode.SCOPE_NOT_ACCEPTED, f"the {SCOPE!r} scope is not granted and accepted"
        )
    if _REQUESTER.fullmatch(request.created_by) is None:
        raise Refused(RefusalCode.BAD_REQUEST, "created_by must be cloud:<id>")
    try:
        return model.model_validate(request.args)
    except ValidationError:
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "the arguments do not fit the request") from None


def perform(
    config_path: str | None,
    request: Request,
    args: RequestArgs,
    *,
    record_event: Callable[[str, dict[str, Any], str], None],
) -> dict[str, Any]:
    """Run the action; returns the small result or raises :class:`Refused` (``failed``).

    ``record_event(type, data, dedup_key)`` writes the Bridge event; a failure to write it is
    logged and reported in the result, because the pause itself is already in force.
    """
    host = getattr(args, "host", None)
    if not isinstance(host, str):  # pragma: no cover - ACTIONS holds only host actions
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "no host")
    scope = PauseScope("host", host)
    who = request.created_by
    try:
        if isinstance(args, PauseHostArgs):
            done = pauses.pause(
                config_path,
                scope,
                reason=f"from torca Cloud: requested by {who} (request {request.id})",
                set_by=who,
                known_host_only=True,
            )
            result: dict[str, Any] = {"host": host, "paused": True, "since": done.pause.since}
            event = "cloud.host_paused"
        else:
            try:
                lifted = pauses.resume_host(config_path, host).removed
            except NotFound:
                lifted = []
            result = {"host": host, "lifted": bool(lifted)}
            event = "cloud.host_resumed"
    except (ControlError, PrefectError) as error:
        raise Refused(RefusalCode.FAILED, redact(str(error))[:300]) from None
    except Exception:
        log.exception("host action %s (%s) failed", request.id, request.name)
        raise Refused(RefusalCode.FAILED, "the action failed on the Bridge; see its log") from None
    result = {k: v.isoformat() if isinstance(v, datetime) else v for k, v in result.items()}
    try:
        record_event(
            event,
            {"host": host, "request_id": request.id, "requested_by": who},
            f"cloud-request:{request.id}",
        )
    except Exception:
        log.exception("could not write the event of request %s", request.id)
        result["event"] = False
    return result
