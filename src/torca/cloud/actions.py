"""Requests from the service: the checks every request passes, and running its handler.

The service may put signed requests in ``sync_answer.requests``. The connector runs one only when
the owner turned on its ``[cloud]`` switch (``host_actions`` for ``pause_host`` and
``resume_host``, ``ticket_actions`` for ``ticket.approve``, ``ticket.hold``,
``ticket.set_priority`` and ``ticket.move``) and accepts its scope. This module holds the checks
that need no connector state, in the order of SPEC-R3-UI §7.2, and :func:`perform`, which runs the
request's handler: one module per request in :mod:`torca.cloud.commands`, found by name
(:func:`torca.cloud.registry.handlers`), each calling the same ``torca.control`` function as the
command. :class:`torca.cloud.loop.Connector` keeps the ledger (a request id runs at most once, also
after a restart) and sends the results.

Nothing from a request reaches a shell, a path or a query: arguments are strict models (a host name
of a fixed pattern, whole ticket numbers, a few words), and scopes are built by the handlers, never
parsed from the request.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from pydantic import ValidationError

from torca.cloud import registry
from torca.cloud.registry import HandlerError, RequestHandler
from torca.contracts.cloud.messages import ULID_PATTERN, RefusalCode, Request
from torca.contracts.cloud.requests import RequestArgs
from torca.contracts.cloud.signing import CanonicalJsonError, from_b64url, signed_bytes
from torca.control import ControlError
from torca.control.tickets import TicketError
from torca.prefect_io import PrefectError
from torca.redact import redact

__all__ = [
    "MAX_LIFETIME",
    "MAX_SKEW",
    "Refused",
    "check",
    "enabled",
    "is_request_id",
    "perform",
]

log = logging.getLogger(__name__)

SCOPE = "tickets"
"""The scope every request of this torca needs: granted to the token and in ``[cloud] accept``."""

Handlers = Mapping[str, type[RequestHandler[Any]]]


def enabled(settings: Iterable[str], accept: Iterable[str]) -> dict[str, type[RequestHandler[Any]]]:
    """The handlers this Bridge runs now: their ``SETTING`` is on and their scope accepted.

    A request of any other name, also one whose switch is off, is refused as ``unknown_request``.
    """
    on, accepted = set(settings), set(accept)
    return {
        name: cls
        for name, cls in sorted(registry.handlers().items())
        if cls.SETTING in on and cls.SCOPE in accepted
    }


MAX_LIFETIME = timedelta(hours=1)
"""Longest ``expires_at - created_at`` accepted, so a ledger entry can be dropped soon after."""

MAX_SKEW = timedelta(minutes=5)
"""How far ahead of the Bridge's corrected time ``created_at`` may be."""

_REQUESTER = re.compile(r"cloud:[A-Za-z0-9][A-Za-z0-9._@+-]{0,62}")
_ID = re.compile(ULID_PATTERN)


class Refused(Exception):
    """A check failed; nothing ran. ``code`` is a ``RefusalCode`` value."""

    def __init__(
        self,
        code: str,
        reason: str,
        request: Request | None = None,
        result: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(f"{code}: {reason}")
        self.code = code
        self.reason = reason
        self.request = request
        """Set once the signature verified: the refusal is then about a real request."""
        self.result = dict(result or {})
        """What a handler that refused sent along (e.g. why each ticket was skipped)."""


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
    handlers: Handlers,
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
            request, now, local, bridge_id, epoch, token_scopes, accept, handlers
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
    handlers: Handlers,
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
    handler = handlers.get(request.name)
    if handler is None:
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "this torca does not know that request")
    scope = handler.SCOPE
    if request.scope != scope or scope not in set(token_scopes) or scope not in set(accept):
        raise Refused(
            RefusalCode.SCOPE_NOT_ACCEPTED, f"the {scope!r} scope is not granted and accepted"
        )
    model = handler.Args
    if _REQUESTER.fullmatch(request.created_by) is None:
        raise Refused(RefusalCode.BAD_REQUEST, "created_by must be cloud:<id>")
    try:
        return model.model_validate(request.args)
    except ValidationError:
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "the arguments do not fit the request") from None


@dataclass(frozen=True)
class _RequestContext:
    """:class:`torca.cloud.registry.RequestContext` for one request."""

    config_path: str | None
    installation: str
    epoch: str
    shared: frozenset[str]
    accepted: frozenset[str]
    request_id: str
    requested_by: str
    clock: Callable[[], datetime]

    def now(self) -> datetime:
        return self.clock()


def perform(
    ctx: registry.Context,
    request: Request,
    args: RequestArgs,
    *,
    handlers: Handlers,
    record_event: Callable[[str, dict[str, Any], str], None],
) -> dict[str, Any]:
    """Run the request's handler; returns its small result or raises :class:`Refused`.

    A refusal found while it runs (the ticket changed, a started ticket) keeps its code and makes
    the result ``refused``; ``Refused.result`` then carries what the handler sent along. Any
    other error is code ``failed``. ``record_event(type, data, dedup_key)`` writes the one Bridge
    event of a request that ran; a failure to write it is logged and reported in the result,
    because the change itself is already made.
    """
    handler = handlers[request.name]()
    who = request.created_by
    run_ctx = _RequestContext(
        config_path=ctx.config_path,
        installation=ctx.installation,
        epoch=ctx.epoch,
        shared=ctx.shared,
        accepted=ctx.accepted,
        request_id=request.id,
        requested_by=who,
        clock=ctx.now,
    )
    try:
        result = handler.run(run_ctx, args, request.expect.model_dump())
    except HandlerError as error:
        refusal = error.refusal
        raise Refused(refusal.code, redact(refusal.reason)[:300], result=error.result) from None
    except (ControlError, PrefectError, TicketError) as error:
        raise Refused(RefusalCode.FAILED, redact(str(error))[:300]) from None
    except Exception:
        log.exception("request %s (%s) failed", request.id, request.name)
        raise Refused(RefusalCode.FAILED, "the action failed on the Bridge; see its log") from None
    result = {k: v.isoformat() if isinstance(v, datetime) else v for k, v in result.items()}
    try:
        data = handler.event_data(args, result)
        record_event(
            handler.EVENT,
            {**data, "request_id": request.id, "requested_by": who},
            f"cloud-request:{request.id}",
        )
    except Exception:
        log.exception("could not write the event of request %s", request.id)
        result["event"] = False
    return result
