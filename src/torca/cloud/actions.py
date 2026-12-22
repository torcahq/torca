"""Signed requests from the service: the checks, and running one handler found by name.

The service may put signed requests in ``sync_answer.requests``. The connector runs a request only
when its handler (:mod:`torca.cloud.commands`, found by :func:`torca.cloud.registry.handlers`) is
turned on by its ``[cloud]`` setting (``host_actions`` for ``pause_host`` and ``resume_host``,
``ticket_actions`` for the ``ticket.*`` requests, ``queue_actions`` for the ``queue.*`` ones) and
its scope is both granted and accepted. This module holds the checks that need no connector state,
in the order of SPEC-R3-UI §7.2, and :func:`perform`, which runs the handler.
:class:`torca.cloud.loop.Connector` keeps the ledger (a request id runs at most once, also after a
restart) and sends the results.

Nothing from a request reaches a shell, a path or a query: every argument model is strict, and a
handler calls the same ``torca.control`` function as the command it stands for.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from pydantic import ValidationError

from torca.cloud import registry
from torca.contracts.cloud.messages import ULID_PATTERN, RefusalCode, Request, SigningKey
from torca.contracts.cloud.requests import RequestArgs
from torca.contracts.cloud.signing import CanonicalJsonError, from_b64url, signed_bytes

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

Handlers = Mapping[str, type[registry.RequestHandler[Any]]]

MAX_LIFETIME = timedelta(hours=1)
"""Longest ``expires_at - created_at`` accepted, so a ledger entry can be dropped soon after."""

MAX_SKEW = timedelta(minutes=5)
"""How far ahead of the Bridge's corrected time ``created_at`` may be."""

_REQUESTER = re.compile(r"cloud:[A-Za-z0-9][A-Za-z0-9._@+-]{0,62}")
_ID = re.compile(ULID_PATTERN)


class Refused(Exception):
    """A check failed (nothing ran), or the handler refused or failed. ``code`` is a
    ``RefusalCode`` value; ``state`` the result's state; ``result`` what the handler found."""

    def __init__(
        self,
        code: str,
        reason: str,
        request: Request | None = None,
        *,
        state: Literal["refused", "failed"] = "refused",
        result: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(f"{code}: {reason}")
        self.code = code
        self.reason = reason
        self.request = request
        """Set once the signature verified: the refusal is then about a real request."""
        self.state = state
        self.result = result or {}


def enabled(settings: Mapping[str, bool], accept: Iterable[str]) -> Handlers:
    """The handlers this Bridge runs now: their setting is on and their scope accepted.

    ``settings`` maps each ``[cloud]`` switch (``host_actions``, ``ticket_actions``,
    ``queue_actions``) to its value.
    """
    accepted = set(accept)
    if not accepted or not any(settings.values()):
        return {}  # nothing is on: no handler is even looked up
    return {
        name: cls
        for name, cls in sorted(registry.handlers().items())
        if cls.SETTING is not None and settings.get(cls.SETTING) and cls.SCOPE in accepted
    }


def is_request_id(value: object) -> bool:
    """True when ``value`` is a ULID, the form of every request id."""
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def _verify(raw: Mapping[str, Any], keys: Iterable[SigningKey], now: datetime) -> None:
    """Check the Ed25519 signature against a key pinned at ``torca cloud connect``.

    ``keys`` are the ones that validated (:func:`torca.control.cloud.read_pinned`); the signature
    is checked over the request as received, unknown members included.
    """
    key_id, signature = raw.get("key_id"), raw.get("signature")
    if not isinstance(key_id, str) or not isinstance(signature, str):
        raise Refused(RefusalCode.BAD_SIGNATURE, "the request is not signed")
    for key in keys:
        if key.key_id != key_id:
            continue
        if key.alg != "ed25519":
            break
        if key.not_after is not None:
            try:
                expired = now > key.not_after
            except TypeError:  # a time without a zone: its moment is not known
                raise Refused(RefusalCode.BAD_SIGNATURE, "the signing key is not valid") from None
            if expired:
                raise Refused(RefusalCode.BAD_SIGNATURE, "the signing key has expired")
        try:
            public = Ed25519PublicKey.from_public_bytes(from_b64url(key.public_key))
            public.verify(from_b64url(signature), signed_bytes(raw, "request"))
        except (InvalidSignature, ValueError, CanonicalJsonError):
            raise Refused(RefusalCode.BAD_SIGNATURE, "the signature does not verify") from None
        return
    raise Refused(RefusalCode.BAD_SIGNATURE, "the request is signed with a key that is not pinned")


def check(
    raw: Mapping[str, Any],
    *,
    keys: Iterable[SigningKey],
    now: datetime,
    local: datetime,
    bridge_id: str | None,
    epoch: str,
    token_scopes: Iterable[str],
    accept: Iterable[str],
    handlers: Handlers,
) -> tuple[Request, RequestArgs]:
    """The request and its arguments, or :class:`Refused` for the first check that fails.

    ``handlers`` are the ones turned on (:func:`enabled`); any other name is ``unknown_request``.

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
    if _REQUESTER.fullmatch(request.created_by) is None:
        raise Refused(RefusalCode.BAD_REQUEST, "created_by must be cloud:<id>")
    try:
        return handler.Args.model_validate(request.args)
    except ValidationError:
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "the arguments do not fit the request") from None


@dataclass
class _RequestContext:
    """:class:`torca.cloud.registry.RequestContext` for one request."""

    config_path: str | None
    installation: str
    epoch: str
    shared: frozenset[str]
    accepted: frozenset[str]
    clock: Callable[[], datetime]
    request: Request
    writer: Callable[[str, dict[str, Any], str], None]
    event_failed: bool = field(default=False)

    def now(self) -> datetime:
        return self.clock()

    def record_event(self, type_: str, data: dict[str, Any]) -> None:
        try:
            self.writer(type_, data, f"cloud-request:{self.request.id}")
        except Exception:
            log.exception("could not write the event of request %s", self.request.id)
            self.event_failed = True


def perform(
    ctx: registry.Context,
    request: Request,
    args: RequestArgs,
    *,
    handlers: Handlers,
    record_event: Callable[[str, dict[str, Any], str], None],
) -> dict[str, Any]:
    """Run the request's handler; returns its small result or raises :class:`Refused`.

    ``record_event(type, data, dedup_key)`` writes the Bridge event; a failure to write it is
    logged and reported in the result (``"event": false``), because the change is already made.
    """
    handler = handlers.get(request.name)
    if handler is None:  # pragma: no cover - check() refused it already
        raise Refused(RefusalCode.UNKNOWN_REQUEST, "this torca does not know that request")
    rctx = _RequestContext(
        config_path=ctx.config_path,
        installation=ctx.installation,
        epoch=ctx.epoch,
        shared=ctx.shared,
        accepted=ctx.accepted,
        clock=ctx.now,
        request=request,
        writer=record_event,
    )
    try:
        result = dict(handler().run(rctx, args, request.expect))
    except registry.HandlerError as error:
        raise Refused(
            error.refusal.code,
            error.refusal.reason,
            request,
            state=error.state,
            result=error.result,
        ) from None
    except Exception:
        log.exception("request %s (%s) failed", request.id, request.name)
        raise Refused(
            RefusalCode.FAILED,
            "the action failed on the Bridge; see its log",
            request,
            state="failed",
        ) from None
    if rctx.event_failed:
        result["event"] = False
    return result
