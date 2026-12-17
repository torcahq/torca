"""A fake torca Cloud service that speaks ``torca.cloud/1`` in memory (R3-FAKECLOUD).

Tests of the connector on a Bridge talk to :class:`FakeCloud` instead of the real service. It is a
Starlette app with the five calls of ``docs/cloud-protocol.md`` and keeps everything in memory:
connection tokens and their scopes, the Bridge's copy (records, events, positions), request
results, signed requests waiting for the Bridge, topics, log lines and token rotation.

Every message it receives is parsed with :func:`~torca.contracts.cloud.signing.loads_strict` and
checked against the JSON Schema of ``torca.cloud/1`` (the schema published as
``docs/schemas/cloud-1.json``) and the pydantic models; every answer it sends is checked the same
way. Requests are signed for real with Ed25519 (:class:`Ed25519Signer`), by default with the
**fake, public** test key of ``tests/contracts/cloud/signing.json``.

Faults are driven from the test through :meth:`FakeCloud.fail`, :meth:`FakeCloud.slow` and
:meth:`FakeCloud.drop_answer`; no monkeypatching::

    fake = FakeCloud()
    token = fake.add_token(scopes=("share", "tickets"))
    with fake.client(token.token) as http:
        fake.fail(429, retry_after_s=7, call="sync")
        ...

Only for tests: the keys and tokens it makes are fake, and nothing is written to disk.
"""

from __future__ import annotations

import asyncio
import gzip
import itertools
import secrets
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import jsonschema
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from pydantic import BaseModel, ValidationError
from starlette.applications import Starlette
from starlette.requests import Request as HttpRequest
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from torca.contracts.base import ContractVersionError
from torca.contracts.cloud.base import PROTOCOL, Topic
from torca.contracts.cloud.messages import (
    MESSAGES,
    ByeAnswer,
    EventPosition,
    HelloAnswer,
    Intervals,
    Limits,
    LogsAnswer,
    Message,
    Refusal,
    RefusalAnswer,
    RefusalCode,
    RotateAnswer,
    SigningKey,
    SyncAnswer,
    parse_message,
)
from torca.contracts.cloud.requests import all_requests
from torca.contracts.cloud.schema import json_schema
from torca.contracts.cloud.signing import (
    DuplicateMemberError,
    b64url,
    loads_strict,
    signed_bytes,
)

__all__ = [
    "CALLS",
    "NEXT_KEY_ID",
    "NEXT_KEY_SEED",
    "TEST_KEY_ID",
    "TEST_KEY_SEED",
    "AnswerDroppedError",
    "Call",
    "Ed25519Signer",
    "FakeBridge",
    "FakeCloud",
    "FakeToken",
    "Fault",
    "new_ulid",
]

TEST_KEY_ID = "test-2026-1"
TEST_KEY_SEED = b"torca-cloud-test-key-NOT-SECRET!"
"""The FAKE, public test key of ``tests/contracts/cloud/signing.json``; for tests only."""

NEXT_KEY_ID = "test-2027-1"
NEXT_KEY_SEED = b"torca-cloud-next-key-NOT-SECRET!"
"""The FAKE, public next key of ``signing.json``, for key-change tests."""

CALLS = ("hello", "sync", "logs", "rotate", "bye")
"""The calls, each at ``/connect/v1/<call>``."""

FAKE_TOKEN_PREFIX = "torca_c_FAKE"  # noqa: S105 - a marker, not a secret
"""Every token this fake makes starts with this, so a leaked one is recognisable as fake."""

TAKEOVER_AFTER = timedelta(minutes=2)
"""Another instance may take a token over after this long without a call (SPEC-R3-UI §3.6)."""

OLD_TOKEN_GRACE = timedelta(hours=24)
"""The old token works at most this long after ``rotate`` (SPEC-R3-UI §4.5)."""

_STATUS: dict[str, int] = {
    RefusalCode.BAD_REQUEST: 400,
    RefusalCode.UNAUTHORIZED: 401,
    RefusalCode.OTHER_INSTANCE: 409,
    RefusalCode.OTHER_INSTALLATION: 409,
    RefusalCode.TOO_LARGE: 413,
    RefusalCode.UPGRADE_REQUIRED: 426,
    RefusalCode.RATE_LIMITED: 429,
    RefusalCode.UNAVAILABLE: 500,
}

_CODE_FOR_STATUS: dict[int, str] = {
    400: RefusalCode.BAD_REQUEST,
    401: RefusalCode.UNAUTHORIZED,
    409: RefusalCode.OTHER_INSTANCE,
    413: RefusalCode.TOO_LARGE,
    426: RefusalCode.UPGRADE_REQUIRED,
    429: RefusalCode.RATE_LIMITED,
    500: RefusalCode.UNAVAILABLE,
    503: RefusalCode.UNAVAILABLE,
}

BASE_URL = "https://cloud.example.org"
"""The base URL of :meth:`FakeCloud.client`; nothing resolves it, the transport is in memory."""

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def new_ulid(now: datetime | None = None) -> str:
    """A ULID (26 characters of Crockford base32): 48 bits of milliseconds, 80 random bits."""
    moment = now or datetime.now(UTC)
    value = (int(moment.timestamp() * 1000) << 80) | secrets.randbits(80)
    return "".join(_CROCKFORD[(value >> (5 * i)) & 31] for i in reversed(range(26)))


def _wire_time(moment: datetime) -> str:
    """RFC 3339 in UTC with ``Z``, whole seconds."""
    return moment.astimezone(UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


# Signing ----------------------------------------------------------------------------------------


class Ed25519Signer:
    """A :class:`~torca.contracts.cloud.signing.Signer` for the fake service.

    Uses ``cryptography``, which is installed in the development environment (not a dependency of
    torca itself); the Bridge side's :class:`~torca.contracts.cloud.signing.Verifier` is R3-CMDCORE.
    """

    def __init__(self, key_id: str, seed: bytes) -> None:
        if len(seed) != 32:
            raise ValueError("an Ed25519 seed is 32 bytes")
        self._key_id = key_id
        self._key = Ed25519PrivateKey.from_private_bytes(seed)

    @classmethod
    def test_key(cls) -> Ed25519Signer:
        """The FAKE test key of ``signing.json`` (key id ``test-2026-1``)."""
        return cls(TEST_KEY_ID, TEST_KEY_SEED)

    @classmethod
    def next_test_key(cls) -> Ed25519Signer:
        """The FAKE next key of ``signing.json`` (key id ``test-2027-1``)."""
        return cls(NEXT_KEY_ID, NEXT_KEY_SEED)

    @classmethod
    def generate(cls, key_id: str = "fake-key") -> Ed25519Signer:
        """A fresh random key, for tests that must not share the fixture key."""
        return cls(key_id, secrets.token_bytes(32))

    @property
    def key_id(self) -> str:
        """The id the key is published under in ``hello_answer.keys``."""
        return self._key_id

    @property
    def public_key(self) -> str:
        """The raw 32-byte public key, base64url without padding."""
        raw = self._key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        return b64url(raw)

    def sign(self, data: bytes) -> bytes:
        """The 64-byte Ed25519 signature of ``data``."""
        return self._key.sign(data)

    def signing_key(self, not_after: datetime | None = None) -> dict[str, Any]:
        """This key as a ``SigningKey`` object of ``hello_answer.keys`` (unchained)."""
        return {
            "key_id": self.key_id,
            "alg": "ed25519",
            "public_key": self.public_key,
            "not_after": _wire_time(not_after) if not_after else None,
            "signed_by": None,
            "signature": None,
        }

    def chain(self, successor: Ed25519Signer, not_after: datetime | None = None) -> dict[str, Any]:
        """``successor`` as the next key, signed by this one over the ``key`` prefix."""
        entry = successor.signing_key(not_after)
        entry["signed_by"] = self.key_id
        entry["signature"] = b64url(self.sign(signed_bytes(entry, "key")))
        return entry


# State ------------------------------------------------------------------------------------------


@dataclass
class FakeBridge:
    """What the fake service knows about one Bridge: its copy and what waits for it."""

    bridge_id: str
    name: str = "Bridge"
    installation: str | None = None
    """Bound by the first ``hello``; another installation then gets ``409 other_installation``."""
    epoch: str | None = None
    instance_id: str | None = None
    last_call: datetime | None = None
    policy: dict[str, Any] = field(default_factory=dict)
    torca_version: str | None = None
    clock_offset_s: float = 0.0
    """The Bridge's clock minus the service's, from the last call."""
    positions: dict[str, EventPosition] = field(default_factory=dict)
    """Last event id per table, per epoch."""
    records: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    """The current copy: ``(kind, key)`` to the record as received."""
    events: dict[tuple[str, str, int], dict[str, Any]] = field(default_factory=dict)
    """Every event received, on ``(epoch, table, id)``; a repeat is ignored."""
    results: dict[str, dict[str, Any]] = field(default_factory=dict)
    """Request results as received, by request id (the first one wins)."""
    pending: dict[str, dict[str, Any]] = field(default_factory=dict)
    """Signed requests without a result yet, by id; sent in every ``sync_answer`` until then."""
    cancelled: list[str] = field(default_factory=list)
    """Requests dropped because the epoch changed (SPEC-R3-UI §3.6)."""
    topics: dict[str, dict[str, Any]] = field(default_factory=dict)
    logs: dict[tuple[str, str], dict[int, str]] = field(default_factory=dict)
    """Log lines on ``(epoch, run id)``, by line index."""
    log_ends: set[tuple[str, str]] = field(default_factory=set)
    tails: dict[tuple[str, str], list[str]] = field(default_factory=dict)
    full_syncs: int = 0
    prefect: str = "ok"
    events_left: int = 0
    rotate: bool = False
    resync: bool = False
    next_interval_s: int | None = None
    """Overrides the interval chosen from :attr:`topics`."""

    def position(self, epoch: str | None = None) -> EventPosition:
        """The stored position under ``epoch`` (the current one by default)."""
        key = epoch if epoch is not None else self.epoch
        return self.positions.get(key or "", EventPosition())

    def log_lines(self, run_id: str, epoch: str | None = None) -> list[str]:
        """The contiguous lines of one run received so far, from line 0."""
        lines = self.logs.get((epoch or self.epoch or "", run_id), {})
        return [lines[i] for i in itertools.takewhile(lines.__contains__, itertools.count())]


@dataclass
class FakeToken:
    """A connection token. The text is fake and starts with ``torca_c_FAKE``."""

    token: str
    bridge: FakeBridge
    scopes: tuple[str, ...] = ("share",)
    revoked: bool = False
    expires_at: datetime | None = None
    replaces: str | None = None
    """The old token this one was rotated from; the first call with this one ends the old one."""


@dataclass
class Fault:
    """One fault waiting for a call. See :meth:`FakeCloud.fail` and friends."""

    kind: str
    """``status``, ``slow`` or ``drop``."""
    call: str | None = None
    """Only this call (``hello``, ``sync`` …); ``None`` for any."""
    times: int = 1
    status: int = 500
    code: str | None = None
    retry_after_s: int | None = None
    seconds: float = 0.0

    def matches(self, call: str) -> bool:
        return self.times > 0 and self.call in (None, call)


@dataclass
class Call:
    """One call as the fake saw it, for assertions."""

    call: str
    token: str | None
    status: int
    body: dict[str, Any] | None
    answer: dict[str, Any] | None
    dropped: bool = False
    fault: str | None = None


class AnswerDroppedError(httpx.ReadError):
    """Raised to the client when the fake stored a call's effect but drops its answer.

    An ``httpx.ReadError``, so a client sees what it sees when a connection breaks after sending.
    """


class _Refused(Exception):
    def __init__(
        self,
        code: str,
        reason: str = "",
        *,
        status: int | None = None,
        retry_after_s: int | None = None,
        protocols: list[str] | None = None,
    ) -> None:
        super().__init__(reason or code)
        self.code = code
        self.reason = reason
        self.status = status or _STATUS.get(code, 400)
        self.retry_after_s = retry_after_s
        self.protocols = protocols


# The service ------------------------------------------------------------------------------------


class FakeCloud:
    """An in-memory torca Cloud for connector tests. :attr:`app` is the Starlette app.

    ``clock`` gives the service's time (default: the real UTC time); ``sleep`` is awaited for
    :meth:`slow` faults (default :func:`asyncio.sleep`), so a test can make slowness free.
    """

    def __init__(
        self,
        *,
        signer: Ed25519Signer | None = None,
        next_signer: Ed25519Signer | None = None,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        intervals: Intervals | None = None,
        limits: Limits | None = None,
        protocols: Sequence[str] = (PROTOCOL,),
        schema: Mapping[str, Any] | None = None,
    ) -> None:
        self.signer = signer or Ed25519Signer.test_key()
        self.next_signer = next_signer
        self.clock = clock or (lambda: datetime.now(UTC))
        self.sleep = sleep or asyncio.sleep
        self.intervals = intervals or Intervals()
        self.limits = limits or Limits()
        self.protocols = list(protocols)
        self.tokens: dict[str, FakeToken] = {}
        self.bridges: dict[str, FakeBridge] = {}
        self.calls: list[Call] = []
        self.faults: list[Fault] = []
        self._lock = threading.RLock()
        self._schema = dict(schema) if schema is not None else json_schema()
        jsonschema.Draft202012Validator.check_schema(self._schema)
        self._validators: dict[str, jsonschema.protocols.Validator] = {}
        self.app = Starlette(
            routes=[
                Route(f"/connect/v1/{call}", self._endpoint(call), methods=["POST"])
                for call in CALLS
            ]
        )

    # Setup --------------------------------------------------------------------------------------

    def add_token(
        self,
        token: str | None = None,
        *,
        scopes: Sequence[str] = ("share",),
        bridge_id: str | None = None,
        bridge_name: str = "Bridge",
    ) -> FakeToken:
        """A new connection token for a Bridge (a new Bridge unless ``bridge_id`` names one)."""
        with self._lock:
            bridge = self.bridges.get(bridge_id or "")
            if bridge is None:
                bridge = FakeBridge(bridge_id or f"brg_{secrets.token_hex(3)}", name=bridge_name)
                self.bridges[bridge.bridge_id] = bridge
            text = token or f"{FAKE_TOKEN_PREFIX}{secrets.token_hex(16)}"
            entry = FakeToken(text, bridge, tuple(dict.fromkeys(("share", *scopes))))
            self.tokens[text] = entry
            return entry

    def revoke(self, token: str) -> None:
        """Revoke a token: the next call with it gets ``401``; open requests are cancelled."""
        with self._lock:
            entry = self.tokens[token]
            entry.revoked = True
            bridge = entry.bridge
            bridge.cancelled.extend(bridge.pending)
            bridge.pending.clear()

    def bridge(self, token: str) -> FakeBridge:
        """The Bridge a token belongs to."""
        return self.tokens[token].bridge

    def transport(self) -> httpx.BaseTransport:
        """A synchronous ``httpx`` transport that calls the app in memory (no socket)."""
        return _SyncAsgiTransport(httpx.ASGITransport(app=self.app))

    def async_transport(self) -> httpx.AsyncBaseTransport:
        """The same for ``httpx.AsyncClient``."""
        return httpx.ASGITransport(app=self.app)

    def client(self, token: str | None = None, *, timeout: float = 30.0) -> httpx.Client:
        """An ``httpx.Client`` on :meth:`transport`, with the token; never follows redirects."""
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        return httpx.Client(
            transport=self.transport(),
            base_url=BASE_URL,
            headers=headers,
            follow_redirects=False,
            timeout=timeout,
        )

    # What the service asks of the Bridge --------------------------------------------------------

    def request(
        self,
        token: str,
        name: str,
        args: Mapping[str, Any] | None = None,
        *,
        scope: str | None = None,
        expect: Mapping[str, Any] | None = None,
        created_by: str = "cloud:mem_fake",
        ttl: timedelta = timedelta(minutes=5),
        delay: timedelta = timedelta(0),
        epoch: str | None = None,
        extra: Mapping[str, Any] | None = None,
        signer: Ed25519Signer | None = None,
    ) -> dict[str, Any]:
        """Queue a signed request for the Bridge of ``token`` and return it as sent.

        ``scope`` defaults to the request's ``SCOPE`` from the registry. ``extra`` adds members
        (unknown to this torca, for forward-compatibility tests); they are signed too. The request
        goes out in every ``sync_answer`` until the Bridge reports a result for its id.
        """
        with self._lock:
            entry = self.tokens[token]
            bridge = entry.bridge
            if scope is None:
                known = all_requests().get(name)
                if known is None:
                    raise ValueError(f"unknown request {name!r}: pass scope=")
                scope = known.SCOPE
            now = self.clock()
            key = signer or self.signer
            raw: dict[str, Any] = {
                "id": new_ulid(now),
                "name": name,
                "scope": scope,
                "bridge_id": bridge.bridge_id,
                "epoch": epoch or bridge.epoch or "",
                "args": dict(args or {}),
                "expect": {"state": None, "changed_at": None, "digest": None, **(expect or {})},
                "created_by": created_by,
                "created_at": _wire_time(now),
                "not_before": _wire_time(now + delay) if delay else None,
                "expires_at": _wire_time(now + ttl),
                "key_id": key.key_id,
                **(extra or {}),
            }
            raw["signature"] = b64url(key.sign(signed_bytes(raw, "request")))
            bridge.pending[raw["id"]] = raw
            return raw

    def watch(self, token: str, topic: str, args: Mapping[str, Any] | None = None) -> None:
        """Someone looks at ``topic`` (e.g. ``log:<run id>``) until :meth:`unwatch`."""
        with self._lock:
            Topic(name=topic)  # check the name
            self.tokens[token].bridge.topics[topic] = {
                "name": topic,
                "since": _wire_time(self.clock()),
                "args": dict(args or {}),
            }

    def unwatch(self, token: str, topic: str) -> None:
        """Nobody looks at ``topic`` any more."""
        with self._lock:
            self.tokens[token].bridge.topics.pop(topic, None)

    def ask_rotate(self, token: str) -> None:
        """The next ``sync_answer`` carries ``rotate: true`` until a ``rotate`` call arrives."""
        with self._lock:
            self.tokens[token].bridge.rotate = True

    def ask_resync(self, token: str) -> None:
        """The next ``sync_answer`` carries ``resync: true`` (once)."""
        with self._lock:
            self.tokens[token].bridge.resync = True

    # Faults -------------------------------------------------------------------------------------

    def fail(
        self,
        status: int,
        *,
        call: str | None = None,
        times: int = 1,
        code: str | None = None,
        retry_after_s: int | None = None,
    ) -> Fault:
        """Answer the next ``times`` calls (of ``call``, or any) with ``status`` and a refusal.

        The code follows the status (401 ``unauthorized``, 409 ``other_instance``, 426
        ``upgrade_required``, 429 ``rate_limited``, 500 ``unavailable`` …) unless ``code`` is
        given. A 429 carries ``Retry-After`` and ``retry_after_s`` (default 1 s). Nothing is stored.
        """
        if status == 429 and retry_after_s is None:
            retry_after_s = 1
        fault = Fault(
            "status",
            call=call,
            times=times,
            status=status,
            code=code or _CODE_FOR_STATUS.get(status, RefusalCode.UNAVAILABLE),
            retry_after_s=retry_after_s,
        )
        return self._add_fault(fault)

    def slow(self, seconds: float, *, call: str | None = None, times: int = 1) -> Fault:
        """Wait ``seconds`` (with :attr:`sleep`) before handling the next ``times`` calls."""
        return self._add_fault(Fault("slow", call=call, times=times, seconds=seconds))

    def drop_answer(self, *, call: str | None = None, times: int = 1) -> Fault:
        """Handle the next ``times`` calls fully, store their effect, then drop the answer.

        The client gets :class:`AnswerDroppedError` (an ``httpx.ReadError``) instead of an answer,
        so it cannot know whether the call was stored; its retry must be idempotent.
        """
        return self._add_fault(Fault("drop", call=call, times=times))

    def clear_faults(self) -> None:
        """Forget every fault not yet used."""
        with self._lock:
            self.faults.clear()

    def _add_fault(self, fault: Fault) -> Fault:
        if fault.call is not None and fault.call not in CALLS:
            raise ValueError(f"unknown call {fault.call!r}; one of {CALLS}")
        with self._lock:
            self.faults.append(fault)
        return fault

    def _take_fault(self, kind: str, call: str) -> Fault | None:
        with self._lock:
            for fault in self.faults:
                if fault.kind == kind and fault.matches(call):
                    fault.times -= 1
                    if fault.times <= 0:
                        self.faults.remove(fault)
                    return fault
        return None

    # Schema -------------------------------------------------------------------------------------

    def validate(self, message: Mapping[str, Any]) -> None:
        """Check a message against the JSON Schema of its ``message`` and the record kinds.

        Raises ``jsonschema.ValidationError`` or ``ValueError``.
        """
        name = message.get("message")
        if not isinstance(name, str) or name not in MESSAGES:
            raise ValueError(f"unknown message {name!r}")
        self._validator(MESSAGES[name].__name__).validate(message)
        kinds: dict[str, str] = self._schema.get("x-torca-kinds", {})
        for record in message.get("records", []):
            ref = kinds.get(record.get("kind"))
            if ref is not None:  # a kind this torca does not know is kept untyped
                self._validator(ref.rsplit("/", 1)[1]).validate(record.get("data", {}))

    def _validator(self, definition: str) -> jsonschema.protocols.Validator:
        found = self._validators.get(definition)
        if found is None:
            if definition not in self._schema.get("$defs", {}):
                raise ValueError(f"no schema for {definition!r}")
            document = {"$ref": f"#/$defs/{definition}", "$defs": self._schema["$defs"]}
            found = jsonschema.Draft202012Validator(document)
            self._validators[definition] = found
        return found

    # HTTP ---------------------------------------------------------------------------------------

    def _endpoint(self, call: str) -> Callable[[HttpRequest], Awaitable[Response]]:
        async def endpoint(request: HttpRequest) -> Response:
            return await self._handle(call, request)

        return endpoint

    async def _handle(self, call: str, request: HttpRequest) -> Response:
        token = _bearer(request.headers.get("authorization", ""))
        body: dict[str, Any] | None = None
        log = Call(call=call, token=token, status=0, body=None, answer=None)
        try:
            failure = self._take_fault("status", call)
            if failure is not None:
                log.fault = f"status:{failure.status}"
                raise _Refused(
                    failure.code or RefusalCode.UNAVAILABLE,
                    f"fault injected by the test: {failure.status}",
                    status=failure.status,
                    retry_after_s=failure.retry_after_s,
                    protocols=self.protocols if failure.status == 426 else None,
                )
            slow = self._take_fault("slow", call)
            if slow is not None:
                log.fault = f"slow:{slow.seconds}"
                await self.sleep(slow.seconds)
            body = await self._read(request)
            log.body = body
            with self._lock:
                entry = self._authorize(token)
                answer = self._dispatch(call, entry, body)
            status = 200
        except _Refused as refused:
            status = refused.status
            answer = RefusalAnswer(
                refusal=Refusal(
                    code=refused.code,
                    reason=refused.reason,
                    retry_after_s=refused.retry_after_s,
                    protocols=refused.protocols,
                )
            ).model_dump(mode="json")
        self.validate(answer)  # the fake's own answers must fit the schema too
        parse_message(answer)
        log.status = status
        log.answer = answer
        dropped = status == 200 and self._take_fault("drop", call) is not None
        log.dropped = dropped
        with self._lock:
            self.calls.append(log)
        if dropped:
            log.fault = "drop"
            raise AnswerDroppedError(f"{call}: answer dropped after storing (fault injected)")
        headers = {}
        retry = answer.get("refusal", {}).get("retry_after_s")
        if retry is not None:
            headers["Retry-After"] = str(retry)
        return JSONResponse(answer, status_code=status, headers=headers)

    async def _read(self, request: HttpRequest) -> dict[str, Any]:
        raw = await request.body()
        if request.headers.get("content-encoding", "").lower() == "gzip":
            try:
                raw = gzip.decompress(raw)
            except (OSError, EOFError) as exc:
                raise _Refused(RefusalCode.BAD_REQUEST, "body is not valid gzip") from exc
        if len(raw) > self.limits.max_body_bytes:
            raise _Refused(RefusalCode.TOO_LARGE, "body over max_body_bytes")
        try:
            body = loads_strict(raw)
        except DuplicateMemberError as exc:
            raise _Refused(RefusalCode.BAD_REQUEST, str(exc)) from exc
        except ValueError as exc:  # JSONDecodeError, UnicodeDecodeError, not an object
            raise _Refused(RefusalCode.BAD_REQUEST, f"not a JSON object: {exc}") from exc
        schema = body.get("schema")
        if isinstance(schema, str) and schema != PROTOCOL and schema.startswith("torca.cloud/"):
            raise _Refused(
                RefusalCode.UPGRADE_REQUIRED,
                f"this service does not speak {schema}",
                protocols=self.protocols,
            )
        return body

    def _authorize(self, token: str | None) -> FakeToken:
        entry = self.tokens.get(token or "")
        now = self.clock()
        if entry is None or entry.revoked:
            raise _Refused(RefusalCode.UNAUTHORIZED, "token unknown or revoked")
        if entry.expires_at is not None and now >= entry.expires_at:
            raise _Refused(RefusalCode.UNAUTHORIZED, "token expired")
        return entry

    def _dispatch(self, call: str, entry: FakeToken, body: dict[str, Any]) -> dict[str, Any]:
        if body.get("message") != call:
            raise _Refused(
                RefusalCode.BAD_REQUEST, f"/connect/v1/{call} takes {call!r}, not a different one"
            )
        try:
            self.validate(body)
            message = parse_message(body)
        except ContractVersionError as exc:
            raise _Refused(
                RefusalCode.UPGRADE_REQUIRED, str(exc), protocols=self.protocols
            ) from exc
        except (jsonschema.ValidationError, ValidationError, ValueError) as exc:
            raise _Refused(RefusalCode.BAD_REQUEST, _short(exc)) from exc
        handler: dict[
            str, Callable[[FakeToken, dict[str, Any], Message], BaseModel | dict[str, Any]]
        ] = {
            "hello": self._hello,
            "sync": self._sync,
            "logs": self._logs,
            "rotate": self._rotate,
            "bye": self._bye,
        }
        answer = handler[call](entry, body, message)
        # A successful call with a rotated token ends the token it replaced (SPEC-R3-UI §4.5).
        if entry.replaces is not None:
            old = self.tokens.get(entry.replaces)
            if old is not None:
                old.revoked = True
            entry.replaces = None
        return answer.model_dump(mode="json") if isinstance(answer, BaseModel) else answer

    # Calls --------------------------------------------------------------------------------------

    def _note_clock(self, bridge: FakeBridge, body: Mapping[str, Any]) -> None:
        now = self.clock()
        clock = body.get("clock")
        if isinstance(clock, str):
            sent = datetime.fromisoformat(clock)
            bridge.clock_offset_s = (sent - now).total_seconds()
        bridge.last_call = now

    def _hello(self, entry: FakeToken, body: dict[str, Any], _message: Message) -> BaseModel:
        bridge = entry.bridge
        if not set(body.get("protocols", [PROTOCOL])) & set(self.protocols):
            raise _Refused(
                RefusalCode.UPGRADE_REQUIRED,
                "no common protocol version",
                protocols=self.protocols,
            )
        if bridge.installation not in (None, body["installation"]):
            raise _Refused(
                RefusalCode.OTHER_INSTALLATION, "this token belongs to another installation"
            )
        self._check_instance(bridge, body["instance_id"], taking_over=True)
        bridge.installation = body["installation"]
        bridge.instance_id = body["instance_id"]
        bridge.policy = body.get("policy", {})
        bridge.torca_version = body["torca_version"]
        if bridge.epoch is not None and body["epoch"] != bridge.epoch:
            # A restored store: requests not yet run are cancelled, the copy is rebuilt.
            bridge.cancelled.extend(bridge.pending)
            bridge.pending.clear()
            bridge.records.clear()
        bridge.epoch = body["epoch"]
        self._note_clock(bridge, body)
        now = self.clock()
        keys = [self.signer.signing_key()]
        if self.next_signer is not None:
            keys.append(self.signer.chain(self.next_signer))
        return HelloAnswer.model_validate(
            {
                "protocol": PROTOCOL,
                "bridge_id": bridge.bridge_id,
                "bridge_name": bridge.name,
                "scopes": list(entry.scopes),
                "keys": [SigningKey.model_validate(key) for key in keys],
                "intervals": self.intervals,
                "limits": self.limits,
                "position": bridge.position(),
                "clock": now,
            }
        )

    def _check_instance(self, bridge: FakeBridge, instance_id: str, *, taking_over: bool) -> None:
        if bridge.instance_id in (None, instance_id):
            return
        idle = bridge.last_call is None or self.clock() - bridge.last_call >= TAKEOVER_AFTER
        if not (taking_over and idle):
            raise _Refused(RefusalCode.OTHER_INSTANCE, "another connector uses this token")

    def _session(self, entry: FakeToken, body: Mapping[str, Any]) -> FakeBridge:
        bridge = entry.bridge
        if bridge.instance_id is None:
            raise _Refused(RefusalCode.BAD_REQUEST, "say hello first")
        if "instance_id" in body:
            self._check_instance(bridge, body["instance_id"], taking_over=False)
        self._note_clock(bridge, body)
        return bridge

    def _sync(
        self, entry: FakeToken, body: dict[str, Any], _message: Message
    ) -> BaseModel | dict[str, Any]:
        bridge = self._session(entry, body)
        now = self.clock()
        if body["epoch"] != bridge.epoch:
            return SyncAnswer(position=bridge.position(), resync=True, clock=now)
        records = body.get("records", [])
        removed = body.get("removed", [])
        events = body.get("events", [])
        if len(records) + len(removed) > self.limits.max_records:
            raise _Refused(RefusalCode.TOO_LARGE, "more records than max_records")
        if len(events) > self.limits.max_events:
            raise _Refused(RefusalCode.TOO_LARGE, "more events than max_events")
        if body.get("full"):
            bridge.records.clear()
            bridge.full_syncs += 1
        for record in records:
            bridge.records[(record["kind"], record["key"])] = record
        for gone in removed:
            bridge.records.pop((gone["kind"], gone["key"]), None)
        epoch = bridge.epoch or ""
        position = bridge.position().model_copy()
        for event in events:
            bridge.events.setdefault((epoch, event["table"], event["id"]), event)
            if event["table"] in ("events", "ticket_events"):
                current = getattr(position, event["table"])
                setattr(position, event["table"], max(current, event["id"]))
        bridge.positions[epoch] = position
        for result in body.get("results", []):
            bridge.results.setdefault(result["id"], result)
            bridge.pending.pop(result["id"], None)
        bridge.prefect = body.get("prefect", "ok")
        bridge.events_left = body.get("events_left", 0)
        interval = bridge.next_interval_s or (
            self.intervals.watched_s if bridge.topics else self.intervals.idle_s
        )
        resync, bridge.resync = bridge.resync, False
        answer = {
            "position": position,
            "requests": list(bridge.pending.values()),
            "topics": list(bridge.topics.values()),
            "next_interval_s": interval,
            "resync": resync,
            "rotate": bridge.rotate,
            "clock": now,
        }
        out = SyncAnswer.model_validate(answer).model_dump(mode="json")
        # Requests go out as signed: unknown members included, never rebuilt from the model.
        out["requests"] = answer["requests"]
        return out

    def _logs(self, entry: FakeToken, body: dict[str, Any], _message: Message) -> BaseModel:
        bridge = self._session(entry, body)
        lines: list[str] = body.get("lines", [])
        if sum(len(line.encode("utf-8")) for line in lines) > self.limits.max_log_chunk_bytes:
            raise _Refused(RefusalCode.TOO_LARGE, "chunk over max_log_chunk_bytes")
        key = (body["epoch"], body["run_id"])
        if body.get("tail"):
            bridge.tails.setdefault(key, list(lines))
            return LogsAnswer(stop=True)
        stored = bridge.logs.setdefault(key, {})
        for index, line in enumerate(lines, start=body["offset"]):
            stored.setdefault(index, line)
        if body.get("end"):
            bridge.log_ends.add(key)
        watched = f"log:{body['run_id']}" in bridge.topics
        if body.get("end") or not watched:
            return LogsAnswer(stop=True)
        return LogsAnswer(next_offset=len(bridge.log_lines(body["run_id"], body["epoch"])))

    def _rotate(self, entry: FakeToken, body: dict[str, Any], _message: Message) -> BaseModel:
        bridge = entry.bridge
        self._note_clock(bridge, body)
        new = body["new_token"]
        now = self.clock()
        existing = self.tokens.get(new)
        if existing is not None and existing.replaces != entry.token:
            raise _Refused(RefusalCode.BAD_REQUEST, "that token is taken")
        expires = entry.expires_at or now + OLD_TOKEN_GRACE
        if existing is None:
            self.tokens[new] = FakeToken(new, bridge, entry.scopes, replaces=entry.token)
            entry.expires_at = expires
        bridge.rotate = False
        return RotateAnswer(old_token_expires_at=expires)

    def _bye(self, entry: FakeToken, body: dict[str, Any], _message: Message) -> BaseModel:
        bridge = entry.bridge
        self._note_clock(bridge, body)
        bridge.instance_id = None  # another instance may start at once
        return ByeAnswer()


class _SyncAsgiTransport(httpx.BaseTransport):
    """Runs each request through ``httpx.ASGITransport`` in a fresh event loop.

    Exceptions of the app (such as :class:`AnswerDroppedError`) reach the caller unchanged.
    """

    def __init__(self, inner: httpx.ASGITransport) -> None:
        self._inner = inner

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        copy = httpx.Request(
            request.method, request.url, headers=request.headers, content=request.read()
        )

        async def call() -> httpx.Response:
            response = await self._inner.handle_async_request(copy)
            body = await response.aread()
            return httpx.Response(
                response.status_code, headers=response.headers, content=body, request=request
            )

        return asyncio.run(call())


def _bearer(header: str) -> str | None:
    scheme, _, value = header.partition(" ")
    return value.strip() or None if scheme.lower() == "bearer" else None


def _short(exc: Exception) -> str:
    if isinstance(exc, jsonschema.ValidationError):
        where = "/".join(str(part) for part in exc.absolute_path) or "(top)"
        return f"schema: {where}: {exc.message}"[:500]
    return str(exc).splitlines()[0][:500] if str(exc) else type(exc).__name__
