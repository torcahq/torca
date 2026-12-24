"""Messages of ``torca.cloud/1``: the five calls, their answers and the refusal (SPEC-R3-UI §3.4).

Every message is a JSON object with ``schema: "torca.cloud/1"`` and ``message``, the name of the
message. The connector sends ``hello``, ``sync``, ``logs``, ``rotate`` and ``bye`` (each to its own
path, ``/connect/v1/<call>``); the service answers with ``<call>_answer`` or with a ``refusal``.
A Bridge answers a request inside the next ``sync`` with a :class:`RequestResult`, which may carry
the same :class:`Refusal`.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, ClassVar, Literal

from pydantic import Field, TypeAdapter, ValidationError, field_validator

from torca.contracts.base import Contract
from torca.contracts.cloud.base import (
    CONTRACT_NAME,
    PROTOCOL,
    CloudModel,
    EventRow,
    Record,
    RemovedRecord,
    Topic,
)
from torca.model import ItemState

ULID_PATTERN = r"^[0-9A-HJKMNP-TV-Z]{26}$"
"""Request ids are ULIDs (Crockford base32, upper case)."""


class Message(Contract):
    """Base of every top-level message: ``schema`` and ``message``."""

    contract_name: ClassVar[str] = CONTRACT_NAME

    schema_: str = Field(default=PROTOCOL, alias="schema")


# Parts ------------------------------------------------------------------------------------------


class Policy(CloudModel):
    """What the Bridge's own ``[cloud]`` table allows (SPEC-R3-UI §4.2, §4.3)."""

    accept: list[str] = Field(default_factory=list, description="Scopes the Bridge accepts.")
    share: list[str] = Field(default_factory=list, description="Sections shared besides `state`.")
    host_actions: bool = Field(
        default=False, description="The Bridge runs `pause_host` and `resume_host` requests."
    )
    ticket_actions: bool = Field(
        default=False,
        description="The Bridge runs `ticket.approve`, `ticket.hold`, `ticket.set_priority` and "
        "`ticket.move` requests.",
    )
    queue_actions: bool = Field(
        default=False,
        description="The Bridge runs the `queue.*` requests (`queue.add`, `queue.set`, "
        "`queue.rename`, `queue.delete`, `queue.restore`, `queue.assign`, `queue.pause`, "
        "`queue.resume`), `project.set` and `host.labels`. Only administrators may change queues, "
        "projects and labels: "
        "the service checks the member's role before it signs.",
    )
    requests: list[str] = Field(
        default_factory=list,
        description="Sorted names of the requests the Bridge runs now. The service must not send "
        "a request that is not listed (a Bridge of 1.5 and older does not send it: there, "
        "`host_actions` true means `pause_host` and `resume_host`).",
    )


class EventPosition(CloudModel):
    """The last event id per table, under one epoch."""

    events: int = Field(default=0, ge=0)
    ticket_events: int = Field(default=0, ge=0)


class SigningKey(CloudModel):
    """A service signing key (SPEC-R3-UI §7.2).

    ``hello_answer`` lists the current key and, when one is planned, the next. The next key carries
    ``signed_by`` (the current key id) and ``signature``: the current key's signature over
    ``signed_bytes(<this object>, "key")`` (see :mod:`.signing`). A key that does not chain to a
    pinned one needs ``torca cloud connect`` again.
    """

    key_id: str = Field(min_length=1)
    alg: str = Field(default="ed25519", description="Only `ed25519` in major 1.")
    public_key: str = Field(min_length=1, description="Raw 32-byte key, base64url, no padding.")
    not_after: datetime | None = None
    signed_by: str | None = None
    signature: str | None = None


class Intervals(CloudModel):
    """Sync intervals by state, in seconds (SPEC-R3-UI §3.5)."""

    watched_s: int = Field(default=3, ge=1)
    working_s: int = Field(default=15, ge=1)
    idle_s: int = Field(default=30, ge=1)


class Limits(CloudModel):
    """Limits the service enforces (SPEC-R3-UI §3.4); sent in ``hello`` so they can change."""

    max_body_bytes: int = Field(default=1024 * 1024, ge=1, description="After unpacking.")
    max_records: int = Field(default=500, ge=1, description="Records plus removed, per sync.")
    max_events: int = Field(default=500, ge=1)
    max_log_chunk_bytes: int = Field(default=64 * 1024, ge=1)
    max_gap_events: int = Field(default=50_000, ge=1, description="Older events are skipped.")


class RefusalCode(StrEnum):
    """Reason codes of a refusal. A receiver keeps a code it does not know as text."""

    BAD_REQUEST = "bad_request"
    """The body does not match the schema (HTTP 400)."""
    UNAUTHORIZED = "unauthorized"
    """Token unknown, revoked or expired (401)."""
    OTHER_INSTANCE = "other_instance"
    """Another connector instance uses this token (409)."""
    OTHER_INSTALLATION = "other_installation"
    """The token belongs to another installation (409)."""
    UPGRADE_REQUIRED = "upgrade_required"
    """No common protocol version; ``protocols`` lists the service's (426)."""
    TOO_LARGE = "too_large"
    """Over a limit of :class:`Limits` (413)."""
    RATE_LIMITED = "rate_limited"
    """Too many calls; wait ``retry_after_s`` (429)."""
    UNAVAILABLE = "unavailable"
    """The service cannot answer now; retry with back-off (500, 503)."""
    UNKNOWN_REQUEST = "unknown_request"
    """The Bridge has no handler of that name, or the arguments do not fit (§7.2 check 2)."""
    BAD_SIGNATURE = "bad_signature"
    """The signature does not verify under a pinned key (§7.2 check 3)."""
    WRONG_BRIDGE = "wrong_bridge"
    """The request names another Bridge or epoch (§7.2 check 4)."""
    EXPIRED = "expired"
    """Past ``expires_at``, or before ``not_before``, in corrected Bridge time (check 4)."""
    REPLAY = "replay"
    """The request id was seen before (check 4)."""
    SCOPE_NOT_ACCEPTED = "scope_not_accepted"
    """The scope is not in ``[cloud] accept`` (check 5)."""
    CHANGED = "changed"
    """What the person saw is no longer true (check 6, SPEC-R3-UI §6.4)."""
    NOT_SHARED = "not_shared"
    """A topic needs a section the Bridge does not share (e.g. ``logs``)."""
    FOREIGN = "foreign"
    """The subject does not belong to this installation (a run of another Bridge)."""
    FAILED = "failed"
    """The handler ran and gave an error; ``reason`` is its message, redacted."""


class Refusal(CloudModel):
    """Why something was not done: a machine-readable code and a sentence for people."""

    code: str = Field(min_length=1, description="A `RefusalCode`; unknown codes are kept.")
    reason: str = ""
    retry_after_s: int | None = Field(default=None, ge=0)
    protocols: list[str] | None = Field(
        default=None, description="For `upgrade_required`: the versions the other side speaks."
    )


class Expect(CloudModel):
    """What the person saw when they asked (SPEC-R3-UI §6.4). Only the fields given are checked.

    A service must not rely on an ``expect`` field added in a later minor with a Bridge whose
    ``hello`` names an older torca: an older Bridge ignores fields it does not know.

    ``state`` is a ticket state this torca knows: a request with another one does not match the
    schema and is refused as ``bad_request`` (that request only, see :class:`SyncAnswer`).
    """

    state: ItemState | None = None
    changed_at: datetime | None = None
    digest: str | None = None
    pause_changed_at: datetime | None = Field(default=None, exclude_if=lambda v: v is None)
    """For ``resume_host`` and ``queue.resume``: the pause's ``changed_at`` as shown (record
    ``pause``, or the result of ``pause_host`` and ``queue.pause``). Another one, or no pause: the
    request is refused as ``changed`` and nothing is lifted."""


class Request(CloudModel):
    """A signed request from the service to one Bridge (SPEC-R3-UI §7.2).

    The signature covers ``signed_bytes(<the request object as received>, "request")``; verify
    against the raw JSON object, never against this model (it drops unknown fields).
    """

    id: str = Field(pattern=ULID_PATTERN)
    name: str = Field(min_length=1, description="Request name, e.g. `ticket.cancel`.")
    scope: str = Field(min_length=1)
    bridge_id: str = Field(min_length=1)
    epoch: str = Field(min_length=1)
    args: dict[str, Any] = Field(default_factory=dict)
    expect: Expect = Field(default_factory=Expect)
    created_by: str = Field(min_length=1, description="Who asked, e.g. `cloud:<member id>`.")
    created_at: datetime
    not_before: datetime | None = None
    expires_at: datetime
    key_id: str = Field(min_length=1)
    signature: str = Field(min_length=1, description="Ed25519, base64url, no padding.")


class RequestResult(CloudModel):
    """What the Bridge did with one request, sent in the next ``sync``.

    ``state``: ``done``, ``refused`` (a check failed, nothing ran), ``failed`` (the handler ran and
    gave an error) or ``unknown`` (started before a crash, not run again).
    """

    id: str = Field(pattern=ULID_PATTERN)
    state: str = Field(min_length=1)
    refusal: Refusal | None = None
    result: dict[str, Any] = Field(default_factory=dict)
    finished_at: datetime


# Calls ------------------------------------------------------------------------------------------


class Hello(Message):
    """``/connect/v1/hello``: who is calling, sent at start and after a ``resync``."""

    message: Literal["hello"] = "hello"
    protocols: list[str] = Field(default_factory=lambda: [PROTOCOL], min_length=1)
    torca_version: str = Field(min_length=1)
    installation: str = Field(min_length=1)
    epoch: str = Field(min_length=1)
    instance_id: str = Field(min_length=1, description="New on each start of the connector.")
    policy: Policy = Field(default_factory=Policy)
    clock: datetime


class HelloAnswer(Message):
    """Answer to ``hello``."""

    message: Literal["hello_answer"] = "hello_answer"
    protocol: str = Field(default=PROTOCOL, description="The version both sides will speak.")
    bridge_id: str = Field(min_length=1)
    bridge_name: str = ""
    scopes: list[str] = Field(default_factory=lambda: ["share"])
    keys: list[SigningKey] = Field(default_factory=list)
    intervals: Intervals = Field(default_factory=Intervals)
    limits: Limits = Field(default_factory=Limits)
    position: EventPosition = Field(default_factory=EventPosition)
    clock: datetime


class Sync(Message):
    """``/connect/v1/sync``: what changed since the last stored sync."""

    message: Literal["sync"] = "sync"
    epoch: str = Field(min_length=1)
    instance_id: str = Field(min_length=1)
    clock: datetime
    full: bool = Field(default=False, description="First sync of a rebuild: all current records.")
    prefect: str = Field(default="ok", description="`ok` or `unreachable`.")
    records: list[Record] = Field(default_factory=list)
    removed: list[RemovedRecord] = Field(default_factory=list)
    events: list[EventRow] = Field(default_factory=list)
    events_left: int = Field(default=0, ge=0, description="Events still waiting after these.")
    results: list[RequestResult] = Field(default_factory=list)


class SyncAnswer(Message):
    """Answer to ``sync``."""

    message: Literal["sync_answer"] = "sync_answer"
    position: EventPosition = Field(default_factory=EventPosition)
    requests: list[Request] = Field(default_factory=list)
    topics: list[Topic] = Field(default_factory=list)
    next_interval_s: int = Field(default=30, ge=1)
    resync: bool = False
    rotate: bool = False
    clock: datetime

    @field_validator("requests", mode="before")
    @classmethod
    def _each_request(cls, value: object) -> object:
        """A request that does not match the schema is left out, not the whole answer: the
        connector checks each request as received and refuses that one alone."""
        if not isinstance(value, list):
            return value
        kept: list[Request] = []
        for item in value:
            try:
                kept.append(Request.model_validate(item))
            except ValidationError:
                continue
        return kept


class Logs(Message):
    """``/connect/v1/logs``: lines of one run from an offset, answering a ``log:<run id>`` topic."""

    message: Literal["logs"] = "logs"
    epoch: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    offset: int = Field(ge=0, description="Index of the first line in this chunk.")
    lines: list[str] = Field(default_factory=list)
    end: bool = Field(default=False, description="The run is finished and every line was sent.")
    tail: bool = Field(default=False, description="The last lines of a failed run, sent once.")
    clock: datetime


class LogsAnswer(Message):
    """Answer to ``logs``: the next offset wanted, or ``stop``."""

    message: Literal["logs_answer"] = "logs_answer"
    next_offset: int | None = Field(default=None, ge=0)
    stop: bool = False


class Rotate(Message):
    """``/connect/v1/rotate``: a new token made by the connector, sent once (SPEC-R3-UI §4.5).

    ``new_token`` is a secret: it is never logged and is redacted like every ``torca_c_`` token.
    """

    message: Literal["rotate"] = "rotate"
    new_token: str = Field(min_length=1)
    clock: datetime


class RotateAnswer(Message):
    """Answer to ``rotate``: when the old token stops at the latest."""

    message: Literal["rotate_answer"] = "rotate_answer"
    old_token_expires_at: datetime


class Bye(Message):
    """``/connect/v1/bye``: the connector stops on purpose."""

    message: Literal["bye"] = "bye"
    reason: str = ""
    clock: datetime


class ByeAnswer(Message):
    """Answer to ``bye``: nothing but the acknowledgement."""

    message: Literal["bye_answer"] = "bye_answer"


class RefusalAnswer(Message):
    """The answer to any call that the service does not carry out. Sent with an HTTP error."""

    message: Literal["refusal"] = "refusal"
    refusal: Refusal


AnyMessage = Annotated[
    Hello
    | HelloAnswer
    | Sync
    | SyncAnswer
    | Logs
    | LogsAnswer
    | Rotate
    | RotateAnswer
    | Bye
    | ByeAnswer
    | RefusalAnswer,
    Field(discriminator="message"),
]
"""Any message, told apart by ``message``."""

MESSAGES: dict[str, type[Message]] = {
    model.model_fields["message"].default: model
    for model in (
        Hello,
        HelloAnswer,
        Sync,
        SyncAnswer,
        Logs,
        LogsAnswer,
        Rotate,
        RotateAnswer,
        Bye,
        ByeAnswer,
        RefusalAnswer,
    )
}
"""``message`` value to its model."""

_ANY: TypeAdapter[AnyMessage] = TypeAdapter(AnyMessage)


def parse_message(data: object) -> Message:
    """Parse any message by its ``message`` field. A major mismatch raises
    :class:`~torca.contracts.base.ContractVersionError`, as for every contract."""
    if isinstance(data, dict) and "schema" in data:
        # Check the major first, so a v2 message is a version error, not a tag error.
        Message.model_validate({"schema": data["schema"]})
    return _ANY.validate_python(data)
