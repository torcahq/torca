"""What the connector remembers between runs: epoch, event position, the ``rev`` values sent.

One JSON file in the state folder (``cloud-state.json``), written atomically with mode 0600. It
holds no token, only a short hash of one (to know whether ``torca cloud connect`` ran after a
``401``).

The epoch (SPEC-R3-UI §3.6) is the name under which the service keeps this Bridge's events. A new
epoch makes the service drop its copy and take a full one. The connector starts a new epoch when
this file is missing or unreadable, or when the store no longer holds the last event it sent (a
store restored from a backup can give an old id to a new event).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import re
import secrets
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from torca.contracts.cloud.messages import ULID_PATTERN, RequestResult

__all__ = [
    "MAX_ACTIONS",
    "MAX_TAILED",
    "STATE_FILE",
    "STATE_VERSION",
    "ActionEntry",
    "ActionState",
    "ConnectorState",
    "Mark",
    "Stop",
    "load_state",
    "new_epoch",
    "save_state",
    "token_mark",
]

log = logging.getLogger(__name__)

STATE_FILE = "cloud-state.json"
"""The state file, in the state folder."""

STATE_VERSION = 1

MAX_TAILED = 1000
"""Most job keys kept in :attr:`ConnectorState.tailed`."""


def new_epoch(now: datetime | None = None) -> str:
    """A new epoch name: the UTC time and 48 random bits, e.g. ``20261217T140200Z-3f9a…``."""
    moment = (now or datetime.now(UTC)).astimezone(UTC)
    return f"{moment:%Y%m%dT%H%M%SZ}-{secrets.token_hex(6)}"


def token_mark(token: str, pinned_at: str | None = None) -> str:
    """A short hash of the token and of when ``connect`` pinned it: changes on every connect."""
    return hashlib.sha256(f"{pinned_at or ''}\0{token}".encode()).hexdigest()[:16]


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore")


class Mark(_Model):
    """The last event of one table that the service has stored: its id and time."""

    id: int = Field(default=0, ge=0)
    ts: str | None = None
    """The event's time as the store wrote it; a restored store has another time for the id."""


MAX_ACTIONS = 500
"""Most requests kept in :attr:`ConnectorState.actions`; also the most one answer may start."""


ActionState = Literal["started", "done", "refused", "failed", "unknown"]
"""Where a request of the ledger is; every state but ``started`` has a result to report."""


class ActionEntry(_Model):
    """A request that was started: kept so that it never runs twice, also after a restart.

    ``state`` is ``started`` until the handler returned. A ``started`` entry found at the next
    start means the connector stopped in the middle: it is reported as ``unknown`` and not run
    again. ``result`` is what is reported for it.
    """

    state: ActionState
    expires_at: datetime | None
    """The request's ``expires_at``; ``None`` only for an entry that did not load (see
    :attr:`ConnectorState.actions`), until the connector next takes requests: it then gets the
    latest time its request can have."""
    result: RequestResult | None = None
    reported: bool = False
    """True once a ``sync`` carrying the result was answered."""

    @field_validator("expires_at", mode="before")
    @classmethod
    def _iso_time(cls, value: object) -> object:
        """Only ISO text: a number would load as a time in 1970, and the entry would be dropped
        while its request can still be sent again."""
        if value is None or isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            raise ValueError("must be a time written as text")
        return datetime.fromisoformat(value)


class Stop(_Model):
    """Why the connector refused to go on, kept so a restart does not call the service again."""

    code: str
    """``unauthorized`` only, for now."""
    token: str
    """:func:`token_mark` of the token that was refused."""
    at: str


class ConnectorState(_Model):
    """The contents of ``cloud-state.json``."""

    version: int = STATE_VERSION
    epoch: str = Field(min_length=1)
    url: str | None = None
    bridge_id: str | None = None
    token: str | None = None
    """:func:`token_mark` of the token the revs were sent with; another token sends everything."""
    events: Mark = Field(default_factory=Mark)
    ticket_events: Mark = Field(default_factory=Mark)
    revs: dict[str, dict[str, str]] = Field(default_factory=dict)
    """``kind`` to ``key`` to the ``rev`` the service has."""
    stopped: Stop | None = None
    tail_mark: int | None = Field(default=None, ge=0)
    """The ``events`` id up to which runs that ended badly were looked at; ``None``: not yet
    (the connector then starts at the newest event, so older failures are not sent)."""
    tailed: list[str] = Field(default_factory=list)
    """Job keys whose log tail was sent, newest last (at most :data:`MAX_TAILED`)."""
    actions: dict[str, ActionEntry] = Field(default_factory=dict)
    """Request id to what was done with it, oldest first (at most :data:`MAX_ACTIONS`).

    An entry that does not load (written by hand, or by a later torca) does not lose the rest:
    it is kept as ``started`` with no time, so the request is reported ``unknown`` and never run
    again. An entry whose key is not a request id is dropped: a request with such an id is never
    taken, and its result could not be reported."""

    @field_validator("actions", mode="before")
    @classmethod
    def _each_action(cls, value: object) -> object:
        if not isinstance(value, dict):
            return value
        kept: dict[object, ActionEntry] = {}
        for rid, raw in value.items():
            if not isinstance(rid, str) or re.fullmatch(ULID_PATTERN, rid) is None:
                log.warning("%s: an entry whose key is not a request id is dropped", STATE_FILE)
                continue
            try:
                kept[rid] = ActionEntry.model_validate(raw)
            except ValidationError as error:
                fields = sorted({".".join(map(str, e["loc"])) or "entry" for e in error.errors()})
                log.warning(
                    "%s: request %s does not load (%s); it is reported as unknown",
                    STATE_FILE,
                    rid,
                    ", ".join(fields),
                )
                kept[rid] = ActionEntry(state="started", expires_at=None)
        return kept

    @classmethod
    def fresh(cls, url: str | None = None) -> ConnectorState:
        """A state with a new epoch, nothing sent."""
        return cls(epoch=new_epoch(), url=url)

    def mark(self, table: str) -> Mark:
        """The mark of ``events`` or ``ticket_events``."""
        found: Mark = getattr(self, table)
        return found


def load_state(path: Path) -> ConnectorState | None:
    """The saved state, or ``None`` when it is missing, unreadable or of another version."""
    try:
        data: Any = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
        return None
    try:
        return ConnectorState.model_validate(data)
    except ValidationError:
        return None


def save_state(path: Path, state: ConnectorState) -> None:
    """Replace ``path`` with ``state``; the file never exists with more rights than 0600."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = (state.model_dump_json(indent=1) + "\n").encode()
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")  # mode 0600
    try:
        with os.fdopen(fd, "wb") as file:
            os.fchmod(file.fileno(), 0o600)
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary)
