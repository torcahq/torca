"""Shared parts of ``torca.cloud/1``: version, scopes, records, events (SPEC-R3-UI §3.4, §4.2).

Forward compatibility (SPEC §4 rule 2, SPEC-R3-UI §3.4): every model ignores fields it does not
know, and a record of a kind this torca does not know stays an untyped :class:`Record`; it is
never an error. Enumerated values (states, phases, reasons) are plain strings for the same reason:
a newer Bridge may send a state an older service has not heard of.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, ClassVar

from pydantic import Field

from torca.contracts.base import WireModel
from torca.contracts.cloud.signing import record_rev

PROTOCOL = "torca.cloud/1"
"""The protocol version string this torca speaks."""

CONTRACT_NAME = "cloud"
"""The ``<name>`` in ``torca.<name>/<major>`` (the ``schema`` field of every message)."""

SCOPES = ("share", "tickets", "author", "config")
"""Scopes a connection token can carry (SPEC-R3-UI §4.2). ``share`` is always granted."""

SHARE_SECTIONS = ("state", "tickets", "logs", "config", "prefect")
"""Sections of data a Bridge may share (SPEC-R3-UI §4.3). ``state`` is always shared."""

EVENT_TABLES = ("events", "ticket_events")
"""The two event tables of ``torca.db`` that events are read from."""


class CloudModel(WireModel):
    """Base of every part of the protocol: unknown fields are ignored."""


class KindData(CloudModel):
    """The ``data`` of one record kind. One subclass per module in :mod:`.kinds`.

    Subclasses set :attr:`KIND` and :attr:`SHARE` and implement :meth:`record_key`.
    """

    KIND: ClassVar[str]
    """The record kind on the wire, e.g. ``"host"``."""

    SHARE: ClassVar[str] = "state"
    """The shared section a Bridge must have for records of this kind to be sent."""

    def record_key(self) -> str:
        """The record key: what identifies this thing within its kind on one Bridge."""
        raise NotImplementedError

    def to_record(self, as_of: datetime) -> Record:
        """This data wrapped as a :class:`Record`, with its ``rev``."""
        data = self.model_dump(mode="json")
        return Record(
            kind=self.KIND, key=self.record_key(), rev=record_rev(data), as_of=as_of, data=data
        )


class Record(CloudModel):
    """The current state of one thing: ``{kind, key, rev, as_of, data}`` (SPEC-R3-UI §3.4).

    ``data`` stays a plain object here, so a record of an unknown kind parses; it is typed by the
    receiver through the kind registry (:func:`torca.contracts.cloud.kinds.parse_record`).
    ``rev`` is opaque to the receiver: the connector sends a record only when its ``rev`` changed.
    """

    kind: str = Field(min_length=1)
    key: str = Field(min_length=1)
    rev: str = Field(min_length=1)
    as_of: datetime
    data: dict[str, Any] = Field(default_factory=dict)


class RemovedRecord(CloudModel):
    """A thing that no longer exists on the Bridge (a host that left, a pause that ended)."""

    kind: str = Field(min_length=1)
    key: str = Field(min_length=1)


class EventRow(CloudModel):
    """One row of ``events`` or ``ticket_events``, a fact in order (SPEC-R3-UI §3.4).

    Unique per Bridge on ``(epoch, table, id)``; ``epoch`` is the message's. The connector puts
    only allow-listed ``data`` fields in; an event type it does not know is sent as type, time and
    ids only (SPEC-R3-UI §4.3).
    """

    table: str = Field(min_length=1, description="`events` or `ticket_events`.")
    id: int = Field(ge=1)
    time: datetime
    type: str = Field(min_length=1)
    ticket_id: int | None = None
    job_key: str | None = None
    actor: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)


class Topic(CloudModel):
    """Something a person is looking at now, e.g. ``log:<run id>`` (SPEC-R3-UI §3.4).

    The name is ``<source>:<argument>``; the part before the first ``:`` picks the topic source.
    """

    name: str = Field(min_length=1, pattern=r"^[a-z][a-z0-9_.]*:")
    since: datetime | None = None
    args: dict[str, Any] = Field(default_factory=dict)

    @property
    def source(self) -> str:
        """The part before the first ``:``, e.g. ``log``."""
        return self.name.split(":", 1)[0]

    @property
    def argument(self) -> str:
        """The part after the first ``:``, e.g. the run id."""
        return self.name.split(":", 1)[1]
