"""Arguments of the requests the service sends to a Bridge: one module per request.

Each module defines one :class:`RequestArgs` subclass with ``NAME`` (the request name on the wire,
e.g. ``ticket.cancel``) and ``SCOPE``. R3.0 defines none here: the handlers and their arguments
come with R3-CMDTICKETS, which adds its modules to this package so that they are part of the
published schema; a handler's ``Args`` (:mod:`torca.cloud.registry`) is one of these.
Arguments are strict: an unknown argument is an error, because a request whose meaning is not
fully understood must not run (SPEC-R3-UI §7.2, check 2).
"""

from __future__ import annotations

from functools import cache
from typing import ClassVar

from pydantic import BaseModel, ConfigDict

from torca.contracts.cloud.discover import classes_in, index_by


class RequestArgs(BaseModel):
    """Base of the arguments of one request. Unlike the rest of the protocol, it forbids extras."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    NAME: ClassVar[str]
    """The request name on the wire."""

    SCOPE: ClassVar[str]
    """The scope the token and ``[cloud] accept`` must both have (SPEC-R3-UI §4.2)."""


@cache
def all_requests() -> dict[str, type[RequestArgs]]:
    """Every request defined in this package: ``NAME`` to its argument model."""
    found = classes_in(__name__, RequestArgs, lambda cls: isinstance(cls.__dict__.get("NAME"), str))
    return index_by(found, "NAME", "request")
