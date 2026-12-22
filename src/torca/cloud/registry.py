"""The plug-in seams of the connector, and how they are found (plan decision B3, SPEC-R3-UI §8.2).

Three seams, each one module per entry in its own package, found by scanning the package; there is
no list to edit:

=======================  ==========================  =============================================
Seam                     Package                     An entry is
=======================  ==========================  =============================================
:class:`Collector`       ``torca.cloud.collect``     ``KIND`` and ``collect(ctx)``: current records
:class:`RequestHandler`  ``torca.cloud.commands``    ``NAME``, ``SCOPE``, ``SETTING``, ``EVENT``,
                                                     ``Args``, ``run(ctx, args, expect)``
:class:`TopicSource`     ``torca.cloud.topics``      ``SOURCE`` and ``answer(ctx, topic)``
=======================  ==========================  =============================================

Record kinds (:mod:`torca.contracts.cloud.kinds`) and request arguments
(:mod:`torca.contracts.cloud.requests`) are found the same way. :class:`Executor` is the one
component that runs a request through the checks of SPEC-R3-UI §7.2 (R3-CMDCORE); it is a
protocol, not discovered.

Everything here is synchronous, like ``torca.control`` and ``torca.prefect_io``.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Iterable, Mapping
from datetime import datetime
from functools import cache
from typing import Any, ClassVar, Protocol

from torca.contracts.cloud.base import SCOPES, SHARE_SECTIONS, KindData, Topic
from torca.contracts.cloud.discover import classes_in, index_by
from torca.contracts.cloud.kinds import all_kinds
from torca.contracts.cloud.messages import Message, Refusal, RequestResult
from torca.contracts.cloud.requests import RequestArgs

COLLECT_PACKAGE = "torca.cloud.collect"
COMMANDS_PACKAGE = "torca.cloud.commands"
TOPICS_PACKAGE = "torca.cloud.topics"


class Context(Protocol):
    """What every seam gets from the connector (built by R3-CLIENT)."""

    @property
    def config_path(self) -> str | None:
        """The ``torca.toml`` the ``torca.control`` functions are called with."""
        ...

    @property
    def installation(self) -> str:
        """This Bridge's installation id."""
        ...

    @property
    def epoch(self) -> str:
        """The store epoch (SPEC-R3-UI §3.6)."""
        ...

    @property
    def shared(self) -> frozenset[str]:
        """Shared sections, ``state`` always included (SPEC-R3-UI §4.3)."""
        ...

    @property
    def accepted(self) -> frozenset[str]:
        """Scopes in ``[cloud] accept`` (SPEC-R3-UI §4.2)."""
        ...

    def now(self) -> datetime:
        """The Bridge's clock, timezone-aware UTC."""
        ...


class SeamError(ValueError):
    """A discovered entry is malformed (missing name, unknown kind or scope, duplicate)."""


class Collector(ABC):
    """Collects the current records of one kind (R3-COLTICKETS, R3-COLPOOL, R3-COLRUNS).

    The connector calls :meth:`collect` on each sync, computes ``rev`` with
    :meth:`~torca.contracts.cloud.base.KindData.to_record` and sends only what changed. A collector
    returns everything that exists now; what it no longer returns is sent as removed.
    """

    KIND: ClassVar[str]
    """A kind of :func:`~torca.contracts.cloud.kinds.all_kinds`."""

    @abstractmethod
    def collect(self, ctx: Context) -> Iterable[KindData]:
        """The current data of every thing of this kind, filtered by ``ctx.shared``."""


class RequestContext(Context, Protocol):
    """What a request handler gets besides :class:`Context`: which request it runs."""

    @property
    def request_id(self) -> str:
        """The request's id, recorded next to who asked."""
        ...

    @property
    def requested_by(self) -> str:
        """The request's ``created_by``, ``cloud:<member>``, already checked."""
        ...


class HandlerError(Exception):
    """Raised by a handler to refuse or fail; becomes ``RequestResult.refusal``.

    ``code`` ``failed`` makes the result ``failed``; any other code makes it ``refused`` (nothing
    was done). ``result`` is sent along, e.g. why each ticket was skipped.
    """

    def __init__(self, code: str, reason: str, result: Mapping[str, Any] | None = None) -> None:
        self.refusal = Refusal(code=code, reason=reason)
        self.result = dict(result or {})
        super().__init__(f"{code}: {reason}")


class RequestHandler[A: RequestArgs](ABC):
    """Runs one kind of request through ``torca.control`` (R3-CMDTICKETS).

    Called only by the :class:`Executor`, after every check of SPEC-R3-UI §7.2 except the last
    ("what the person saw is still true"), which the handler makes with ``expect`` because only it
    knows its subject. It returns a small JSON-able result, or raises :class:`HandlerError`.
    """

    NAME: ClassVar[str]
    """The request name on the wire, e.g. ``ticket.cancel``."""

    SCOPE: ClassVar[str]
    """The scope that must be both granted and accepted; never ``share``."""

    SETTING: ClassVar[str]
    """The ``[cloud]`` switch that turns this request on, e.g. ``ticket_actions``."""

    EVENT: ClassVar[str]
    """The Bridge event written once per request that ran, e.g. ``cloud.ticket_moved``."""

    Args: ClassVar[type[RequestArgs]]
    """The strict model of ``args``."""

    @abstractmethod
    def run(self, ctx: RequestContext, args: A, expect: Mapping[str, Any]) -> dict[str, Any]:
        """Do it. ``expect`` is the request's ``expect`` object as received."""

    def event_data(self, args: A, result: Mapping[str, Any]) -> dict[str, Any]:
        """The event's data besides ``request_id`` and ``requested_by``: ids, never ticket text."""
        return {}


TopicStream = Generator[Message, Message, None]
"""Yields a message to send (e.g. ``logs``) and receives the service's answer to it."""


class TopicRefused(Exception):
    """Raised by a topic source that may not answer a topic (foreign run, not shared)."""

    def __init__(self, code: str, reason: str) -> None:
        self.refusal = Refusal(code=code, reason=reason)
        super().__init__(f"{code}: {reason}")


class TopicSource(ABC):
    """Answers topics of one source, e.g. ``log:<run id>`` (R3-LOGS).

    :meth:`answer` is a generator: the connector sends each yielded message and passes the answer
    back with ``send``; the source stops when it is done or the answer says ``stop``.
    """

    SOURCE: ClassVar[str]
    """The part of the topic name before the first ``:``."""

    SHARE: ClassVar[str] = "state"
    """The shared section this source needs; without it the topic is refused."""

    @abstractmethod
    def answer(self, ctx: Context, topic: Topic) -> TopicStream:
        """Answer ``topic``; raise :class:`TopicRefused` before the first yield if it may not."""


class Executor(Protocol):
    """Runs one request safely (R3-CMDCORE): the checks of SPEC-R3-UI §7.2 in order, once only.

    ``raw`` is the request object as received, so that the signature covers unknown fields too.
    Never raises for a bad request: a failed check is a ``refused`` result.
    """

    def execute(self, raw: Mapping[str, Any]) -> RequestResult:
        """Check and run one request; the result goes into the next ``sync``."""
        ...


# Discovery --------------------------------------------------------------------------------------


def _defines(attr: str) -> Callable[[type], bool]:
    def accept(cls: type) -> bool:
        return not getattr(cls, "__abstractmethods__", None) and attr in vars(cls)

    return accept


@cache
def collectors(package: str = COLLECT_PACKAGE) -> dict[str, type[Collector]]:
    """Every collector in ``package``, by kind. Each kind must be a known record kind."""
    found = index_by(classes_in(package, Collector, _defines("KIND")), "KIND", "collector")
    known = all_kinds()
    for kind, cls in found.items():
        if kind not in known:
            raise SeamError(f"collector {cls.__module__} names unknown record kind {kind!r}")
    return found


@cache
def handlers(package: str = COMMANDS_PACKAGE) -> dict[str, type[RequestHandler[Any]]]:
    """Every request handler in ``package``, by name, with a valid scope and argument model."""
    found: dict[str, type[RequestHandler[Any]]] = index_by(
        classes_in(package, RequestHandler, _defines("NAME")), "NAME", "request handler"
    )
    for name, cls in found.items():
        where = f"request handler {cls.__module__}"
        if getattr(cls, "SCOPE", None) not in SCOPES or cls.SCOPE == "share":
            raise SeamError(f"{where}: SCOPE must be one of {SCOPES[1:]}")
        for attr in ("SETTING", "EVENT"):
            if not isinstance(getattr(cls, attr, None), str):
                raise SeamError(f"{where}: {attr} must be a string")
        args = getattr(cls, "Args", None)
        if not (isinstance(args, type) and issubclass(args, RequestArgs)):
            raise SeamError(f"{where}: Args must be a RequestArgs model")
        for attr in ("NAME", "SCOPE"):
            declared = getattr(args, attr, None)
            if declared is not None and declared != getattr(cls, attr):
                raise SeamError(f"{where}: Args.{attr} is {declared!r}, not {name!r}")
    return found


@cache
def topic_sources(package: str = TOPICS_PACKAGE) -> dict[str, type[TopicSource]]:
    """Every topic source in ``package``, by source name."""
    found = index_by(classes_in(package, TopicSource, _defines("SOURCE")), "SOURCE", "topic")
    for cls in found.values():
        if cls.SHARE not in SHARE_SECTIONS:
            raise SeamError(f"topic source {cls.__module__}: unknown SHARE {cls.SHARE!r}")
    return found


def kinds() -> dict[str, type[KindData]]:
    """Every record kind, found the same way (:func:`torca.contracts.cloud.kinds.all_kinds`)."""
    return all_kinds()
