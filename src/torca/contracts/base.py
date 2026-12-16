"""Rules shared by every wire contract (SPEC §4): the ``schema`` field, majors and size limits."""

from __future__ import annotations

import re
from typing import Annotated, ClassVar

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

CONTRACT_MAJOR = 1
"""The contract major this torca reads and writes."""

JOBSPEC_MAX_BYTES = 256 * 1024
"""A JobSpec larger than this (UTF-8 bytes of its compact JSON) is refused (SPEC §4.2)."""

DETAIL_MAX_BYTES = 2 * 1024
"""``JobResult.detail`` is truncated to this many UTF-8 bytes (SPEC §4.3)."""

SUMMARY_MAX_BYTES = 8 * 1024
"""``JobResult.summary_md`` is truncated to this many UTF-8 bytes (SPEC §4.3)."""

TRUNCATION_MARKER = "…[truncated]"
"""Appended to every text shortened to fit a limit."""

_SCHEMA = re.compile(r"torca\.([a-z][a-z0-9_]*)/([0-9]+)")


class ContractVersionError(Exception):
    """A payload carries a contract major this torca does not speak.

    Deliberately not a ``ValueError``, so that it is not folded into a pydantic ``ValidationError``:
    a worker answers it with ``declined`` (SPEC §4 rule 4, §8.1).
    """

    def __init__(self, name: str, major: int, expected: int = CONTRACT_MAJOR) -> None:
        self.name = name
        self.major = major
        self.expected = expected
        super().__init__(
            f"torca.{name}/{major} is not supported; this torca speaks major {expected}"
        )


class ContractSizeError(ValueError):
    """A payload is larger than its contract allows."""


def schema_id(name: str, major: int = CONTRACT_MAJOR) -> str:
    """``torca.<name>/<major>``."""
    return f"torca.{name}/{major}"


def check_schema(value: object, name: str) -> int:
    """Check a ``schema`` value for contract ``name`` and return its major.

    Raises :class:`ContractVersionError` for the right contract in another major, and
    ``ValueError`` for a malformed value or another contract.
    """
    if not isinstance(value, str):
        raise ValueError(f"schema must be a string like {schema_id(name)!r}")
    match = _SCHEMA.fullmatch(value)
    if match is None:
        raise ValueError(f"malformed schema {value!r}; expected {schema_id(name)!r}")
    if match.group(1) != name:
        raise ValueError(f"schema {value!r} is not a torca.{name} payload")
    major = int(match.group(2))
    if major != CONTRACT_MAJOR:
        raise ContractVersionError(name, major)
    return major


def truncate_utf8(text: str, limit: int, marker: str = TRUNCATION_MARKER) -> str:
    """Return ``text`` if it fits in ``limit`` UTF-8 bytes, else its head plus ``marker``.

    The result, marker included, is never longer than ``limit`` bytes.
    """
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    mark = marker.encode("utf-8")
    if len(mark) >= limit:
        return mark[:limit].decode("utf-8", "ignore")
    return raw[: limit - len(mark)].decode("utf-8", "ignore") + marker


def truncate_utf8_tail(text: str, limit: int, marker: str = TRUNCATION_MARKER) -> str:
    """Like :func:`truncate_utf8`, but keep the end of ``text`` (for log tails)."""
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    mark = marker.encode("utf-8")
    if len(mark) >= limit:
        return mark[:limit].decode("utf-8", "ignore")
    return marker + raw[len(raw) - (limit - len(mark)) :].decode("utf-8", "ignore")


def _limit(limit: int) -> AfterValidator:
    return AfterValidator(lambda text: truncate_utf8(text, limit))


Detail = Annotated[str, _limit(DETAIL_MAX_BYTES)]
"""A human-readable detail string, truncated to 2 kB."""

SummaryMd = Annotated[str, _limit(SUMMARY_MAX_BYTES)]
"""An agent summary in Markdown, truncated to 8 kB."""


class WireModel(BaseModel):
    """Base of every wire model and its parts: unknown fields are ignored (SPEC §4 rule 2)."""

    model_config = ConfigDict(
        extra="ignore",
        validate_by_name=True,
        validate_by_alias=True,
        serialize_by_alias=True,
    )


class Contract(WireModel):
    """A top-level payload with a ``schema`` field ``torca.<name>/<major>`` (SPEC §4 rule 1)."""

    contract_name: ClassVar[str]
    """The ``<name>`` in ``torca.<name>/<major>``; each subclass gives ``schema_`` its default."""

    schema_: str = Field(alias="schema")

    @model_validator(mode="before")
    @classmethod
    def _check_schema_first(cls, data: object) -> object:
        """Check the major before any other field, so a v2 payload fails as a version error."""
        if isinstance(data, dict):
            value = data.get("schema", data.get("schema_"))
            if value is not None:
                check_schema(value, cls.contract_name)
        return data

    def to_json(self) -> str:
        """Compact JSON with field aliases (``schema``), the form sent over the wire."""
        return self.model_dump_json()

    def wire_size(self) -> int:
        """UTF-8 bytes of :meth:`to_json`."""
        return len(self.to_json().encode("utf-8"))
