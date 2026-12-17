"""Canonical JSON and the exact bytes that are signed in ``torca.cloud/1`` (SPEC-R3-UI §7.2).

The rules are written out for other implementers in ``docs/cloud-protocol.md`` ("Canonical JSON"
and "What is signed") and pinned byte for byte by ``tests/contracts/cloud/signing.json``.

This module defines the bytes and the interface only. The Ed25519 primitive is not here: torca has
no direct dependency that provides it, and choosing one is left to R3-CMDCORE, which implements
:class:`Signer` and :class:`Verifier`.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal, Protocol

MAX_SAFE_INTEGER = 2**53 - 1
"""Largest integer magnitude allowed in canonical JSON (exact in every JSON implementation)."""

SIGNATURE_FIELD = "signature"
"""The one top-level member left out of the signed bytes."""

Purpose = Literal["request", "key"]
"""What is signed: a request to the Bridge, or the service's next signing key."""

_PREFIX: dict[Purpose, bytes] = {
    "request": b"torca.cloud/1 request\n",
    "key": b"torca.cloud/1 key\n",
}


class CanonicalJsonError(ValueError):
    """A value has no canonical JSON form (a float, a huge integer, a non-ASCII key …)."""


def _check(value: object, where: str) -> None:
    if value is None or isinstance(value, bool | str):
        if isinstance(value, str):
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise CanonicalJsonError(f"{where}: string is not valid Unicode") from exc
        return
    if isinstance(value, int):
        if abs(value) > MAX_SAFE_INTEGER:
            raise CanonicalJsonError(f"{where}: integer {value} is outside ±(2**53 - 1)")
        return
    if isinstance(value, float):
        raise CanonicalJsonError(f"{where}: numbers with a fraction or exponent are not allowed")
    if isinstance(value, list | tuple):
        for index, item in enumerate(value):
            _check(item, f"{where}[{index}]")
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise CanonicalJsonError(f"{where}: object key {key!r} is not a string")
            if not key.isascii():
                raise CanonicalJsonError(f"{where}: object key {key!r} is not ASCII")
            _check(item, f"{where}.{key}")
        return
    raise CanonicalJsonError(f"{where}: {type(value).__name__} is not a JSON value")


def canonical_json(value: object) -> bytes:
    """The canonical JSON form of a JSON value, as UTF-8 bytes.

    - Object members sorted by key; keys must be ASCII, so code point and UTF-16 order agree.
    - No whitespace: separators are ``,`` and ``:``.
    - Strings: UTF-8, non-ASCII characters written as themselves; only ``"``, ``\\`` and the
      control characters U+0000 to U+001F are escaped (``\\b \\f \\n \\r \\t``, others ``\\u00xx``
      in lower-case hex). This is what ``JSON.stringify`` writes.
    - Numbers: integers only, at most 2**53 - 1 in magnitude, no leading ``+``, no exponent.
    - ``true``, ``false``, ``null`` as such.

    Raises :class:`CanonicalJsonError` for anything else.
    """
    _check(value, "$")
    text = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return text.encode("utf-8")


class DuplicateMemberError(ValueError):
    """A JSON object names the same member twice; such a message is never verified or acted on."""


def _no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise DuplicateMemberError(f"member {key!r} appears twice in one object")
        out[key] = value
    return out


def loads_strict(text: str | bytes) -> dict[str, Any]:
    """Parse JSON as a receiver of signed messages must: a duplicate member name at any depth is an
    error. Parsers disagree on which of two equal names wins, so a signature checked by one parser
    could cover a value another parser never sees.
    """
    value = json.loads(text, object_pairs_hook=_no_duplicates)
    if not isinstance(value, dict):
        raise ValueError("a torca.cloud/1 message is a JSON object")
    return value


def signed_bytes(message: Mapping[str, Any], purpose: Purpose = "request") -> bytes:
    """The bytes a signature covers: a fixed prefix, then the canonical JSON of ``message``.

    ``message`` is the JSON object **as received**, unknown members included, with only the
    top-level ``signature`` member removed. Never rebuild it from a parsed model: a model drops
    members it does not know, and a field added in a later minor would then break every signature.
    """
    body = {key: value for key, value in message.items() if key != SIGNATURE_FIELD}
    return _PREFIX[purpose] + canonical_json(body)


def record_rev(data: Mapping[str, Any]) -> str:
    """The ``rev`` of a record: lower-case hex SHA-256 of the canonical JSON of its ``data``.

    Records carry no floats in their canonical form, so callers pass ``data`` as dumped with
    ``mode="json"``; a float (sizes in GB, costs) is first written as a string by
    :func:`rev_safe`.
    """
    return hashlib.sha256(canonical_json(rev_safe(data))).hexdigest()


def rev_safe(value: object) -> object:
    """``value`` with every float replaced by its ``repr`` string, for hashing only."""
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, list | tuple):
        return [rev_safe(item) for item in value]
    if isinstance(value, Mapping):
        return {key: rev_safe(item) for key, item in value.items()}
    return value


def b64url(raw: bytes) -> str:
    """Base64url without padding, the encoding of keys and signatures on the wire."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def from_b64url(text: str) -> bytes:
    """Inverse of :func:`b64url`; raises ``ValueError`` for anything that is not base64url."""
    if not text.isascii() or any(c in text for c in "+/="):
        raise ValueError("not unpadded base64url")
    try:
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except binascii.Error as exc:
        raise ValueError("not unpadded base64url") from exc


class Signer(Protocol):
    """Makes Ed25519 signatures with one key (the service side; the fake service in tests)."""

    @property
    def key_id(self) -> str:
        """The id the key is published under in ``hello``."""
        ...

    def sign(self, data: bytes) -> bytes:
        """The 64-byte Ed25519 signature of ``data``."""
        ...


class Verifier(Protocol):
    """Checks Ed25519 signatures against the keys pinned on the Bridge (R3-CMDCORE)."""

    def verify(self, key_id: str, signature: bytes, data: bytes) -> bool:
        """Whether ``signature`` is valid for ``data`` under the pinned key ``key_id``.

        An unknown ``key_id`` is ``False``, never an exception.
        """
        ...
