"""Per-host gateway tokens (SPEC §10.1, R9).

A token is ``torca_h_`` followed by 43 random URL-safe characters. The Bridge store keeps only its
first :data:`PREFIX_CHARS` characters (to find the row) and a salted scrypt hash, so a copy of
``torca.db`` does not let anyone call the gateway. Nothing here logs a token.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import sqlite3
from datetime import timedelta

from torca.store import HostToken, Store

__all__ = [
    "LAST_USED_INTERVAL",
    "PREFIX_CHARS",
    "TOKEN_PREFIX",
    "hash_token",
    "issue",
    "new_token",
    "verify",
]

TOKEN_PREFIX = "torca_h_"  # noqa: S105 - the public marker of a token, not a secret
PREFIX_CHARS = 12
"""How much of a token is stored in clear: ``torca_h_`` and 4 random characters."""

LAST_USED_INTERVAL = timedelta(minutes=1)
"""``last_used_at`` is written at most this often per token."""

MAX_TOKEN_CHARS = 128
"""Longer input is refused before hashing, so a caller cannot make the Bridge hash megabytes."""

# scrypt with N=2^14, r=8, p=1 (16 MiB, tens of milliseconds): the parameters are kept in the
# stored value, so they can be raised later without breaking stored tokens.
_SCRYPT_N = 2**14
_SCRYPT_R = 8
_SCRYPT_P = 1
_HASH_BYTES = 32
_SALT_BYTES = 16
_ADD_ATTEMPTS = 5


def new_token() -> str:
    """A fresh random token. Show it once; store only :func:`hash_token` of it."""
    return TOKEN_PREFIX + secrets.token_urlsafe(32)


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _scrypt(token: str, salt: bytes, n: int, r: int, p: int) -> bytes:
    return hashlib.scrypt(
        token.encode("utf-8"), salt=salt, n=n, r=r, p=p, maxmem=64 * 1024 * 1024, dklen=_HASH_BYTES
    )


def hash_token(token: str, salt: bytes | None = None) -> str:
    """``scrypt$N$r$p$<salt>$<hash>`` of ``token``, with a new random salt unless one is given."""
    salt = secrets.token_bytes(_SALT_BYTES) if salt is None else salt
    digest = _scrypt(token, salt, _SCRYPT_N, _SCRYPT_R, _SCRYPT_P)
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${_b64(salt)}${_b64(digest)}"


def _matches(token: str, stored: str) -> bool:
    try:
        scheme, n, r, p, salt, digest = stored.split("$")
        if scheme != "scrypt":
            return False
        expected = _unb64(digest)
        actual = _scrypt(token, _unb64(salt), int(n), int(r), int(p))
    except ValueError:
        return False
    return hmac.compare_digest(actual, expected)


# Hashed against when no row matches, so that an unknown prefix costs as long as a known one.
_DUMMY_HASH = hash_token(TOKEN_PREFIX + "0" * 43, salt=b"\0" * _SALT_BYTES)


def issue(store: Store, host: str, created_by: str) -> tuple[str, HostToken]:
    """Create and store a token for ``host``. Returns the token (show it once) and its row."""
    for _ in range(_ADD_ATTEMPTS):
        token = new_token()
        try:
            row = store.add_host_token(host, token[:PREFIX_CHARS], hash_token(token), created_by)
        except sqlite3.IntegrityError:  # the 4 random prefix characters are taken; draw again
            continue
        return token, row
    raise RuntimeError("could not find an unused token prefix")


def verify(store: Store, token: str) -> str | None:
    """The host that ``token`` belongs to, or None if it is unknown, wrong or revoked.

    The hash is computed whether or not the prefix is known, and compared in constant time.
    ``last_used_at`` is updated at most once per :data:`LAST_USED_INTERVAL`.
    """
    if len(token) > MAX_TOKEN_CHARS or not token.startswith(TOKEN_PREFIX):
        return None
    row = store.find_host_token(token[:PREFIX_CHARS])
    good = _matches(token, _DUMMY_HASH if row is None else row.hash)
    if row is None or not good or row.revoked_at is not None:
        return None
    now = store.clock()
    if row.last_used_at is None or now - row.last_used_at >= LAST_USED_INTERVAL:
        store.touch_host_token(row.id, now, LAST_USED_INTERVAL)
    return row.host
