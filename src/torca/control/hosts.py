"""``torca hosts token``: the per-host gateway tokens in the Bridge store (SPEC §10.1, R9).

The token itself is returned once, by :func:`add_token`, and never stored, logged or redacted
here: the caller prints it to stdout and forgets it.
"""

from __future__ import annotations

import contextlib
import getpass
import os
import re
import socket
import sqlite3
from collections.abc import Iterator
from datetime import datetime

from torca.config.load import load_config
from torca.control import NotFound, ViewModel
from torca.gateway import tokens
from torca.store import HostToken, Store, StoreError

__all__ = [
    "HostsError",
    "TokenAdded",
    "TokenList",
    "TokenRevoked",
    "TokenView",
    "add_token",
    "list_tokens",
    "revoke_tokens",
]

_HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")


class HostsError(Exception):
    """The Bridge store cannot be read or written, or a host name is not valid (exit 1)."""


class TokenView(ViewModel):
    """One token, without its secret part."""

    host: str
    prefix: str
    created_at: datetime | None
    created_by: str | None
    last_used_at: datetime | None
    revoked_at: datetime | None


class TokenAdded(ViewModel):
    """A new token: ``token`` is shown this once and cannot be read again."""

    host: str
    prefix: str
    token: str
    created_at: datetime | None


class TokenList(ViewModel):
    tokens: list[TokenView]


class TokenRevoked(ViewModel):
    revoked: list[TokenView]


def _view(row: HostToken) -> TokenView:
    return TokenView(
        host=row.host,
        prefix=row.prefix,
        created_at=row.created_at,
        created_by=row.created_by,
        last_used_at=row.last_used_at,
        revoked_at=row.revoked_at,
    )


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except (StoreError, sqlite3.Error, OSError) as error:
        raise HostsError(str(error)) from error


def _open(config_path: str | os.PathLike[str] | None) -> Store:
    config = load_config(config_path)
    with _errors():
        return Store.in_data_dir(config.bridge.data_dir)


def _created_by() -> str:
    try:
        user = getpass.getuser()
    except (OSError, KeyError):  # no login name and no passwd entry
        user = str(os.getuid())
    return f"cli:{user}@{socket.gethostname().split('.')[0].lower()}"


def check_host(host: str) -> str:
    """``host`` if it is a valid host name; raises :class:`HostsError` otherwise."""
    if not _HOST.fullmatch(host) or host.startswith(tokens.TOKEN_PREFIX):
        raise HostsError(
            f'"{host}" is not a valid host name (letters, digits, ".", "_" and "-", up to 63)'
        )
    return host


def add_token(config_path: str | os.PathLike[str] | None, host: str) -> TokenAdded:
    """Create a token for ``host``. Earlier tokens of the host stay valid until revoked."""
    check_host(host)
    store = _open(config_path)
    with _errors():
        token, row = tokens.issue(store, host, _created_by())
    return TokenAdded(host=row.host, prefix=row.prefix, token=token, created_at=row.created_at)


def list_tokens(config_path: str | os.PathLike[str] | None) -> TokenList:
    """Every token, revoked ones included."""
    store = _open(config_path)
    with _errors():
        return TokenList(tokens=[_view(r) for r in store.list_host_tokens()])


def revoke_tokens(config_path: str | os.PathLike[str] | None, target: str) -> TokenRevoked:
    """Revoke the token with prefix ``target`` (it starts with ``torca_h_``), or every token of
    the host ``target``.

    A whole token is refused: the prefix is enough, and a token should not be typed in a shell.

    Raises :class:`~torca.control.NotFound` when no token that is still valid matches.
    """
    prefix: str | None = None
    if target.startswith(tokens.TOKEN_PREFIX):
        if len(target) != tokens.PREFIX_CHARS:
            raise HostsError(f"a token prefix has exactly {tokens.PREFIX_CHARS} characters")
        prefix = target
    else:
        check_host(target)
    store = _open(config_path)
    with _errors():
        if prefix is not None:
            rows = store.revoke_host_tokens(prefix=prefix)
        else:
            rows = store.revoke_host_tokens(host=target)
    if not rows:
        what = f'prefix "{prefix}"' if prefix is not None else f'host "{target}"'
        raise NotFound(f"no valid token with {what}")
    return TokenRevoked(revoked=[_view(r) for r in rows])
