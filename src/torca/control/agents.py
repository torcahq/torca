"""``torca mcp token``: agent tokens, for an agent on another machine that reaches the Bridge's
MCP server without an SSH login (MCP-TOKENS).

An agent token (``torca_a_`` and 43 characters) is not a host token: it opens nothing of the
gateway, and a host token opens nothing here. It is made, hashed, shown once, cached and
revoked as a host token is (:mod:`torca.gateway.tokens`). These functions are for a person at the
command line; no MCP tool calls them.

The token itself is returned once, by :func:`add_token`, and never stored, logged or redacted
here: the caller prints it to stdout and forgets it.
"""

from __future__ import annotations

import contextlib
import re
import sqlite3
from collections.abc import Iterator, Sequence
from datetime import datetime

from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control.hosts import HostsError, _created_by
from torca.control.queues import QueueError, open_queues
from torca.gateway import tokens
from torca.redact import redact
from torca.store import AgentToken, Store, StoreError

__all__ = [
    "AgentTokenAdded",
    "AgentTokenList",
    "AgentTokenRevoked",
    "AgentTokenView",
    "AgentsError",
    "add_token",
    "check_token",
    "list_tokens",
    "revoke_tokens",
]

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")


class AgentsError(HostsError):
    """The store cannot be read or written, or a name or repository is not valid (exit 1)."""


class AgentTokenView(ViewModel):
    """One agent token, without its secret part."""

    name: str
    prefix: str
    repos: list[str]
    created_at: datetime | None
    created_by: str | None
    last_used_at: datetime | None
    revoked_at: datetime | None


class AgentTokenAdded(ViewModel):
    """A new token: ``token`` is shown this once and cannot be read again."""

    name: str
    prefix: str
    token: str
    repos: list[str]
    created_at: datetime | None


class AgentTokenList(ViewModel):
    tokens: list[AgentTokenView]


class AgentTokenRevoked(ViewModel):
    revoked: list[AgentTokenView]


def _view(row: AgentToken) -> AgentTokenView:
    return AgentTokenView(
        name=row.name,
        prefix=row.prefix,
        repos=list(row.repos),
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
        raise AgentsError(str(error)) from error


def _open(config_path: str | None) -> tuple[TorcaConfig, Store]:
    """``open_queues``, with a store that cannot be opened reported as an :class:`AgentsError`."""
    try:
        return open_queues(config_path)
    except QueueError as error:
        raise AgentsError(str(error)) from None


def check_name(name: str) -> str:
    """``name`` if it is a valid token name; raises :class:`AgentsError` otherwise."""
    if not _NAME.fullmatch(name) or name.startswith("torca_") or redact(name) != name:
        raise AgentsError(
            f'"{name}" is not a valid token name (letters, digits, ".", "_" and "-", up to 63); '
            "choose a short name for the agent, for example planner-1"
        )
    return name


def add_token(config_path: str | None, name: str, repos: Sequence[str] = ()) -> AgentTokenAdded:
    """Create an agent token named ``name`` that may add tickets to ``repos`` only (without
    ``repos``: every repository known now; a repository added later needs a new token).

    Raises :class:`AgentsError` for a bad name, an unknown repository (the message lists the known
    ones) or a name that has a valid token already (revoke it first).
    """
    check_name(name)
    config, store = _open(config_path)
    known = sorted(config.projects)
    unknown = sorted({r for r in repos if r not in config.projects})
    if unknown:
        raise AgentsError(
            f"unknown repository {', '.join(repr(r) for r in unknown)}; "
            f"known: {', '.join(known) or 'none'}. Add it with `torca repo add`, "
            "or name a known one with --repo"
        )
    allowed = sorted(set(repos)) if repos else known
    with _errors():
        token, row = tokens.issue_agent(store, name, allowed, _created_by())
    return AgentTokenAdded(
        name=row.name,
        prefix=row.prefix,
        token=token,
        repos=list(row.repos),
        created_at=row.created_at,
    )


def list_tokens(config_path: str | None) -> AgentTokenList:
    """Every agent token, revoked ones included."""
    _, store = _open(config_path)
    with _errors():
        return AgentTokenList(tokens=[_view(r) for r in store.list_agent_tokens()])


def revoke_tokens(config_path: str | None, target: str) -> AgentTokenRevoked:
    """Revoke the agent token with prefix ``target`` (it starts with ``torca_a_``), or the valid
    token named ``target``.

    A whole token is refused: the prefix is enough, and a token should not be typed in a shell.

    Raises :class:`~torca.control.NotFound` when no token that is still valid matches.
    """
    prefix: str | None = None
    if target.startswith(tokens.AGENT_TOKEN_PREFIX):
        if len(target) != tokens.PREFIX_CHARS:
            raise AgentsError(
                f"a token prefix has exactly {tokens.PREFIX_CHARS} characters; "
                "give the prefix `torca mcp token list` shows, or the token's name"
            )
        prefix = target
    else:
        check_name(target)
    _, store = _open(config_path)
    with _errors():
        rows = (
            store.revoke_agent_tokens(prefix=prefix)
            if prefix is not None
            else store.revoke_agent_tokens(name=target)
        )
    if not rows:
        what = f'prefix "{prefix}"' if prefix is not None else f'name "{target}"'
        raise NotFound(f"no valid agent token with {what}; see `torca mcp token list`")
    return AgentTokenRevoked(revoked=[_view(r) for r in rows])


def check_token(store: Store, token: str) -> tokens.AgentIdentity | None:
    """The agent behind ``token`` (its name and the repositories it may add tickets to), or None
    if it is unknown, wrong or revoked. A host token is refused. The HTTP server calls this
    through :class:`torca.gateway.app.TokenCache`, and refuses a ticket for a repository outside
    ``repos`` (:meth:`~torca.gateway.tokens.AgentIdentity.may_add_to`)."""
    return tokens.verify_agent(store, token)
