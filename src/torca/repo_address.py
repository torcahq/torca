"""Repository addresses (LEAN-REPOS-DB): checked, normalised and compared.

An address is a clone URL (``https://host/owner/name``, ``ssh://git@host/owner/name``), an
scp-style one (``git@host:owner/name``) or ``owner/name`` (host left to the publisher). Anything
else is refused: ``file:`` and ``ext::`` forms, local paths, a leading ``-`` (an option for git),
and a user name or password in an ``http(s)`` address or a password anywhere. A refusal message
never repeats the address.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import urlsplit

__all__ = ["Address", "AddressError", "parse", "strip_credentials"]

_SCP = re.compile(r"^(?P<user>[A-Za-z0-9_.-]+)@(?P<host>[A-Za-z0-9.-]+):(?P<path>[^:\s].*)$")
_SLUG = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_PART = re.compile(r"^[A-Za-z0-9_.-]+$")


class AddressError(ValueError):
    """An address torca does not take. The message never holds the address."""


@dataclass(frozen=True, slots=True)
class Address:
    """A checked address. ``url`` is the clone address, ``key`` the same for every spelling of
    one repository (in lower case: the forges do not tell ``Acme/API`` from ``acme/api``),
    ``host`` empty for a bare ``owner/name``."""

    url: str
    key: str
    host: str
    owner: str
    name: str


def _parts(path: str) -> tuple[str, str]:
    pieces = [p for p in path.strip("/").removesuffix(".git").split("/") if p]
    if len(pieces) < 2 or not all(_PART.fullmatch(p) and p not in (".", "..") for p in pieces):
        raise AddressError("the address must end in owner/name")
    return "/".join(pieces[:-1]), pieces[-1]


def parse(text: str) -> Address:
    """Check and normalise ``text``. Raises :class:`AddressError`."""
    raw = text.strip()
    if not raw or any(c.isspace() or not c.isprintable() for c in raw):
        raise AddressError("the repository address is empty or has a space or control character")
    if raw.startswith("-"):
        raise AddressError("a repository address must not start with '-'")
    lowered = raw.lower()
    if lowered.startswith(("file:", "ext::")) or "::" in raw:
        raise AddressError("only an https or ssh repository address is accepted here")
    if raw.startswith(("/", ".", "~")):
        raise AddressError("a path on a machine is not a repository address")
    if "://" in raw:
        parts = urlsplit(raw)
        scheme = parts.scheme.lower()
        if scheme not in ("https", "http", "ssh"):
            raise AddressError("only an https or ssh repository address is accepted here")
        if parts.password is not None or (scheme != "ssh" and parts.username is not None):
            raise AddressError(
                "the address has a user name or password in it; use the publisher's token instead"
            )
        if parts.username not in (None, "git") or parts.query or parts.fragment:
            raise AddressError("the address has a user name, query or fragment it must not have")
        host = (parts.hostname or "").lower()
        if not host:
            raise AddressError("the address has no host")
        owner, name = _parts(parts.path)
        try:
            port = parts.port
        except ValueError:
            raise AddressError("the address has an invalid port") from None
        shown = host if port is None else f"{host}:{port}"
        url = (
            f"ssh://git@{shown}/{owner}/{name}"
            if scheme == "ssh"
            else f"https://{shown}/{owner}/{name}"
        )
        return Address(url, f"{host}/{owner}/{name}".lower(), host, owner, name)
    if match := _SCP.match(raw):
        if match["user"] != "git":
            raise AddressError("the address has a user name it must not have (only git@ is taken)")
        host = match["host"].lower()
        owner, name = _parts(match["path"])
        key = f"{host}/{owner}/{name}".lower()
        return Address(f"git@{host}:{owner}/{name}", key, host, owner, name)
    if _SLUG.fullmatch(raw):
        owner, name = _parts(raw)
        return Address(f"{owner}/{name}", f"/{owner}/{name}".lower(), "", owner, name)
    raise AddressError("not a repository address: give https://host/owner/name or owner/name")


def strip_credentials(text: str) -> str:
    """``text`` (the remote of a checkout) without the user name and password of an http(s)
    address; any other form is returned as it is."""
    raw = text.strip()
    if "://" in raw:
        parts = urlsplit(raw)
        if parts.scheme.lower() in ("http", "https") and "@" in parts.netloc:
            host = parts.netloc.rpartition("@")[2]
            return parts._replace(netloc=host).geturl()
        if parts.password is not None and parts.hostname:
            port = f":{parts.port}" if parts.port else ""
            return parts._replace(netloc=f"{parts.username or ''}@{parts.hostname}{port}").geturl()
    return raw
