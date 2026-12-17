"""Git over SSH for torca repos: the forced command of a worker key, and the line that pins it.

A worker key in the Bridge's ``authorized_keys`` runs ``torca repos serve`` instead of a shell.
:func:`serve` reads the client's request from ``SSH_ORIGINAL_COMMAND`` and runs ``git upload-pack``
or ``git receive-pack`` on one entry of the repos folder, or refuses with one line on stderr.
:func:`authorized_keys_line` builds that ``authorized_keys`` line.

This module does not import :mod:`torca.codestore`; it only needs the repos folder.
"""

from __future__ import annotations

import base64
import binascii
import os
import re
import shlex
import struct
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import TextIO

NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
"""A valid repo name; the entry is ``<root>/<name>.git``."""

MAX_SHOWN = 200
"""At most this many characters of a refused request are echoed."""

_SERVICES = {
    "git-upload-pack": "upload-pack",
    "git-receive-pack": "receive-pack",
    "git upload-pack": "upload-pack",
    "git receive-pack": "receive-pack",
}

_KEY_TYPES = frozenset(
    {
        "ssh-ed25519",
        "ssh-rsa",
        "ecdsa-sha2-nistp256",
        "ecdsa-sha2-nistp384",
        "ecdsa-sha2-nistp521",
        "sk-ssh-ed25519@openssh.com",
        "sk-ecdsa-sha2-nistp256@openssh.com",
    }
)
_BLOB = re.compile(r"^[A-Za-z0-9+/]+={0,2}$")
_GIT_PROTOCOL = re.compile(r"^version=[0-9]+$")

Exec = Callable[[str, Sequence[str], Mapping[str, str]], object]
"""``os.execvpe``: never returns in production; tests inject a recorder."""


def _execvpe(file: str, argv: Sequence[str], env: Mapping[str, str]) -> object:
    return os.execvpe(file, list(argv), dict(env))  # noqa: S606 - no shell on purpose


class Refused(Exception):
    """The request, key or option is not allowed; the message says why."""


def parse_allow(values: Iterable[str] | None) -> list[str] | None:
    """The names of ``--allow`` values (each may hold several, comma-separated), or ``None``."""
    if values is None:
        return None
    names = [name.strip() for value in values for name in value.split(",") if name.strip()]
    if not names:
        raise Refused("--allow names no repo")
    for name in names:
        if not NAME.fullmatch(name):
            raise Refused(f"invalid repo name in --allow: {_shown(name)}")
    return list(dict.fromkeys(names))


def resolve_request(
    request: str | None, root: Path, allow: Iterable[str] | None = None
) -> tuple[str, Path]:
    """The git service (``upload-pack`` or ``receive-pack``) and the entry ``request`` names.

    Raises :class:`Refused` unless ``request`` is exactly one git service and one path that
    resolves to an existing ``<root>/<name>.git`` folder (with ``name`` in ``allow``, if given).
    """
    if request is None or not request.strip():
        raise Refused("no command (interactive logins are not allowed)")
    try:
        words = shlex.split(request, comments=False, posix=True)
    except ValueError:
        raise Refused(f"cannot parse request: {_shown(request)}") from None
    if words[:1] == ["git"]:
        verb, args = " ".join(words[:2]), words[2:]
    else:
        verb, args = words[0], words[1:]
    service = _SERVICES.get(verb)
    if service is None:
        raise Refused(f"not a git fetch or push: {_shown(request)}")
    if len(args) != 1 or not args[0] or args[0].startswith("-"):
        raise Refused(f"expected one repo path: {_shown(request)}")
    return service, _resolve_entry(args[0], root, allow, request)


def resolve_entry(root: Path, name: str, allow: Iterable[str] | None = None) -> Path:
    """The existing entry ``<root>/<name>.git`` (resolved), with ``name`` in ``allow`` if given.

    Raises :class:`Refused` for an invalid name, a name outside ``allow``, an entry that resolves
    outside ``root`` (a symlink, for example) or a missing entry.
    """
    if not NAME.fullmatch(name):
        raise Refused(f"invalid repo name: {_shown(name)}")
    raw = f"{name}.git"
    return _resolve_entry(raw, root, allow, raw)


def _resolve_entry(raw: str, root: Path, allow: Iterable[str] | None, request: str) -> Path:
    if "\0" in raw:
        raise Refused(f"invalid path: {_shown(request)}")
    base = os.path.realpath(root)
    if raw == "~" or raw.startswith("~/"):
        relative = raw[2:]
    elif raw.startswith("~"):
        raise Refused(f"not a torca repo: {_shown(request)}")
    elif os.path.isabs(raw):
        relative = None
    else:
        relative = raw
    if relative is None:
        candidate = raw
    else:
        parts = Path(relative).parts
        # ``repos/app.git`` names the same entry as ``app.git``: the folder's own name may lead.
        if len(parts) > 1 and parts[0] == Path(base).name:
            relative = os.path.join(*parts[1:])
        candidate = os.path.join(base, relative)
    resolved = Path(os.path.realpath(candidate))
    name = resolved.name.removesuffix(".git")
    if (
        str(resolved.parent) != base
        or not resolved.name.endswith(".git")
        or not NAME.fullmatch(name)
    ):
        raise Refused(f"not a torca repo: {_shown(request)}")
    if allow is not None and name not in set(allow):
        raise Refused(f"repo not allowed for this key: {_shown(request)}")
    if not resolved.is_dir():
        raise Refused(f"no such repo: {_shown(request)}")
    return resolved


def git_environment(environ: Mapping[str, str]) -> dict[str, str]:
    """``environ`` without ``GIT_*`` variables a client could send, except a plain
    ``GIT_PROTOCOL=version=N`` (protocol v2)."""
    env = {key: value for key, value in environ.items() if not key.startswith("GIT_")}
    protocol = environ.get("GIT_PROTOCOL", "")
    if _GIT_PROTOCOL.fullmatch(protocol):
        env["GIT_PROTOCOL"] = protocol
    return env


def serve(
    request: str | None,
    root: Path,
    allow: Iterable[str] | None = None,
    *,
    exec_: Exec = _execvpe,
    environ: Mapping[str, str] | None = None,
    err: TextIO | None = None,
) -> int:
    """Run the git service ``request`` asks for, or refuse it; returns the exit code.

    In production ``exec_`` replaces this process and never returns; no shell is involved.
    """
    stream = sys.stderr if err is None else err
    try:
        service, entry = resolve_request(request, root, allow)
    except Refused as refused:
        print(f"torca repos serve: refused: {refused}", file=stream)
        return 1
    env = git_environment(os.environ if environ is None else environ)
    try:
        exec_("git", ["git", service, str(entry)], env)
    except OSError as error:
        print(f"torca repos serve: cannot run git: {error.strerror or error}", file=stream)
        return 1
    return 0


def check_key(key: str) -> str:
    """``key`` as one ``authorized_keys`` key (``<type> <base64> [comment]``) without options.

    Raises :class:`Refused` for options, several lines, control characters or a malformed key.
    """
    key = key.strip()
    if not key:
        raise Refused("the key is empty")
    if any(ord(c) < 32 or ord(c) == 127 for c in key):
        raise Refused("the key must be one line without control characters")
    words = key.split()
    if words[0] not in _KEY_TYPES:
        raise Refused("the key must start with its type (for example ssh-ed25519), without options")
    if len(words) < 2 or not _BLOB.fullmatch(words[1]):
        raise Refused("the key has no valid base64 body")
    try:
        blob = base64.b64decode(words[1], validate=True)
        (length,) = struct.unpack(">I", blob[:4])
        embedded = blob[4 : 4 + length].decode("ascii")
    except (binascii.Error, struct.error, UnicodeDecodeError):
        raise Refused("the key has no valid base64 body") from None
    if embedded != words[0]:
        raise Refused(f"the key body is a {_shown(embedded)} key, not {words[0]}")
    return " ".join(words)


def read_key_file(path: Path) -> str:
    """The one key in ``path`` (a ``.pub`` file); raises :class:`Refused` for anything else."""
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise Refused(f"cannot read {path}: {error}") from None
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        raise Refused(f"{path} must hold exactly one key")
    return lines[0]


def authorized_keys_line(
    executable: str, key: str, allow: Sequence[str] | None = None, root: Path | None = None
) -> str:
    """The ``authorized_keys`` line that pins ``key`` to ``<executable> repos serve``."""
    words = [executable, "repos", "serve"]
    if allow is not None:
        words += ["--allow", ",".join(allow)]
    if root is not None:
        words += ["--root", os.path.abspath(root.expanduser())]
    command = shlex.join(words)
    if any(c in command for c in '"\\') or any(ord(c) < 32 or ord(c) == 127 for c in command):
        raise Refused(
            "the command cannot be quoted for authorized_keys "
            "(the executable or root contains \", \\, ' or a control character)"
        )
    return f'command="{command}",restrict {check_key(key)}'


def _shown(text: str) -> str:
    """``text`` cut to :data:`MAX_SHOWN` characters, on one printable line."""
    cut = text[:MAX_SHOWN]
    printable = "".join(c if c.isprintable() else "?" for c in cut)
    return repr(printable) + ("…" if len(text) > MAX_SHOWN else "")
