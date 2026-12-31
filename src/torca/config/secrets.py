"""Secret references, resolved at the moment of use on the machine that uses them (SPEC §10.2).

Three schemes are supported:

* ``env:NAME``: the value of environment variable ``NAME``;
* ``file:PATH``: the content of a file (``~`` is expanded; one trailing line break is dropped). The
  file must be a regular file owned by the current user with no group or other permission bits (mode
  0600 or 0400).
* ``keyring:SERVICE/NAME``: the password stored in the OS keyring under ``SERVICE`` and ``NAME``
  (needs the ``torca-cli[keyring]`` extra and a keyring backend).

Every resolved value is registered with the process-wide redactor
(:func:`torca.redact.get_redactor`), so it is replaced in every log and report that leaves the
process. Error messages name the reference or the path, never the content.
"""

from __future__ import annotations

import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType
from typing import NoReturn

from torca.redact import Redactor, get_redactor

__all__ = [
    "SUPPORTED_SCHEMES",
    "SecretError",
    "SecretResolver",
    "SecretValue",
    "import_keyring",
]

SUPPORTED_SCHEMES = ("env", "file", "keyring")
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SCHEME = re.compile(r"[a-z][a-z0-9_-]{0,15}")
_MAX_FILE_BYTES = 64 * 1024


class SecretError(ValueError):
    """A secret reference is malformed, uses an unsupported scheme, or cannot be resolved safely."""


def import_keyring() -> ModuleType:
    """The optional ``keyring`` package, imported on first use.

    Raises :class:`SecretError` naming the ``torca-cli[keyring]`` extra when it is not installed.
    """
    try:
        import keyring
    except ImportError:
        raise SecretError(
            "the 'keyring' package is not installed; install the torca-cli[keyring] extra"
        ) from None
    return keyring


class SecretValue:
    """A resolved secret. ``repr()`` and ``str()`` hide the value; it cannot be pickled or copied by
    value.

    Call :meth:`get_secret_value` only at the point where the value is handed to its consumer
    (an HTTP header, a child process environment).
    """

    __slots__ = ("_ref", "_value")

    def __init__(self, value: str, ref: str) -> None:
        self._value = value
        self._ref = ref

    @property
    def ref(self) -> str:
        """The reference this value was resolved from (not secret)."""
        return self._ref

    def get_secret_value(self) -> str:
        """The secret itself."""
        return self._value

    def __repr__(self) -> str:
        return f"SecretValue(ref={self._ref!r}, value='**********')"

    def __str__(self) -> str:
        return "**********"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SecretValue):
            return NotImplemented
        return self._value == other._value

    def __hash__(self) -> int:
        return hash(self._value)

    def __reduce__(self) -> NoReturn:
        raise TypeError("a SecretValue is never serialised; pass the reference instead")


class SecretResolver:
    """Resolves ``env:``, ``file:`` and ``keyring:`` secret references (SPEC §10.2, R31).

    ``environ`` defaults to ``os.environ``; ``redactor`` to the process-wide one.
    """

    def __init__(
        self,
        *,
        environ: Mapping[str, str] | None = None,
        redactor: Redactor | None = None,
    ) -> None:
        self._environ = os.environ if environ is None else environ
        self._redactor = redactor or get_redactor()

    def resolve(self, ref: str) -> SecretValue:
        """Resolve ``ref`` and register the value with the redactor.

        Raises :class:`SecretError` for a malformed reference, an unsupported scheme, an unset or
        empty variable, a missing, empty, unreadable or unsafe file, and a keyring entry that is
        missing, empty or cannot be read.
        """
        scheme, sep, rest = ref.partition(":")
        if not sep or not _SCHEME.fullmatch(scheme):
            # Never echo the input: it may be a pasted secret rather than a reference.
            raise SecretError(
                "not a secret reference; expected 'env:NAME', 'file:PATH' or 'keyring:SERVICE/NAME'"
            )
        if scheme == "env":
            value = self._from_env(rest)
        elif scheme == "file":
            value = self._from_file(rest)
        elif scheme == "keyring":
            value = self._from_keyring(rest)
        else:
            raise SecretError(
                f"unsupported secret scheme {scheme!r}; supported: "
                + ", ".join(f"{s}:" for s in SUPPORTED_SCHEMES)
            )
        self._redactor.register(value)
        return SecretValue(value, ref)

    def _from_env(self, name: str) -> str:
        if not _ENV_NAME.fullmatch(name):
            raise SecretError(f"invalid environment variable name in secret reference 'env:{name}'")
        value = self._environ.get(name, "")
        if not value:
            raise SecretError(f"secret reference 'env:{name}': variable is not set or empty")
        return value

    def _from_keyring(self, entry: str) -> str:
        service, _, name = entry.partition("/")
        if not service or not name:
            raise SecretError("secret reference 'keyring:' takes SERVICE/NAME")
        keyring = import_keyring()
        try:
            value: str | None = keyring.get_password(service, name)
        except Exception as e:  # backends raise their own errors besides KeyringError
            # Only the type: the message of a backend is not under our control.
            raise SecretError(
                f"secret reference 'keyring:{entry}': cannot read the keyring ({type(e).__name__})"
            ) from None
        if value is None:
            raise SecretError(f"secret reference 'keyring:{entry}': not found in the keyring")
        if not value.strip():
            raise SecretError(f"secret reference 'keyring:{entry}': empty")
        return value

    def _from_file(self, raw_path: str) -> str:
        if not raw_path:
            raise SecretError("secret reference 'file:' names no path")
        path = Path(raw_path).expanduser()
        try:
            # O_NONBLOCK: a FIFO in place of the file must not hang the caller.
            fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOCTTY | os.O_NONBLOCK)
        except OSError as e:
            raise SecretError(f"secret file {path}: cannot open ({e.strerror})") from None
        try:
            # Checked on the open descriptor, so the file cannot be swapped between check and read.
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise SecretError(f"secret file {path}: not a regular file")
            if st.st_uid != os.geteuid():
                raise SecretError(f"secret file {path}: not owned by the current user")
            mode = stat.S_IMODE(st.st_mode)
            if mode & 0o077:
                raise SecretError(
                    f"secret file {path}: mode {mode:04o} is too open; run 'chmod 600 {path}'"
                )
            data = os.read(fd, _MAX_FILE_BYTES + 1)
        finally:
            os.close(fd)
        if len(data) > _MAX_FILE_BYTES:
            raise SecretError(f"secret file {path}: larger than {_MAX_FILE_BYTES} bytes")
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise SecretError(f"secret file {path}: not UTF-8 text") from None
        value = text.removesuffix("\n").removesuffix("\r")
        if not value.strip():
            raise SecretError(f"secret file {path}: empty")
        return value
