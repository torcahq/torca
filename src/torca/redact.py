"""Redaction of secrets and common token shapes in text leaving a process (SPEC §10.2, §10.4 S5).

One process-wide :class:`Redactor` (:func:`get_redactor`) collects every secret value that torca
resolves (:mod:`torca.config.secrets` registers them) and replaces them, together with well-known
token shapes, in logs, log tails, events and reports. :class:`StreamRedactor` applies it to a stream
that arrives in chunks, so that a value split across two reads is still found.
"""

from __future__ import annotations

import os
import re
import stat
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pydantic import BaseModel

__all__ = [
    "MIN_SECRET_LEN",
    "OPEN_MIN_PREFIX",
    "REDACTED",
    "Redactor",
    "StreamRedactor",
    "get_redactor",
    "redact",
    "redact_file",
    "redact_model",
]

REDACTED = "[REDACTED]"
"""What a secret value or token is replaced with."""

MIN_SECRET_LEN = 6
"""Registered values shorter than this are ignored: they would blank out ordinary words."""

# Common token shapes. A registered value is always redacted, whatever its shape; these catch tokens
# that torca did not resolve itself (for example one printed by a tool the agent ran).
_SHAPES: tuple[str, ...] = (
    # GitHub fine-grained personal access token.
    r"(?<![A-Za-z0-9_])github_pat_[A-Za-z0-9_]{20,}",
    # GitHub classic, OAuth, user-to-server, server-to-server and refresh tokens.
    r"(?<![A-Za-z0-9_])gh[pousr]_[A-Za-z0-9]{20,}",
    # Anthropic API keys and OAuth tokens.
    r"(?<![A-Za-z0-9_-])sk-ant-[A-Za-z0-9_-]{10,}",
    # Other `sk-` API keys (OpenAI style, including `sk-proj-…`).
    r"(?<![A-Za-z0-9_-])sk-[A-Za-z0-9_-]{20,}",
    # AWS access key id.
    r"\bAKIA[0-9A-Z]{16}\b",
    # torca Cloud connection tokens, torca host tokens and torca keys (`torca_c_…`, `torca_h_…`,
    # `torca_dk_…`).
    r"(?<![A-Za-z0-9_-])torca_(?:c|h|dk)_[A-Za-z0-9_-]{16,}",
    # JSON Web Tokens (seen in recorded agent output).
    r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+",
    # PEM private keys: the whole block when its END line is there, else the header and the
    # base64 / header lines after it (a block that was cut off).
    r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----"
    r"(?:[\s\S]{0,16384}?-----END (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----"
    r"|[A-Za-z0-9+/=\s:,._-]{0,4096})",
    # Slack bot, user, app and refresh tokens, and incoming-webhook URLs.
    r"(?<![A-Za-z0-9_-])xox[abeoprs]-[A-Za-z0-9-]{10,}",
    r"(?<![A-Za-z0-9_-])xapp-\d-[A-Za-z0-9-]{10,}",
    r"https://hooks\.slack\.com/(?:services|workflows|triggers)/[A-Za-z0-9/_-]{10,}",
    # Google API keys, OAuth access tokens and OAuth client secrets.
    r"(?<![A-Za-z0-9_-])AIza[0-9A-Za-z_-]{35}",
    r"(?<![A-Za-z0-9_-])ya29\.[0-9A-Za-z_-]{20,}",
    r"(?<![A-Za-z0-9_-])GOCSPX-[0-9A-Za-z_-]{20,}",
    # Stripe live secret and restricted keys.
    r"(?<![A-Za-z0-9_])[sr]k_live_[A-Za-z0-9]{10,}",
)
# `Bearer <token>`: the word is kept, the token replaced.
_BEARER = r"(?P<bearer>\b[Bb]earer\s+)[A-Za-z0-9._~+/=-]{8,}"
# `scheme://user:password@host`: the scheme, user and `@host` are kept, the password replaced.
_URL_PASSWORD = r"(?P<urlpre>\b[A-Za-z][A-Za-z0-9+.-]*://[^\s/:@]*:)[^\s/@]+(?=@)"  # noqa: S105 - a pattern
# A registered value may be broken by a line break anywhere (wrapped terminal output, a tail cut
# into lines).
_LINE_BREAK = r"(?:\r?\n)?"

_BEARER_OPEN = re.compile(r"\b[Bb]earer\s*$")

OPEN_MIN_PREFIX = 3
"""A last line is held as the first half of a registered value when it ends with at least this many
of its first characters. Shorter ones would hold back every line that ends in a common letter
(the connection token begins with ``t``); the most that can then leave is the first two
characters of a value."""

_MAX_PENDING = 1 << 20
_CONTEXT = 16


def _value_pattern(value: str) -> str:
    return _LINE_BREAK.join(re.escape(c) for c in value)


class Redactor:
    """Replaces registered secret values and common token shapes in text. Thread-safe."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: set[str] = set()
        self._pattern: re.Pattern[str] | None = None

    def register(self, value: str) -> bool:
        """Remember ``value`` so that :meth:`redact` replaces it from now on.

        Returns False (and remembers nothing) for values shorter than :data:`MIN_SECRET_LEN`
        characters after stripping whitespace.
        """
        value = value.strip()
        if len(value) < MIN_SECRET_LEN:
            return False
        with self._lock:
            if value not in self._values:
                self._values.add(value)
                self._pattern = None
        return True

    def values(self) -> list[str]:
        """The registered values (to hand to a child process that must redact them too)."""
        with self._lock:
            return sorted(self._values)

    def clear(self) -> None:
        """Forget every registered value (the token shapes stay). Meant for tests."""
        with self._lock:
            self._values.clear()
            self._pattern = None

    @property
    def pattern(self) -> re.Pattern[str]:
        """The compiled pattern for the values registered so far and the token shapes."""
        with self._lock:
            if self._pattern is None:
                # Longest first, so that a value that contains another one is replaced as a whole.
                values = sorted(self._values, key=lambda v: (-len(v), v))
                parts = (
                    [_value_pattern(v) for v in values] + list(_SHAPES) + [_BEARER, _URL_PASSWORD]
                )
                self._pattern = re.compile("|".join(f"(?:{p})" for p in parts))
            return self._pattern

    def redact(self, text: str) -> str:
        """Return ``text`` with every registered value and token shape replaced by :data:`REDACTED`.

        A registered value is found even when line breaks were inserted into it.
        """
        if not text:
            return text
        return self.pattern.sub(_replacement, text)

    def open_tail(self, line: str) -> bool:
        """True if ``line`` (no line break) could be the first half of a secret that goes on in the
        next line: it ends with a proper prefix of a registered value (a value may be broken by one
        line break), or with ``Bearer`` and white space (the token follows)."""
        line = line.rstrip("\r")
        if _BEARER_OPEN.search(line):
            return True
        with self._lock:
            values = list(self._values)
        return any(
            line.endswith(value[:k]) for value in values for k in range(OPEN_MIN_PREFIX, len(value))
        )

    def redact_prefix(
        self, text: str, end: int, start: int = 0, *, hold_touching: bool = False
    ) -> tuple[str, int]:
        """Redact ``text[start:n]`` for the largest ``n <= end`` that no match crosses.

        Returns the redacted text and ``n``. ``text[:start]`` is only context for look-behinds.
        Used by :class:`StreamRedactor` to emit only text that later input can no longer change.
        With ``hold_touching`` a match that ends exactly at ``end`` is held too: it may go on
        (a PEM key whose next line is not read yet).
        """
        out: list[str] = []
        pos = start
        for m in self.pattern.finditer(text, start):
            if m.start() >= end:
                break
            if m.end() > end or (hold_touching and m.end() >= end):
                end = m.start()
                break
            out.append(text[pos : m.start()])
            out.append(_replacement(m))
            pos = m.end()
        out.append(text[pos:end])
        return "".join(out), max(end, start)


def _replacement(m: re.Match[str]) -> str:
    keep = m.group("bearer") or m.group("urlpre")
    return f"{keep}{REDACTED}" if keep else REDACTED


class StreamRedactor:
    """Redacts a text stream that arrives in pieces.

    The last ``hold`` characters are kept back until more text (or :meth:`flush`) arrives, so that a
    secret split across two pieces is still replaced. Secrets longer than ``hold`` may be missed at
    a piece boundary.
    """

    def __init__(self, redactor: Redactor, *, hold: int = 4096) -> None:
        self._redactor = redactor
        self._hold = hold
        self._pending = ""
        # The last raw characters already emitted, so that look-behinds see what came before.
        self._context = ""

    def feed(self, text: str) -> str:
        """Add ``text``; return the redacted text that is now final (possibly empty)."""
        self._pending += text
        if len(self._pending) <= 2 * self._hold:
            return ""
        buf = self._context + self._pending
        start = len(self._context)
        out, used = self._redactor.redact_prefix(buf, len(buf) - self._hold, start)
        self._context = buf[max(start, used - _CONTEXT) : used]
        self._pending = buf[used:]
        if len(self._pending) > _MAX_PENDING:
            # One match keeps growing (a huge token-like run): emit it rather than buffer it all.
            out += self.flush()
        return out

    def release_lines(self) -> str:
        """Return the redacted text of every complete line now pending, without waiting for more.

        For a stream that has been read to its current end (a running log). Held back, as in
        :meth:`feed`, is what later text could still change: an unfinished line; a match that
        reaches the end of the lines (the PEM key whose END line is not read yet); and a last line
        that ends the first half of a secret (see :meth:`Redactor.open_tail`).
        """
        buf = self._context + self._pending
        start = len(self._context)
        end = buf.rfind("\n") + 1
        if end <= start:
            return ""
        out, used = self._redactor.redact_prefix(buf, end, start, hold_touching=True)
        if used == end:
            last = buf.rfind("\n", start, end - 1) + 1  # start of the last complete line
            last = max(last, start)
            if self._redactor.open_tail(buf[last : end - 1]):
                out, used = self._redactor.redact_prefix(buf, last, start, hold_touching=True)
        self._context = buf[max(start, used - _CONTEXT) : used]
        self._pending = buf[used:]
        return out

    def flush(self) -> str:
        """Return the rest, redacted. Call once at the end of the stream."""
        buf = self._context + self._pending
        out, _ = self._redactor.redact_prefix(buf, len(buf), len(self._context))
        self._pending = self._context = ""
        return out


_DEFAULT = Redactor()


def get_redactor() -> Redactor:
    """The process-wide redactor that every resolved secret is registered with."""
    return _DEFAULT


def redact(text: str) -> str:
    """Redact ``text`` with the process-wide redactor."""
    return _DEFAULT.redact(text)


def redact_file(path: Path, redactor: Redactor | None = None) -> bool:
    """Redact the text file ``path`` in place (atomically, mode 0600); False if it is not there.

    Meant for files written by a child process that did not know every resolved secret. The path
    may be writable by that child, so no symlink is followed: ``path`` must be a regular file owned
    by this user (else :class:`OSError`), and the temporary file is created exclusively.
    """
    r = redactor or _DEFAULT
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    with os.fdopen(fd, "rb") as src:
        st = os.fstat(src.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
            raise OSError(f"{path.name}: not a regular file owned by this user")
        text = src.read().decode("utf-8", errors="replace")
    new = r.redact(text)
    if new != text:
        tmp = path.with_name(path.name + ".tmp")
        tmp.unlink(missing_ok=True)  # a stale file or a planted link; unlink does not follow it
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(new)
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    return True


def redact_model[M: BaseModel](model: M, redactor: Redactor | None = None) -> M:
    """Return a copy of a Pydantic model with every string inside it redacted.

    Strings in nested models, lists, tuples, sets and dict values (and string dict keys) are
    redacted; other values are kept as they are. The model is not validated again.
    """
    r = redactor or _DEFAULT
    update = {}
    for name in type(model).model_fields:
        value = getattr(model, name)
        new = _redact_value(value, r)
        if new is not value:
            update[name] = new
    return model.model_copy(update=update) if update else model.model_copy()


def _redact_value(value: Any, r: Redactor) -> Any:  # noqa: ANN401 - walks arbitrary model contents
    if isinstance(value, str):
        new = r.redact(value)
        return value if new == value else new
    if isinstance(value, BaseModel):
        return redact_model(value, r)
    if isinstance(value, Mapping):
        return {
            (_redact_value(k, r) if isinstance(k, str) else k): _redact_value(v, r)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_redact_value(v, r) for v in value]
    if isinstance(value, tuple):
        return tuple(_redact_value(v, r) for v in value)
    if isinstance(value, set | frozenset):
        return type(value)(_redact_value(v, r) for v in value)
    return value
