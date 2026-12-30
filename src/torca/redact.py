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
from collections.abc import Iterator, Mapping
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
    # The same tokens glued to the text before them (`...42ghp_…`): the prefixes are distinctive
    # enough to be looked for after any character, but only with a body of the real length (36
    # characters, or 22 + `_` + 59 for a fine-grained token) that ends there, so that an identifier
    # or a base64url run (`-`, `_`) that merely contains `ghp_` is kept.
    r"github_pat_[A-Za-z0-9]{22}_[A-Za-z0-9]{59}(?![A-Za-z0-9_-])",
    r"gh[pousr]_[A-Za-z0-9]{36}(?![A-Za-z0-9_-])",
    # Anthropic API keys and OAuth tokens.
    r"(?<![A-Za-z0-9_-])sk-ant-[A-Za-z0-9_-]{10,}",
    # Other `sk-` API keys (OpenAI style, including `sk-proj-…`).
    r"(?<![A-Za-z0-9_-])sk-[A-Za-z0-9_-]{20,}",
    # AWS access key id.
    r"\bAKIA[0-9A-Z]{16}\b",
    # torca Cloud connection tokens, torca host and agent tokens and torca keys (`torca_c_…`,
    # `torca_h_…`, `torca_a_…`, `torca_dk_…`).
    r"(?<![A-Za-z0-9_-])torca_(?:c|h|a|dk)_[A-Za-z0-9_-]{16,}",
    # JSON Web Tokens (seen in recorded agent output).
    r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+",
    # PEM private keys: the whole block when its END line is there, else the header and the
    # base64 / header lines after it (a block that was cut off).
    r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----"
    r"(?:[\s\S]{0,16384}?-----END (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----"
    # The unclosed body may be as long as the END-line alternative: a full RSA key is a few KiB.
    r"|[A-Za-z0-9+/=\s:,._-]{0,16384})",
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
# What every `_URL_PASSWORD` match contains: its part from `://` on, the user, `:`, the password
# and the `@` (no white space or `/` in between). Text without it cannot match `_URL_PASSWORD`, so
# it is redacted with a pattern that leaves that alternative out: the alternative costs time
# quadratic in the length of a run such as `a.a.a…` or `a-a-a…` (each word start scans to the end
# of the run for a `://`), and an alternative that cannot match changes no result. Text with it
# is scanned with that pattern too, and the `_URL_PASSWORD` matches are found apart, from each
# `_URL_CANDIDATE` back over the scheme before it (see `Redactor._finditer`). The scheme is not
# bounded and nothing looks behind, so a scheme glued to anything (`1.http://u:p@h`) is still
# found. The search itself is linear: neither class takes `/`, so no character is scanned from
# more than one `://`.
_URL_CANDIDATE = re.compile(r"://[^\s/:@]*:[^\s/@]+@")
_URL_ONLY = re.compile(_URL_PASSWORD)
_SCHEME_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+.-")
# Where a `_URL_PASSWORD` match may begin (its scheme's first character).
_SCHEME_START = re.compile(r"\b[A-Za-z]")
# A registered value may be broken by a line break anywhere (wrapped terminal output, a tail cut
# into lines).
_LINE_BREAK = r"(?:\r?\n)?"

_BEARER_OPEN = re.compile(r"\b[Bb]earer\s*$")
# How far back open_start looks for a `Bearer` and the white space after it, and for the header of
# an unclosed PEM key (whose body the pattern matches up to 16384 characters).
_TAIL = 4096
OPEN_MIN_PREFIX = 3
"""The complete lines are held from where they end with the first characters of a registered value
(line breaks ignored), as the rest may follow. A prefix shorter than this counts only after a token
boundary (the start of a line or a character other than ``[A-Za-z0-9_-]``), so that not every line
that ends in a common letter is held (the connection token begins with ``t``)."""
_WORD = re.compile(r"[A-Za-z0-9_-]")
_PEM_WINDOW = 16384 + 256
_PEM_BEGIN = re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----")
_PEM_END = re.compile(r"-----END (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----")

_MAX_PENDING = 1 << 20
_CONTEXT = 16


def _value_pattern(value: str) -> str:
    return _LINE_BREAK.join(re.escape(c) for c in value)


class Redactor:
    """Replaces registered secret values and common token shapes in text. Thread-safe."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: set[str] = set()
        # The full pattern and the same without `_URL_PASSWORD` (see `_URL_CANDIDATE`), built
        # together and dropped together.
        self._pattern: re.Pattern[str] | None = None
        self._no_url: re.Pattern[str] | None = None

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
                self._pattern = self._no_url = None
        return True

    def values(self) -> list[str]:
        """The registered values (to hand to a child process that must redact them too)."""
        with self._lock:
            return sorted(self._values)

    def clear(self) -> None:
        """Forget every registered value (the token shapes stay). Meant for tests."""
        with self._lock:
            self._values.clear()
            self._pattern = self._no_url = None

    @property
    def pattern(self) -> re.Pattern[str]:
        """The compiled pattern for the values registered so far and the token shapes.

        One object until the registered values change (its identity is a cache key)."""
        return self._patterns()[0]

    def _patterns(self) -> tuple[re.Pattern[str], re.Pattern[str]]:
        """The full pattern, and the same without the `_URL_PASSWORD` alternative."""
        with self._lock:
            if self._pattern is None or self._no_url is None:
                # Longest first, so that a value that contains another one is replaced as a whole.
                values = sorted(self._values, key=lambda v: (-len(v), v))
                parts = [_value_pattern(v) for v in values] + list(_SHAPES) + [_BEARER]
                self._no_url = re.compile("|".join(f"(?:{p})" for p in parts))
                self._pattern = re.compile("|".join(f"(?:{p})" for p in [*parts, _URL_PASSWORD]))
            return self._pattern, self._no_url

    def _finditer(self, text: str, pos: int = 0) -> Iterator[re.Match[str]]:
        """The matches of :attr:`pattern` in ``text`` from ``pos``, as ``finditer`` gives them, but
        in time linear in long runs of dots and dashes.

        Without a `_URL_CANDIDATE` in ``text`` that is the pattern without `_URL_PASSWORD` (an
        alternative that cannot match changes nothing). With one, two scans are merged: that
        pattern, and the `_URL_PASSWORD` matches, each found from a `_URL_CANDIDATE` at its
        `://` back over the run of scheme characters before it to the leftmost word start. As
        the scheme cannot hold a `:`, that run belongs to this `://` only. The match that begins
        first is taken; on a tie the other one, as `_URL_PASSWORD` is the last alternative.
        """
        no_url = self._patterns()[1]
        if _URL_CANDIDATE.search(text, pos) is None:
            yield from no_url.finditer(text, pos)
            return
        cands = _URL_CANDIDATE.finditer(text, pos)
        cand = next(cands, None)
        run = -1  # where the run of scheme characters before `cand` begins; -1: not known yet
        other: re.Match[str] | None = None
        other_done = False
        url: re.Match[str] | None = None
        while True:
            # A match found earlier is still the first one from `pos` if it begins there or later
            # (a match does not depend on where the search began), so each is searched for once.
            if not other_done and (other is None or other.start() < pos):
                other = no_url.search(text, pos)
                other_done = other is None
            if url is not None and url.start() < pos:
                url = None
            while url is None and cand is not None:
                c = cand.start()
                if c > pos:
                    if run < 0:
                        run = c
                        while run > 0 and text[run - 1] in _SCHEME_CHARS:
                            run -= 1
                    start = _SCHEME_START.search(text, max(pos, run), c)
                    if start is not None:
                        url = _URL_ONLY.match(text, start.start())
                if url is None:
                    cand = next(cands, None)
                    run = -1
            if url is not None and (other is None or url.start() < other.start()):
                m, url = url, None
            elif other is not None:
                m, other = other, None
            else:
                return
            yield m
            pos = m.end()

    def redact(self, text: str) -> str:
        """Return ``text`` with every registered value and token shape replaced by :data:`REDACTED`.

        A registered value is found even when line breaks were inserted into it.
        """
        if not text:
            return text
        out: list[str] = []
        pos = 0
        for m in self._finditer(text):
            out.append(text[pos : m.start()])
            out.append(_replacement(m))
            pos = m.end()
        if not out:
            return text
        out.append(text[pos:])
        return "".join(out)

    def context_len(self) -> int:
        """How many raw characters already emitted a stream keeps as context: enough for the first
        part of the longest registered value, even with a line break between each character."""
        with self._lock:
            longest = max((len(v) for v in self._values), default=0)
        return max(_CONTEXT, 3 * longest)

    def open_start(self, text: str, end: int) -> int:
        """Where a secret that later text could complete may begin in the complete lines
        ``text[:end]`` (``end`` follows a line break); ``end`` if nowhere.

        That is the start of the line on which ``text[:end]``, line breaks ignored, ends with a
        proper prefix of a registered value (see :data:`OPEN_MIN_PREFIX`); the start of the line
        of a ``Bearer`` that only white space follows (the token comes after the blank lines); or
        the start of a PEM key header whose END line is not there yet.
        """
        hold = end
        tail = text[max(0, end - _TAIL) : end]
        stripped = tail.rstrip()
        if _BEARER_OPEN.search(stripped):
            hold = text.rfind("\n", 0, end - len(tail) + len(stripped)) + 1
        begins = list(_PEM_BEGIN.finditer(text, max(0, end - _PEM_WINDOW), end))
        if begins and not _PEM_END.search(text, begins[-1].end(), end):
            hold = min(hold, text.rfind("\n", 0, begins[-1].start()) + 1)
        with self._lock:
            values = list(self._values)
        for value in values:
            lo = max(0, end - 3 * len(value))
            chars: list[str] = []
            where: list[int] = []
            i = lo
            while i < end:
                c = text[i]
                if not (c == "\n" or (c == "\r" and text[i + 1 : i + 2] == "\n")):
                    chars.append(c)
                    where.append(i)
                i += 1
            joined = "".join(chars)
            for k in range(len(value) - 1, 0, -1):  # longest first: it starts earliest
                if joined.endswith(value[:k]):
                    p = where[len(joined) - k]
                    before = text[p - 1] if p > 0 else "\n"
                    if k < OPEN_MIN_PREFIX and before not in "\r\n" and _WORD.match(before):
                        continue
                    hold = min(hold, text.rfind("\n", 0, p) + 1)
                    break
        return hold

    def redact_prefix(
        self,
        text: str,
        end: int,
        start: int = 0,
        *,
        hold_touching: bool = False,
        from_context: bool = False,
        scan_from: int = 0,
    ) -> tuple[str, int]:
        """Redact ``text[start:n]`` for the largest ``n <= end`` that no match crosses.

        Returns the redacted text and ``n``. ``text[:start]`` is only context for look-behinds.
        Used by :class:`StreamRedactor` to emit only text that later input can no longer change.
        With ``hold_touching`` a match that ends exactly at ``end`` is held too: it may go on
        (a PEM key whose next line is not read yet). With ``from_context`` a match that begins in
        the context and goes on after ``start`` (a value whose first part was already emitted) is
        replaced too: its part after ``start`` becomes :data:`REDACTED`. Such a match may begin no
        earlier than ``scan_from``: where a scan of the whole text would look for the next match
        (see :meth:`_scan_prefix`).
        """
        out, used, _ = self._scan_prefix(
            text,
            end,
            start,
            hold_touching=hold_touching,
            from_context=from_context,
            scan_from=scan_from,
        )
        return out, used

    def _scan_prefix(
        self,
        text: str,
        end: int,
        start: int,
        *,
        hold_touching: bool,
        from_context: bool,
        scan_from: int,
    ) -> tuple[str, int, int]:
        """:meth:`redact_prefix`, and also where the last match it saw ends (``scan_from`` if it
        saw none): a scan of the whole text looks for the next match from there, as a match never
        begins inside the one before it."""
        out: list[str] = []
        pos = start
        last = scan_from if from_context else start
        for m in self._finditer(text, last):
            if m.end() <= start:
                last = m.end()
                continue
            if m.start() >= end:
                break
            if m.end() > end or (hold_touching and m.end() >= end):
                end = max(m.start(), start)
                break
            last = m.end()
            if m.start() < start:
                keep = m.end("bearer") if _bearer(m) else _url_pre_end(m)
                out.append(
                    f"{text[start:keep] if keep > start else ''}{_block(m, max(start, keep))}"
                )
                pos = m.end()
                continue
            out.append(text[pos : m.start()])
            out.append(_replacement(m))
            pos = m.end()
        out.append(text[pos:end])
        return "".join(out), max(end, start), min(last, max(end, start))


def _bearer(m: re.Match[str]) -> str | None:
    """The kept `Bearer ` of a `_BEARER` match; None for other matches, also from the
    `_URL_PASSWORD` pattern alone."""
    return m.group("bearer") if "bearer" in m.re.groupindex else None


def _url_pre(m: re.Match[str]) -> str | None:
    """The kept `scheme://user:` of a `_URL_PASSWORD` match; None for other matches, also from the
    pattern without that alternative."""
    return m.group("urlpre") if "urlpre" in m.re.groupindex else None


def _url_pre_end(m: re.Match[str]) -> int:
    return m.end("urlpre") if "urlpre" in m.re.groupindex else -1


def _replacement(m: re.Match[str]) -> str:
    keep = _bearer(m) or _url_pre(m)
    return f"{keep}{REDACTED}" if keep else _block(m, m.start())


def _block(m: re.Match[str], after: int) -> str:
    """:data:`REDACTED` for the part of the match from ``after``, with a line break for each line
    break in that part. A value broken over lines then leaves the same number of lines whether it
    was seen whole or in pieces, so a log's line count does not change. A PEM block is replaced
    whole, without breaks."""
    if m.group(0).startswith("-----BEGIN"):
        return REDACTED
    return REDACTED + "\n" * m.string.count("\n", after, m.end())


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
        # Where in the context a match may begin: after the last match (a scan of the whole text
        # never starts one inside the one before), and never at the first character of a context
        # that was cut from longer text, whose look-behinds and `\b` would see a false start.
        self._scan = 0

    def _emit(self, end: int, *, hold_touching: bool = False) -> str:
        """Redact the pending text up to ``end`` (an index into context + pending) as far as no
        match crosses it, and keep what is left pending."""
        buf = self._context + self._pending
        start = len(self._context)
        out, used, last = self._redactor._scan_prefix(
            buf, end, start, hold_touching=hold_touching, from_context=True, scan_from=self._scan
        )
        cut = max(0, used - self._redactor.context_len())
        if cut > 0:
            cut -= 1  # one character more, only for the look-behinds of a match after it
        self._context = buf[cut:used]
        self._scan = max(last - cut, 1 if cut > 0 or self._scan > 0 else 0)
        self._pending = buf[used:]
        return out

    def feed(self, text: str) -> str:
        """Add ``text``; return the redacted text that is now final (possibly empty)."""
        self._pending += text
        if len(self._pending) <= 2 * self._hold:
            return ""
        out = self._emit(len(self._context) + len(self._pending) - self._hold)
        if len(self._pending) > _MAX_PENDING:
            # One match keeps growing (a huge token-like run): emit it rather than buffer it all.
            out += self.flush()
        return out

    def release_lines(self) -> str:
        """Return the redacted text of every complete line now pending, without waiting for more.

        For a stream that has been read to its current end (a running log). Held back, as in
        :meth:`feed`, is what later text could still change: an unfinished line; a match that
        reaches the end of the lines (the PEM key whose END line is not read yet); and the lines
        from where they end with the first part of a secret, line breaks ignored (see
        :meth:`Redactor.open_start`).
        """
        buf = self._context + self._pending
        start = len(self._context)
        end = buf.rfind("\n") + 1
        if end <= start:
            return ""
        return self._emit(max(start, self._redactor.open_start(buf, end)), hold_touching=True)

    def flush(self) -> str:
        """Return the rest, redacted. Call once at the end of the stream."""
        out = self._emit(len(self._context) + len(self._pending))
        self._pending = self._context = ""
        self._scan = 0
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
