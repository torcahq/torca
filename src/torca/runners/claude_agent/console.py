"""``logs/console.log``: what the agent said and did, capped and redacted (ticket 2632).

Only torca's own phases were logged; what the agent did was lost once Claude's transcript was
deleted. :class:`ConsoleLog` writes one line per piece of the session, each starting with a tag:

* ``[agent]`` text the agent wrote;
* ``[tool N]`` a tool call and its input (JSON); ``N`` counts calls in the order they were made, and
  the result of a call is matched by its id, so parallel calls and results out of order stay
  together;
* ``[out N]`` / ``[err N]`` the result of call ``N`` (``err`` when the tool reported an error);
* ``[stopped]`` torca stopped a background command that still ran after the final result
  (:data:`~torca.runners.claude_agent.child.RESULT_QUIET_S`); one line, at most :data:`NOTE_MAX`
  bytes;
* ``[cut] <n> bytes of <what> not kept`` text was removed here, by one of the caps below. The
  line has no ``[out N]`` tag, so it cannot be mistaken for output.

Thinking blocks and images are not written. Every physical line carries its tag, so output that
looks like a tag cannot forge one. Terminal escape sequences (colours, cursor moves) are removed
whole, before the other control characters are replaced and before redaction, so a secret split by
a colour code is still found.

Caps (:data:`TEXT_MAX`, :data:`OUTPUT_HEAD` / :data:`OUTPUT_TAIL`, :data:`LINE_MAX`,
:data:`RUN_MAX`): 8 KiB per tool input or message (the start is kept); 8 KiB per output (the first
and the last 4 KiB); 2 KiB per line (a longer one continues on the next line); 2 MiB of text per
run, after which only the tag lines are written (and, as a last resort, nothing at all past
:data:`FILE_HARD_MAX`).

The full text is redacted **before** it is cut or split, so a secret that straddles a cut or a line
split is still found. The child's redactor holds every secret the job process resolved (the runner
passes them in ``ChildOptions.redact_values``); the job process redacts the finished file once more
(:func:`torca.core.job.redact_console`).

Redaction finds registered values and known token shapes only. A secret with no known shape (a
database password, a ``.env`` value that torca did not resolve) can still get through: see
``docs/security.md``.

Writing the log never fails the session: the first error (a full disk, say) stops the log for the
rest of the run, closes the file and is kept in :attr:`ConsoleLog.error`.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import IO, Any

from torca.redact import Redactor, get_redactor

log = logging.getLogger(__name__)

__all__ = [
    "CONSOLE_FILE",
    "CUT",
    "FILE_HARD_MAX",
    "LINE_MAX",
    "NOTE_MAX",
    "OUTPUT_HEAD",
    "OUTPUT_TAIL",
    "RUN_MAX",
    "TEXT_MAX",
    "ConsoleLog",
]

CONSOLE_FILE = "console.log"
CUT = "[cut]"
TEXT_MAX = 8 * 1024
OUTPUT_HEAD = 4 * 1024
OUTPUT_TAIL = 4 * 1024
LINE_MAX = 2 * 1024
NOTE_MAX = 300
RUN_MAX = 2 * 1024 * 1024
FILE_HARD_MAX = RUN_MAX + 512 * 1024
"""Tag lines are never cut by :data:`RUN_MAX`, so something must bound them too."""

_ANSI = re.compile(
    r"\x1b\][^\x07\x1b\r\n]*(?:\x07|\x1b\\)"  # OSC (window title, hyperlinks), to BEL or ST
    r"|[\x1b\x9b][\[]?[0-?]*[ -/]*[@-~]"  # CSI (colours, cursor moves) and two-byte escapes
)
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def strip_ansi(text: str) -> str:
    """``text`` without terminal escape sequences, and without any escape character.

    Removing a sequence can join the text around it into a new one, so the escape characters that
    are left go too: the result holds nothing that a second call would remove. An OSC that does
    not end on its own line loses only its first two characters, never the text after it.
    """
    if "\x1b" not in text and "\x9b" not in text:
        return text
    return _ANSI.sub("", text).replace("\x1b", "").replace("\x9b", "")


def _size(text: str) -> int:
    return len(text.encode("utf-8", "replace"))


def _head(text: str, limit: int) -> str:
    return text.encode("utf-8", "replace")[:limit].decode("utf-8", "ignore")


def _tail(text: str, limit: int) -> str:
    return text.encode("utf-8", "replace")[-limit:].decode("utf-8", "ignore")


class ConsoleLog:
    """Appends the session to ``<log_dir>/console.log``. ``seen`` and ``kept`` count bytes."""

    def __init__(self, log_dir: Path, redactor: Redactor | None = None) -> None:
        self._redactor = redactor or get_redactor()
        self._f: IO[str] | None = None
        self.error: str | None = None
        """Why the log stopped early (the first write error), or None."""
        try:
            fd = os.open(
                log_dir / CONSOLE_FILE,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC | os.O_NOFOLLOW,
                0o600,
            )
            self._f = os.fdopen(fd, "w", encoding="utf-8")
        except Exception as exc:  # logging must never fail the session
            self._fail(exc)
        self._numbers: dict[str, int] = {}
        self._body = 0
        self._file = 0
        self._over = False
        self.seen = 0
        """UTF-8 bytes of agent text, tool inputs and outputs seen, before any cap."""
        self.kept = 0
        """Bytes written to the file (tags included)."""

    # ------------------------------------------------------------------------------- entries

    @property
    def disabled(self) -> bool:
        """True once the log has stopped (it could not be opened or written)."""
        return self._f is None

    def agent_text(self, text: str) -> None:
        if self._f is None:
            return
        try:
            self._entry("[agent]", text, mode="head", what="agent text")
        except Exception as exc:  # logging must never fail the session
            self._fail(exc)

    def tool_use(self, tool_id: str, name: str, tool_input: object) -> None:
        if self._f is None:
            return
        try:
            n = self._number(tool_id)
            # Redact the strings inside the input first: JSON escapes `"`, `\` and control
            # characters, after which a registered value no longer matches.
            safe = _redact_leaves(tool_input, self._redactor)
            try:
                text = json.dumps(safe, ensure_ascii=False, default=repr)
            except (TypeError, ValueError):
                text = repr(safe)
            self._entry(
                f"[tool {n}] {_CONTROL.sub('?', strip_ansi(str(name)))[:80]}",
                text,
                mode="head",
                what=f"input of tool {n}",
            )
        except Exception as exc:  # logging must never fail the session
            self._fail(exc)

    def tool_result(self, tool_id: str, content: object, *, is_error: bool) -> None:
        if self._f is None:
            return
        try:
            n = self._number(tool_id)
            tag = f"[{'err' if is_error else 'out'} {n}]"
            self._entry(tag, _result_text(content), mode="output", what=f"output {n}")
        except Exception as exc:  # logging must never fail the session
            self._fail(exc)

    def stopped(self, text: str) -> None:
        """One ``[stopped]`` line: redacted, then made one line and cut to :data:`NOTE_MAX`."""
        if self._f is None:
            return
        try:
            line = " ".join(_CONTROL.sub(" ", self._redactor.redact(strip_ansi(text))).split())
            if _size(line) > NOTE_MAX:
                line = _head(line, NOTE_MAX - 3) + "…"
            self._write(f"[stopped] {line}\n", body=False)
        except Exception as exc:  # logging must never fail the session
            self._fail(exc)

    def close(self) -> None:
        f, self._f = self._f, None
        if f is not None:
            try:
                f.close()
            except Exception as exc:  # logging must never fail the session
                self._fail(exc)

    # ------------------------------------------------------------------------------ internals

    def _fail(self, exc: BaseException) -> None:
        """Stop the log for the rest of the run; keep the first error."""
        if self.error is None:
            self.error = self._redactor.redact(f"{type(exc).__name__}: {exc}")[:500]
            log.warning("console log stopped: %s", self.error)
        f, self._f = self._f, None
        if f is not None:
            with contextlib.suppress(Exception):
                f.close()

    def _number(self, tool_id: str) -> int:
        if tool_id not in self._numbers:
            self._numbers[tool_id] = len(self._numbers) + 1
        return self._numbers[tool_id]

    def _entry(self, tag: str, text: str, *, mode: str, what: str) -> None:
        self.seen += _size(text)
        if not text.strip():
            self._write(f"{tag}\n", body=False)
            return
        # Escape sequences go first (a colour code inside a secret hides it from the redactor),
        # then redact everything: a cut or a split must not leave half of a secret in view.
        text = self._redactor.redact(strip_ansi(text))
        if self._body >= RUN_MAX:
            if not self._over:
                self._over = True
                self._write(f"{CUT} run limit reached: only headers from here\n", body=False)
            self._write(f"{tag}\n", body=False)
            return
        lines: list[str] = []
        if mode == "output" and _size(text) > OUTPUT_HEAD + OUTPUT_TAIL:
            head, tail = _head(text, OUTPUT_HEAD), _tail(text, OUTPUT_TAIL)
            cut = _size(text) - _size(head) - _size(tail)
            lines += _lines(head)
            at = len(lines)
            lines += _lines(tail)
        elif mode == "head" and _size(text) > TEXT_MAX:
            head = _head(text, TEXT_MAX)
            cut = _size(text) - _size(head)
            lines += _lines(head)
            at = len(lines)
        else:
            lines += _lines(text)
            cut, at = 0, len(lines)
        out = []
        for i, line in enumerate(lines or [""]):
            if cut and i == at:
                out.append(f"{CUT} {cut} bytes of {what} not kept\n")
            out.append(f"{tag} {line}\n" if line else f"{tag}\n")
        if cut and at >= len(lines):
            out.append(f"{CUT} {cut} bytes of {what} not kept\n")
        self._write("".join(out), body=True)

    def _write(self, data: str, *, body: bool) -> None:
        size = _size(data)
        if self._f is None or self._file + size > FILE_HARD_MAX:
            return
        if body:
            self._body += size
        self._file += size
        self._f.write(data)
        self._f.flush()
        self.kept += size


def _lines(text: str) -> list[str]:
    """Split ``text`` into lines of at most :data:`LINE_MAX` bytes, without control characters.

    ``text`` is redacted already, so characters are only replaced here, never removed: removing
    one could join the two halves of a secret.
    """
    out: list[str] = []
    for raw in text.splitlines():
        line = _CONTROL.sub("?", raw)
        while _size(line) > LINE_MAX:
            piece = _head(line, LINE_MAX)
            if not piece:  # cannot happen: LINE_MAX is larger than one character
                break
            out.append(piece)
            line = line[len(piece) :]
        out.append(line)
    return out


def _redact_leaves(value: object, r: Redactor) -> object:
    """``value`` with every string inside dicts, lists and tuples (keys too) redacted."""
    if isinstance(value, str):
        return r.redact(strip_ansi(value))
    if isinstance(value, Mapping):
        return {
            (r.redact(strip_ansi(k)) if isinstance(k, str) else k): _redact_leaves(v, r)
            for k, v in value.items()
        }
    if isinstance(value, list | tuple):
        return [_redact_leaves(v, r) for v in value]
    return value


def _result_text(content: object) -> str:
    """The text of a tool result; images and other non-text blocks are left out."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list | tuple):
        parts: list[str] = []
        for block in content:
            if isinstance(block, Mapping) and block.get("type") == "text":
                parts.append(str(block.get("text", "")))
            elif isinstance(block, str):
                parts.append(block)
        return "\n".join(parts)
    return ""


def result_blocks(msg: Any) -> list[Any]:  # noqa: ANN401 - an SDK UserMessage
    blocks = msg.content if isinstance(msg.content, list) else []
    return [b for b in blocks if type(b).__name__ == "ToolResultBlock"]
