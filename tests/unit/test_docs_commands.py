"""Every fenced ``torca`` command line in the README and ``docs/`` names a real command."""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest
from typer.main import get_command
from typer.testing import CliRunner

from torca.cli.main import app

ROOT = Path(__file__).resolve().parents[2]
DOCS = [
    ROOT / "README.md",
    *sorted((ROOT / "docs").rglob("*.md")),
    *sorted((ROOT / "plugins").glob("*/docs/*.md")),
]
_FENCE = re.compile(r"^\s*(```+|~~~+)")
# What may stand before the command: a prompt, ``exec``, or a pipe.
_PREFIX = re.compile(r"^(?:\$\s+|exec\s+|[^|'\"]*\|\s*)?(?=torca(?:\s|$))")
_ROOT_VALUE_OPTIONS = {"--config", "--host-config"}


def fenced_lines(text: str) -> list[str]:
    """The lines inside fenced code blocks, with backslash continuations joined."""
    lines: list[str] = []
    fence = None
    pending = ""
    for line in text.splitlines():
        match = _FENCE.match(line)
        if fence is None:
            if match:
                fence = match[1][:3]
        elif match and match[1].startswith(fence):
            fence, pending = None, ""
        elif line.rstrip().endswith("\\"):
            pending += line.rstrip()[:-1] + " "
        else:
            lines.append((pending + line).strip())
            pending = ""
    return lines


def command_lines(text: str) -> list[str]:
    return [_PREFIX.sub("", line) for line in fenced_lines(text) if _PREFIX.match(line)]


def resolve(line: str) -> list[str]:
    """The command path of ``line``; fails on an unknown sub-command or option."""
    lexer = shlex.shlex(line.replace("<", "").replace(">", ""), posix=True, punctuation_chars="|;&")
    lexer.whitespace_split = True
    words: list[str] = []
    for word in lexer:
        if word in {"|", ";", "&", "&&", "||"}:
            break
        words.append(word)

    command = get_command(app)
    options = {o for p in command.params for o in p.opts}
    path: list[str] = []
    rest = iter(words[1:])
    for word in rest:
        if word.startswith("-") and word != "-":
            name = word.split("=")[0]
            assert name in options | {"-h", "--help"}, f"unknown option {name} in: {line}"
            if name in _ROOT_VALUE_OPTIONS and "=" not in word:
                next(rest, None)
            continue
        subcommands = getattr(command, "commands", {})
        if not subcommands:
            continue  # an argument or an option's value
        assert word in subcommands, f"unknown command {word!r} in: {line}"
        command = subcommands[word]
        path.append(word)
        options = {o for p in command.params for o in (*p.opts, *p.secondary_opts)}
    return path


LINES = [(p.relative_to(ROOT), line) for p in DOCS for line in command_lines(p.read_text("utf-8"))]


def test_the_docs_hold_command_lines() -> None:
    assert {str(path) for path, _ in LINES} >= {"README.md", "docs/operations.md"}


@pytest.mark.parametrize(("path", "line"), LINES, ids=[f"{p}:{c}" for p, c in LINES])
def test_docs_commands(path: Path, line: str) -> None:
    result = CliRunner().invoke(app, [*resolve(line), "--help"])
    assert result.exit_code == 0, f"{path}: {line}\n{result.output}"


@pytest.mark.parametrize("line", ["torca nonsense", "torca worker nonsense", "torca status --no"])
def test_a_wrong_command_is_caught(line: str) -> None:
    with pytest.raises(AssertionError, match="unknown"):
        resolve(line)
