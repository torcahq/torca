"""``-h``, ``-v``, ``-V`` and ``torca version``; no help text with a gap in it."""

import logging
from collections.abc import Iterator
from typing import Any

import pytest
import typer
from rich.text import Text
from typer.testing import CliRunner

from torca import __version__
from torca.cli.main import app

VERSION_ARGS = (["-v"], ["-V"], ["--version"], ["version"])


def _tree(command: Any, path: list[str]) -> Iterator[tuple[list[str], Any]]:
    yield path, command
    for name, below in getattr(command, "commands", {}).items():
        yield from _tree(below, [*path, name])


COMMANDS = list(_tree(typer.main.get_command(app), []))


def _ids(value: object) -> str | None:
    return (" ".join(value) or "torca") if isinstance(value, list) else ""


@pytest.mark.parametrize(("path", "command"), COMMANDS, ids=_ids)
def test_h_is_help(path: list[str], command: Any) -> None:
    short, long = (CliRunner().invoke(app, [*path, flag]) for flag in ("-h", "--help"))
    assert (short.exit_code, long.exit_code) == (0, 0), short.output
    assert short.output == long.output


@pytest.mark.parametrize(("path", "command"), COMMANDS, ids=_ids)
def test_no_help_text_is_eaten_by_the_markup(path: list[str], command: Any) -> None:
    params = [p for p in command.params if not getattr(p, "hidden", False)]
    texts = [command.help, command.short_help, *(getattr(p, "help", None) for p in params)]
    for text in filter(None, texts):
        assert Text.from_markup(text, emoji=False).plain == text.replace("\\[", "["), text


@pytest.mark.parametrize(("path", "command"), COMMANDS, ids=_ids)
def test_everything_shown_is_explained(path: list[str], command: Any) -> None:
    """The commands page of the web site is made from these texts."""
    shown = [p for p in command.params if not getattr(p, "hidden", False)]
    assert command.help or not path
    assert [p.name for p in shown if not getattr(p, "help", None)] == []


@pytest.mark.parametrize("args", VERSION_ARGS, ids=_ids)
def test_version(args: list[str]) -> None:
    result = CliRunner().invoke(app, args)
    assert (result.exit_code, result.output) == (0, f"torca {__version__}\n")


@pytest.mark.parametrize("flags", [["-v"], ["-vv"], ["-qv"], ["--json", "-v"]], ids=_ids)
def test_v_before_a_command_is_refused(flags: list[str]) -> None:
    """The old "log more": an old unit file must fail, not start nothing with exit code 0."""
    result = CliRunner().invoke(app, [*flags, "worker", "run"])
    assert result.exit_code == 2
    # GitHub Actions gets coloured output, with codes inside the words.
    assert "--verbose worker" in Text.from_ansi(result.output).plain


def test_h_reaches_an_older_bridge_as_help(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[list[str]] = []

    def record(_host: str, args: list[str], _stdin: object) -> int:
        sent.append(args)
        return 0

    monkeypatch.setenv("TORCA_BRIDGE", "ssh://nobody.invalid")
    monkeypatch.setattr("torca.cli.remote.run", record)
    for args in (["status", "-h"], ["ticket", "add", "--", "-h"]):
        monkeypatch.setattr("sys.argv", ["torca", *args])
        assert CliRunner().invoke(app, args).exit_code == 0
    assert sent == [["status", "--help"], ["ticket", "add", "--", "-h"]]


@pytest.mark.parametrize("args", [["-h"], ["--help"], *VERSION_ARGS], ids=_ids)
def test_answered_here_with_a_bridge_set(args: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    def no_ssh(*_: object) -> int:
        raise AssertionError("went to the Bridge")

    monkeypatch.setenv("TORCA_BRIDGE", "ssh://nobody.invalid")
    monkeypatch.setattr("torca.cli.remote.run", no_ssh)
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("flags", "level"),
    [
        ([], logging.WARNING),
        (["--verbose"], logging.INFO),
        (["--verbose", "--verbose"], logging.DEBUG),
    ],
)
def test_verbose_raises_the_log_level(flags: list[str], level: int) -> None:
    logger = logging.getLogger("torca")
    before = logger.level
    try:
        assert CliRunner().invoke(app, [*flags, "config", "show"]).exit_code == 0
        assert logger.level == level
    finally:
        logger.setLevel(before)
