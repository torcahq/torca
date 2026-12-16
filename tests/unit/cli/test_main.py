from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from torca.cli.main import ExitCode, app
from torca.config.load import ConfigError
from torca.control import (
    ChecksFailed,
    ControlError,
    NotFound,
    PartialSuccess,
    PolicyRefused,
    PrefectUnavailable,
)
from torca.control import config as control

GROUPS = ["bridge", "worker", "ticket", "pause", "resume", "status", "intake", "dev", "config"]
STUBS = [name for name in GROUPS if name not in ("bridge", "config", "dev", "ticket", "worker")]

EXCEPTIONS = [
    (ConfigError(Path("torca.toml"), [("", "broken")]), 2),
    (PrefectUnavailable("no server"), 3),
    (ChecksFailed("a check failed"), 4),
    (PolicyRefused("paused"), 5),
    (NotFound("no such item"), 6),
    (PartialSuccess("one host failed"), 7),
    (KeyboardInterrupt(), 130),
]


def test_help_lists_release1_groups() -> None:
    command = typer.main.get_command(app)
    assert sorted(command.commands) == sorted(GROUPS)  # type: ignore[attr-defined]  # a group
    result = CliRunner().invoke(app, ["--help"])
    assert result.exit_code == 0
    for name in GROUPS:
        assert name in result.output


@pytest.mark.parametrize(
    ("error", "code"), EXCEPTIONS, ids=[type(error).__name__ for error, _ in EXCEPTIONS]
)
def test_exit_code_mapping(
    error: BaseException, code: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise error

    monkeypatch.setattr(control, "validate", fail)
    result = CliRunner().invoke(app, ["config", "validate"])
    assert result.exit_code == code
    assert ExitCode(code)
    if isinstance(error, Exception):
        assert "error: " in result.stderr


def test_every_control_error_has_a_row() -> None:
    covered = {type(error) for error, _ in EXCEPTIONS}
    assert set(ControlError.__subclasses__()) <= covered


def test_error_message_is_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    token = "ghp_" + "FAKE" * 9

    def fail(*_: object) -> None:
        raise NotFound(f"nothing called {token}")

    monkeypatch.setattr(control, "validate", fail)
    result = CliRunner().invoke(app, ["config", "validate"])
    assert result.exit_code == 6
    assert token not in result.output


@pytest.mark.parametrize("name", STUBS)
@pytest.mark.parametrize("arguments", [[], ["something", "--flag", "value"]])
def test_stub_exits_1(name: str, arguments: list[str]) -> None:
    result = CliRunner().invoke(app, [name, *arguments])
    assert result.exit_code == 1
    assert f"torca {name}: not implemented yet" in result.stderr


@pytest.mark.parametrize("name", STUBS)
def test_stub_help(name: str) -> None:
    assert CliRunner().invoke(app, [name, "--help"]).exit_code == 0


def test_verbose_and_quiet_conflict() -> None:
    assert CliRunner().invoke(app, ["-v", "-q", "status"]).exit_code == 2
