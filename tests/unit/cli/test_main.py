from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from torca.cli.main import ExitCode, app, command_modules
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

# Commands that must always exist; new commands are found by discovery and need no edit here.
GROUPS = ["bridge", "worker", "ticket", "pause", "resume", "status", "intake", "dev", "config"]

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
    commands = set(command.commands)  # type: ignore[attr-defined]  # a group
    assert set(GROUPS) <= commands
    assert commands == set(command_modules())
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


def test_verbose_and_quiet_conflict() -> None:
    assert CliRunner().invoke(app, ["--verbose", "-q", "status"]).exit_code == 2


def test_module_sharing_an_app_is_not_a_second_command(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    from torca.cli import ticket

    shared = types.ModuleType("torca.cli.zz_shared")
    shared.app = ticket.app  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "torca.cli.zz_shared", shared)
    real = __import__("pkgutil").iter_modules

    def with_shared(path: object) -> list[object]:
        extra = types.SimpleNamespace(name="zz_shared")
        return [*real(path), extra]

    monkeypatch.setattr("torca.cli.main.pkgutil.iter_modules", with_shared)
    found = command_modules()
    assert "zz-shared" not in found
    assert found["ticket"] is ticket
