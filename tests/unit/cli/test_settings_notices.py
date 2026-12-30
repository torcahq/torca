"""Old names and removed parts of the settings are told by ``config validate``, ``config
migrate``, ``doctor`` and the start of a service, and by no other command."""

import json
import logging
import threading
from pathlib import Path

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca.cli import worker
from torca.cli.main import app
from torca.control import pauses

OLD_NAME = "is the old name of [repos.<name>]"
REMOVED = "no longer part of torca (it moved to torca-merger)"
NOTICES = (OLD_NAME, REMOVED)


@pytest.fixture(autouse=True)
def old_settings(config_folder: Path) -> Path:
    path = config_folder / "torca.toml"
    path.write_text(
        '[merger]\n[publishers.gh]\ntype = "github"\ntoken = "env:TORCA_FAKE_TOKEN"\n'
        '[projects.x]\nrepo = "https://example.org/example-org/x.git"\npublisher = "gh"\n',
        encoding="utf-8",
    )
    return path


def run(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


@pytest.mark.parametrize("args", [["status"], ["ticket", "list"]], ids=" ".join)
@pytest.mark.parametrize("flags", [[], ["--json"]], ids=["text", "json"])
def test_other_commands_say_nothing(
    args: list[str],
    flags: list[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefect = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    result = run(*flags, *args)
    assert result.exit_code == 0, result.output
    for notice in NOTICES:
        assert notice not in result.output + caplog.text
    if flags:
        json.loads(result.stdout)


@pytest.mark.parametrize("args", [["config", "validate"], ["doctor"]], ids=" ".join)
def test_validate_and_doctor_say_each_once(
    args: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    said = run(*args).output + caplog.text
    for notice in NOTICES:
        assert said.count(notice) == 1, said


def test_migrate_says_them_and_after_a_write_what_is_left() -> None:
    preview = run("--json", "config", "migrate")
    assert preview.exit_code == 0, preview.output
    json.loads(preview.stdout)
    for notice in NOTICES:
        assert preview.stderr.count(notice) == 1
    written = run("config", "migrate", "--write")
    assert OLD_NAME not in written.stderr
    assert written.stderr.count(REMOVED) == 1


def test_a_worker_logs_each_once_at_its_start(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    class Keeper:
        def run(self, stop: threading.Event) -> None:
            pass

    monkeypatch.setattr(worker, "build_watchkeeper", lambda *_: Keeper())
    monkeypatch.setattr("signal.signal", lambda *_: None)
    with caplog.at_level(logging.WARNING):
        assert run("worker", "run").exit_code == 0
    for notice in NOTICES:
        assert caplog.text.count(notice) == 1
