"""``torca hosts forget``."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.control import pauses
from torca.testing.fake_prefect_io import FakePrefectIO


@pytest.fixture
def prefect(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    fake = FakePrefectIO()
    fake.workers["torca"] = {}
    monkeypatch.setattr(pauses, "connect", lambda config: fake)
    return fake


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["hosts", "forget", *arguments])


def test_forget_refuses_fresh_host(prefect: FakePrefectIO) -> None:
    prefect.set_worker("torca", "host-a", datetime.now(UTC))
    prefect.write_variable("torca_host_host-a", {"schema": "unreadable"})

    refused = run("host-a")
    assert refused.exit_code != 0
    assert "--force" in refused.output
    assert "torca_host_host-a" in prefect.variables

    forced = run("host-a", "--force")
    assert forced.exit_code == 0, forced.output
    assert prefect.variables == {}
    assert prefect.list_workers("torca") == []


def test_forget_silent_host(prefect: FakePrefectIO) -> None:
    prefect.set_worker("torca", "host-a", datetime.now(UTC) - timedelta(hours=1))
    result = run("host-a")
    assert result.exit_code == 0, result.output
    assert result.stdout.startswith("forgot host-a")
    assert prefect.list_workers("torca") == []


def test_forget_unknown_host(prefect: FakePrefectIO) -> None:
    result = run("host-a")
    assert result.exit_code != 0
    assert "no host" in result.output
