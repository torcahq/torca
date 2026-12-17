"""``torca metrics`` against the Prefect double."""

import os
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.control import pauses
from torca.testing.fake_prefect_io import FakePrefectIO


@pytest.fixture(autouse=True)
def fake(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(
        f'[bridge]\ninstallation = "inst01"\ndata_dir = "{tmp_path / "data"}"\n', encoding="utf-8"
    )
    prefect = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)


def test_stdout() -> None:
    result = CliRunner().invoke(app, ["metrics"])
    assert result.exit_code == 0, result.output
    assert result.stdout.startswith("# HELP torca_info ")
    assert 'torca_up{component="prefect"} 1\n' in result.stdout


def test_textfile_atomic(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "torca.prom"
    target.write_text("old\n", encoding="utf-8")
    renames: list[tuple[Path, Path]] = []
    replace = os.replace

    def spy(source: Path, destination: Path) -> None:
        # Until the rename the old file is whole and the new one is complete beside it.
        assert target.read_text(encoding="utf-8") == "old\n"
        assert Path(source).read_text(encoding="utf-8").endswith("\n")
        renames.append((Path(source), Path(destination)))
        replace(source, destination)

    monkeypatch.setattr(os, "replace", spy)
    result = CliRunner().invoke(app, ["metrics", "--textfile", str(target)])

    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    assert renames == [(tmp_path / "torca.prom.tmp", target)]
    assert target.read_text(encoding="utf-8").startswith("# HELP torca_info ")
    assert target.stat().st_mode & 0o777 == 0o644
    assert not (tmp_path / "torca.prom.tmp").exists()


def test_textfile_that_cannot_be_written(tmp_path: Path) -> None:
    target = tmp_path / "missing" / "torca.prom"
    result = CliRunner().invoke(app, ["metrics", "--textfile", str(target)])
    assert result.exit_code == 1
    assert "error: cannot write" in result.stderr
