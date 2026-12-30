"""CLI tests run with an empty config folder, so the developer's own files are never read."""

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def config_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "config"
    folder.mkdir()
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    return folder


@pytest.fixture(autouse=True)
def not_a_checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``torca ticket add`` takes the ``origin`` of the checkout it runs in; these tests run in a
    folder that is none, so the developer's own repository is never used."""
    folder = tmp_path / "cwd"
    folder.mkdir()
    monkeypatch.chdir(folder)
