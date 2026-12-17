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
