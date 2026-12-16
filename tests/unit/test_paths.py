"""``paths.state_dir`` and the Bridge's flow-run children (the pauses lock, M1-E7-S8 review)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from torca import paths, prefect_io


def test_state_dir_order(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv(paths.STATE_DIR_VAR, raising=False)
    assert paths.state_dir() == tmp_path / "xdg" / "torca"
    monkeypatch.setenv(paths.STATE_DIR_VAR, str(tmp_path / "env"))
    assert paths.state_dir() == tmp_path / "env"
    assert paths.state_dir(str(tmp_path / "cfg")) == tmp_path / "cfg"


def test_configure_hands_state_dir_to_child_processes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A flow run served by `bridge run` is a child process that never calls `configure`; it
    must still lock pauses in the configured `[bridge].state_dir`."""
    monkeypatch.delenv(paths.STATE_DIR_VAR, raising=False)
    state = tmp_path / "state"
    try:
        prefect_io.configure("http://127.0.0.1:9/api", tmp_path / "home", state_dir=state)
        assert paths.state_dir() == state  # what a child, inheriting the environment, computes
    finally:
        prefect_io.reset()
    assert paths.STATE_DIR_VAR not in os.environ
