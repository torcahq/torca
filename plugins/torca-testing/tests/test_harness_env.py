"""The harness's child environment (M1-E10-S1 review)."""

from __future__ import annotations

from pathlib import Path

from torca_testing.prefect_harness import build_env

from torca import paths


def test_child_env_drops_the_exported_state_dir(tmp_path: Path) -> None:
    """A `prefect_io.configure` in the test process exports `TORCA_STATE_DIR`; started workers
    must not inherit it, or two of them share one state folder and its Watchkeeper lock."""
    parent = {
        "PATH": "/usr/bin",
        paths.STATE_DIR_VAR: str(tmp_path / "shared"),
        "PREFECT_API_URL": "x",
    }
    env = build_env("http://127.0.0.1:9/api", tmp_path, parent=parent)
    assert paths.STATE_DIR_VAR not in env
    assert env["PREFECT_API_URL"] == "http://127.0.0.1:9/api"
    assert env["PATH"] == "/usr/bin"
