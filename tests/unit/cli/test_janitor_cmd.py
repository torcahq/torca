"""``torca janitor``."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca import paths
from torca.cli.main import app
from torca.host.watchkeeper import INSTANCE_LOCK


@pytest.fixture(autouse=True)
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


def _old_job() -> Path:
    root = paths.data_dir() / "work" / "jobs" / "old"
    root.mkdir(parents=True)
    meta = {"job_key": "old", "phase": "reported", "updated_at": "2020-01-01T00:00:00+00:00"}
    (root / "meta.json").write_text(json.dumps(meta))
    return root


def _run(*args: str) -> Any:
    return CliRunner().invoke(app, ["janitor", *args])


def test_dry_run_lists_only() -> None:
    job = _old_job()

    result = _run("--dry-run", "--json")

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"dry_run": True, "folders": [str(job)]}
    assert job.exists()


def test_run_deletes() -> None:
    job = _old_job()

    result = _run()

    assert result.exit_code == 0, result.output
    assert "deleted 1 job folder(s)" in result.output
    assert not job.exists()


def test_refused_while_the_worker_runs() -> None:
    fcntl = pytest.importorskip("fcntl")
    job = _old_job()
    state = paths.state_dir()
    state.mkdir(parents=True, exist_ok=True)
    with (state / INSTANCE_LOCK).open("w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        result = _run()
        dry = _run("--dry-run")

    assert result.exit_code == 5, result.output
    assert dry.exit_code == 0, dry.output
    assert job.exists()
