import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.contracts.jobresult import JobResult
from torca.model import Outcome

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and flock"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"


def _git(cwd: Path, *args: str, home: Path) -> None:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr


@pytest.fixture
def bare_repo(tmp_path: Path) -> Path:
    home = tmp_path / "git-home"
    home.mkdir()
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main", home=home)
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all", home=home)
    _git(seed, "commit", "-q", "-m", "first", home=home)
    bare = tmp_path / "remote.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare), home=home)
    return bare


@pytest.fixture
def host_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg-state"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg-data"))
    path = tmp_path / "host.toml"
    path.write_text(
        f'name = "dev-host"\nlimit = 1\nscratch = "{tmp_path / "scratch"}"\n'
        "[guards]\nmin_free_disk_gb = 0\nmin_free_ram_gb = 0\n"
        'max_load_per_cpu = "off"\n'
    )
    return path


def write_spec(tmp_path: Path, url: Path, script: str = "success", **over: Any) -> Path:
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": "torca:a1b2:tickets:7:r1",
        "item": {"tracker": "tickets", "id": "7", "title": "Add a file"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": str(url), "base_branch": "main"},
        "branch": "torca/7-add-a-file/r1",
        "prompt": f"Add a file.\n\ntorca-fake: {script}\n",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
        "publish": {"publisher": "fake"},
        **over,
    }
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(data))
    return path


def invoke(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


def test_dev_run_job_cli(tmp_path: Path, bare_repo: Path, host_toml: Path) -> None:
    spec = write_spec(tmp_path, bare_repo)
    result = invoke("dev", "run-job", str(spec), "--host-config", str(host_toml))

    assert result.exit_code == 0, result.stderr
    job = JobResult.model_validate_json(result.stdout)
    assert job.outcome is Outcome.SUCCESS
    assert job.job_key == "torca:a1b2:tickets:7:r1"
    assert job.host == "dev-host"
    assert json.loads(result.stdout)["schema"] == "torca.jobresult/1"


def test_dev_run_job_ignores_the_load_of_this_machine(
    tmp_path: Path, bare_repo: Path, host_toml: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(os, "getloadavg", lambda: (1e6, 1e6, 1e6))
    spec = write_spec(tmp_path, bare_repo)
    result = invoke("dev", "run-job", str(spec), "--host-config", str(host_toml))
    assert result.exit_code == 0, result.stderr


def test_global_host_config_option_works(tmp_path: Path, bare_repo: Path, host_toml: Path) -> None:
    spec = write_spec(tmp_path, bare_repo)
    result = invoke("--host-config", str(host_toml), "dev", "run-job", str(spec))
    assert result.exit_code == 0, result.stderr


@pytest.mark.parametrize(
    ("over", "script", "outcome"),
    [
        ({}, "task_failed", Outcome.TASK_FAILED),
        ({"schema": "torca.jobspec/2"}, "success", Outcome.DECLINED),
        ({}, "no_changes", Outcome.NO_CHANGES),
    ],
    ids=["task_failed", "declined", "no_changes"],
)
def test_dev_run_job_exits_1_unless_success(
    over: dict[str, Any],
    script: str,
    outcome: Outcome,
    tmp_path: Path,
    bare_repo: Path,
    host_toml: Path,
) -> None:
    spec = write_spec(tmp_path, bare_repo, script, **over)
    result = invoke("dev", "run-job", str(spec), "--host-config", str(host_toml))

    assert result.exit_code == 1
    assert JobResult.model_validate_json(result.stdout).outcome is outcome
    if outcome is Outcome.DECLINED:
        assert "declined: contract major mismatch" in result.stderr


def test_dev_run_job_missing_file_is_usage_error(tmp_path: Path, host_toml: Path) -> None:
    result = invoke("dev", "run-job", str(tmp_path / "nope.json"), "--host-config", str(host_toml))
    assert result.exit_code == 2


def test_dev_run_job_bad_host_config_exits_2(tmp_path: Path, bare_repo: Path) -> None:
    host = tmp_path / "host.toml"
    host.write_text("limit = 0\n")
    spec = write_spec(tmp_path, bare_repo)
    assert invoke("dev", "run-job", str(spec), "--host-config", str(host)).exit_code == 2
