"""``torca.control.up``: the parts that need no Prefect server."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from torca.config.load import ConfigError
from torca.control import up


@pytest.fixture(autouse=True)
def _home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in [k for k in os.environ if k.startswith(("TORCA_", "XDG_"))]:
        monkeypatch.delenv(key)
    monkeypatch.setenv("HOME", str(tmp_path))


def test_bind_of_reads_host_and_port(tmp_path: Path) -> None:
    assert up._bind_of("http://127.0.0.1:4300/api", tmp_path) == "127.0.0.1:4300"
    assert up._bind_of("http://[::1]:4300/api", tmp_path) == "[::1]:4300"


@pytest.mark.parametrize("url", ["https://prefect.example.com/api", "http://127.0.0.1/api"])
def test_bind_of_refuses_what_it_cannot_serve(url: str, tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="--external"):
        up._bind_of(url, tmp_path)


def test_api_url_adds_api() -> None:
    assert up._api_url("http://127.0.0.1:4210/") == "http://127.0.0.1:4210/api"
    assert up._api_url("http://127.0.0.1:4210/api") == "http://127.0.0.1:4210/api"


def test_mismatched_external_changes_nothing(tmp_path: Path) -> None:
    config = tmp_path / "torca.toml"
    config.write_text('[prefect]\napi_url = "http://127.0.0.1:4300/api"\n', encoding="utf-8")

    with pytest.raises(ConfigError, match="4300"):
        up.up(config, external="http://127.0.0.1:4301")

    assert config.read_text(encoding="utf-8").count("\n") == 2
    assert not (tmp_path / ".local").exists()


def test_bind_and_external_together_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="--external"):
        up.up(tmp_path / "torca.toml", bind="127.0.0.1:4300", external="http://127.0.0.1:4300")
    assert not (tmp_path / "torca.toml").exists()


def test_write_config_never_overwrites(tmp_path: Path) -> None:
    config = tmp_path / "torca.toml"
    config.write_text("# mine\n", encoding="utf-8")
    with pytest.raises(FileExistsError):
        up._write_config(config, "http://127.0.0.1:4210/api")
    assert config.read_text(encoding="utf-8") == "# mine\n"


def test_child_recognises_only_its_own_command(tmp_path: Path) -> None:
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)", "bridge", "run"])
    try:
        # Until it has exec'd, the child still shows this test's command line.
        ours = up._Child("bridge", ("bridge", "run"), tmp_path)
        end = time.monotonic() + 5
        while not ours.is_ours(proc.pid) and time.monotonic() < end:
            time.sleep(0.01)
        assert ours.is_ours(proc.pid)
        assert not up._Child("worker", ("worker", "run"), tmp_path).is_ours(proc.pid)
    finally:
        proc.kill()
        proc.wait()
    assert not up._Child("bridge", ("bridge", "run"), tmp_path).is_ours(proc.pid)


def test_stale_pid_file_is_removed_and_nothing_stopped(tmp_path: Path) -> None:
    child = up._Child("worker", ("worker", "run"), tmp_path)
    child.pid_path.write_text(f"{os.getpid()}\n", encoding="utf-8")  # this test, not a worker
    assert child.running_pid() is None
    assert not child.pid_path.exists()


def test_lock_held(tmp_path: Path) -> None:
    path = tmp_path / "x.lock"
    assert not up.lock_held(path)
    assert not path.exists()
    path.touch()
    other = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-c",
            "import fcntl, sys, time; f = open(sys.argv[1]); "
            "fcntl.flock(f, fcntl.LOCK_EX); print('locked', flush=True); time.sleep(30)",
            str(path),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert other.stdout is not None
        assert other.stdout.readline().strip() == "locked"
        assert up.lock_held(path)
    finally:
        other.kill()
        other.wait()
    assert not up.lock_held(path)
