"""``torca worker join`` against a real Prefect server, then ``torca worker run --once``."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca import prefect_io
from torca.cli.main import app
from torca.contracts.base import CONTRACT_MAJOR
from torca.contracts.hostreport import HostReport, host_variable_name
from torca.control import worker as control
from torca.testing.prefect_harness import PrefectServer


@pytest.fixture(scope="module")
def configured(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[PrefectServer]:
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
    )
    try:
        yield prefect_server
    finally:
        prefect_io.reset()


def _torca() -> list[str]:
    exe = Path(sys.executable).with_name("torca")
    return [str(exe)] if exe.exists() else [sys.executable, "-m", "torca.cli.main"]


def test_join_then_run_once_reports(
    configured: PrefectServer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # What `torca bridge apply` publishes (its minimum version is a release this source tree is
    # not yet tagged as).
    prefect_io.write_variable(
        prefect_io.INSTALL_VARIABLE,
        {"installation": "it", "contract_major": CONTRACT_MAJOR, "min_worker_version": "0.0.0"},
    )
    config = tmp_path / "config"
    config.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("PREFECT_")}
    env.update(
        {
            "TORCA_CONFIG_DIR": str(config),
            "TORCA_DATA_DIR": str(tmp_path / "data"),
            "XDG_STATE_HOME": str(tmp_path / "xdg-state"),
            "HOME": str(tmp_path / "home"),
        }
    )
    (tmp_path / "home").mkdir()
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    # A CI machine may be short of disk or memory; that is not what this test is about.
    real: Any = getattr(control, "host_checks")  # noqa: B009

    def relaxed(host: Any, **kwargs: Any) -> Any:
        guards = host.guards.model_copy(update={"min_free_disk_gb": 0, "min_free_ram_gb": 0})
        return real(host.model_copy(update={"guards": guards}), **kwargs)

    monkeypatch.setattr(control, "host_checks", relaxed)

    api = configured.api_url.removesuffix("/api")
    joined = CliRunner().invoke(
        app,
        [
            "worker", "join", api, "--no-service", "--name", "join-it",
            "--scratch", str(tmp_path / "scratch"), "--limit", "1",
        ],
    )  # fmt: skip
    assert joined.exit_code == 0, joined.output
    assert "torca worker run" in joined.output
    written = tomllib.loads((config / "host.toml").read_text())
    assert written["name"] == "join-it"
    assert written["bridge"]["api_url"] == configured.api_url

    done = subprocess.run(  # noqa: S603 - our own CLI
        [*_torca(), "--json", "worker", "run", "--once"],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["host"] == "join-it"
    stored = prefect_io.read_variable(host_variable_name("join-it"))
    assert stored is not None, "no host report"
    report = HostReport.model_validate(stored)
    assert report.host == "join-it"
    assert any(g.name == "prefect" and g.ok for g in report.guards)
