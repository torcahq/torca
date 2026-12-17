"""One tiny real job with a logged-in agent (SPEC §12.2, live row). See ``docs/live-tests.md``.

It costs money or subscription turns, so it runs only with ``pytest -m live tests/live``.
``TORCA_LIVE_RUNNER`` names the runner to test (default ``claude``).
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.integration.torca_e2e_stack import SLUG, Stack, git, torca_exe
from torca import prefect_io
from torca.flows.job import FAKE_PUBLISHER_ROOT_VAR
from torca.plugins import load
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

#: Runner name -> (runner type, a cheap model). A new runner adds its row here.
RUNNERS = {"claude": ("claude_agent", "haiku")}
WORKER = "live-worker"
JOB_TIMEOUT = 360.0


@pytest.fixture(scope="module")
def runner_name() -> str:
    name = os.environ.get("TORCA_LIVE_RUNNER") or "claude"
    assert name in RUNNERS, f"no live test for runner {name!r}; known: {sorted(RUNNERS)}"
    return name


class LiveStack(Stack):
    """The end-to-end stack with one worker and a real runner on this user's own login."""

    def __init__(self, server: PrefectServer, root: Path, runner: str) -> None:
        super().__init__(server, root)
        self.runner = runner

    def write_config(self) -> None:
        runner_type, model = RUNNERS[self.runner]
        bridge = self.root / "bridge"
        self.config.write_text(
            tomli_w.dumps(
                {
                    "bridge": {
                        "installation": "live",
                        "data_dir": str(bridge / "data"),
                        "state_dir": str(bridge / "state"),
                    },
                    "prefect": {"api_url": self.server.api_url, "pool": "torca-live"},
                    "defaults": {
                        "runner": self.runner,
                        "model": model,
                        "timeout_s": 240,
                        "max_turns": 5,
                    },
                    "runners": {self.runner: {"type": runner_type}},
                    "routes": {"default": {}},
                    "projects": {
                        "web": {"repo": self.repo_url, "publisher": "fake", "budget_usd": 0.5}
                    },
                    # One retry at most: every attempt costs something.
                    "retry": {"infra_backoff": [10]},
                    "intake": {"poll_interval_s": 2},
                    "reconcile": {"interval_s": 30},
                }
            ),
            encoding="utf-8",
        )

    def start(self) -> None:
        self.seed_repo()
        self.write_config()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self._spawn(WORKER, ["worker", "run"], self.root / WORKER, self.write_host(WORKER))
        wait_until(self._worker_reported, 90, what="the worker to report")

    def _worker_reported(self) -> bool:
        hosts = json.loads(self.cli("--json", "status").stdout)["hosts"]
        return any(h["host"] == WORKER and h["accepting"] and not h["stale"] for h in hosts)

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        if host is None:
            super()._spawn(name, args, home, host)
            return
        # The worker keeps the real HOME, where the agent's login is. Everything torca writes
        # still goes under the test folder.
        home.mkdir(exist_ok=True)
        extra = {
            "TORCA_CONFIG": str(self.config),
            "TORCA_CONFIG_DIR": str(host.parent),
            "TORCA_DATA_DIR": str(home / "data"),
            "XDG_STATE_HOME": str(home / "xdg-state"),
            FAKE_PUBLISHER_ROOT_VAR: str(self.forge.root),
        }
        self.processes[name] = self.server.start_process(
            [torca_exe(), "--config", str(self.config), *args],
            name=name,
            scratch_dir=home / "prefect-scratch",
            extra_env=extra,
        )


@pytest.fixture
def stack(tmp_path: Path, runner_name: str) -> Iterator[LiveStack]:
    with PrefectServer(name="live") as server:
        live = LiveStack(server, tmp_path, runner_name)
        prefect_io.configure(
            server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
        )
        try:
            live.start()
            yield live
        finally:
            live.stop()
            prefect_io.reset()


def test_live_job_reaches_in_review(stack: LiveStack) -> None:
    done = stack.cli(
        "--json",
        "ticket",
        "add",
        "append a line to README",
        "--repo",
        "web",
        "--body",
        "Append one line with the text `torca live test` to the file README.md. "
        "Change nothing else.\n",
    )
    ticket_id: int = json.loads(done.stdout)["id"]

    def finished() -> dict[str, Any] | None:
        shown = stack.show(ticket_id)
        return shown if shown["state"] in {"in_review", "done", "blocked"} else None

    try:
        ticket = wait_until(finished, JOB_TIMEOUT, interval=2.0, what="the job to end")
    except TimeoutError as error:
        raise TimeoutError(f"{error}\n{stack.diagnose([ticket_id])}") from None
    assert ticket is not None
    assert ticket["state"] == "in_review", stack.diagnose([ticket_id])

    branch = ticket["branch"]
    assert branch in stack.branches()
    remote = stack.forge.remote_path(SLUG)
    assert git(remote, "diff", "--name-only", "main", branch) == "README.md"
    assert "torca live test" in git(remote, "show", f"{branch}:README.md")


def test_live_deep_probe(tmp_path: Path, runner_name: str) -> None:
    runner_type, _model = RUNNERS[runner_name]
    runner: Any = load("runner", runner_type)(runner_name, {}, state_dir=tmp_path)
    probe = runner.probe(deep=True)
    assert probe.available, probe.detail
    assert probe.authenticated, probe.detail
    assert probe.detail == "ok"
