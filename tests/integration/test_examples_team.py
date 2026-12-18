"""``examples/team`` validates, and its story file runs with it end to end.

The test runs the example configuration as it is written, with these changes only: the runners
``claude`` and ``codex`` become fake runners (:func:`fake_runners`), GitHub is the emulator of
``test_repos_promote_e2e.py``, and paths, addresses and timings point into the test's folder.
The one worker is ``host-linux.toml``, run on the Bridge machine.
"""

from __future__ import annotations

import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import tomli_w
from typer.testing import CliRunner

from tests.integration.test_repos_promote_e2e import BOT, GithubServer, ReposStack
from tests.integration.torca_e2e_stack import git
from tests.unit.test_docs_hygiene import problems
from torca import prefect_io
from torca.cli.main import app
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform != "linux", reason="process workers, Linux only"),
    pytest.mark.timeout(900),
]

TEAM = Path(__file__).resolve().parents[2] / "examples" / "team"
HOSTS = ("host-linux.toml", "host-wsl2.toml", "host-macos.toml")
WORKER = "host-a"
APP, SITE = "example-org/app", "example-org/site"


def read(name: str) -> dict[str, Any]:
    return tomllib.loads((TEAM / name).read_text(encoding="utf-8"))


def fake_runners(config: dict[str, Any]) -> dict[str, Any]:
    """``config`` with every runner replaced by the fake runner, under the same name."""
    return {**config, "runners": {name: {"type": "fake"} for name in config["runners"]}}


class TeamStack(ReposStack):
    """:class:`ReposStack` configured by ``examples/team`` instead of its own tables."""

    def seed_forge(self) -> None:
        super().seed_forge()
        # The example's verify command is `make test`, and it has a second repository.
        seed = self.root / "forge-seed"
        (seed / "Makefile").write_text("test:\n\t@true\n")
        git(seed, "add", "--all")
        git(seed, "commit", "-q", "-m", "add make test")
        git(seed, "push", "-q", str(self.origin), "main")
        site = self.forge_root / f"{SITE}.git"
        git(self.root, "clone", "-q", "--bare", str(self.origin), str(site))
        self.github.api.add_repo(SITE)
        self.github.api.grant(SITE, BOT, "write")

    def write_config(self) -> None:
        bridge = self.root / "bridge"
        config = fake_runners(read("torca.toml"))
        config["bridge"] = {
            "installation": "e2e",
            "data_dir": str(bridge / "data"),
            "state_dir": str(bridge / "state"),
        }
        config["prefect"] = {"api_url": self.server.api_url, "pool": "torca-e2e"}
        config["publishers"]["gh"] |= {
            "token": f"file:{self.token_file}",
            "api_url": self.github.url,
        }
        config["retry"] = {"infra_backoff": [6, 6, 6]}
        config["intake"] = {"poll_interval_s": 2, "lookahead": 4}
        config["reconcile"] = {"interval_s": 4}
        self.config.write_text(tomli_w.dumps(config), encoding="utf-8")

    def write_host(self, name: str) -> Path:
        host = self.root / name
        (host / "home").mkdir(parents=True, exist_ok=True)
        doc = read("host-linux.toml")
        assert doc["name"] == name
        doc["scratch"] = str(host / "scratch")
        # On the Bridge machine: no gateway and no token, and the entries are read from disk.
        doc["bridge"] = {"api_url": self.server.api_url}
        entries = [
            self.cli("repos", "url", project, "--local").stdout.strip()
            for project in ("app", "site")
        ]
        doc["allowed_repos"] = entries + [f"file://{entry}" for entry in entries]
        # A small CI machine must not make the host decline.
        doc["guards"] = {
            "min_free_disk_gb": 0,
            "min_free_ram_gb": 0,
            "max_load_per_cpu": "off",
            "busy_above_pct": "off",
        }
        path = host / "host.toml"
        path.write_text(tomli_w.dumps(doc), encoding="utf-8")
        return path

    def start(self) -> None:
        self.seed_forge()
        self.write_config()
        self.cli("repos", "fetch")
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self._spawn(WORKER, ["worker", "run"], self.root / WORKER, self.write_host(WORKER))
        wait_until(self._hosts_reported, 90, what="the worker to report")

    def _hosts_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        return WORKER in {h["host"] for h in hosts if h["accepting"] and not h["stale"]}


def check_the_files() -> None:
    """Every TOML file validates, no file names anything private, and the chain has two steps."""
    for host in HOSTS:
        args = ["--config", str(TEAM / "torca.toml"), "--host-config", str(TEAM / host)]
        done = CliRunner().invoke(app, [*args, "config", "validate"])
        assert done.exit_code == 0, f"{host}: {done.output}"
    for path in sorted(TEAM.iterdir()):
        # A table header such as `[projects.app]` reads like a host name to the check.
        text = re.sub(r"(?m)^\[.*$", "", path.read_text(encoding="utf-8"))
        assert problems(text) == [], path.name
    config = read("torca.toml")
    chain = config["tiers"][config["defaults"]["tier"]]["chain"]
    assert [step["runner"] for step in chain] == ["claude", "codex"]


def test_team_example_validates_and_runs(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> None:
    check_the_files()
    root = tmp_path_factory.mktemp("team")
    with GithubServer() as github:
        stack = TeamStack(prefect_server, root, github)
        prefect_io.configure(
            prefect_server.api_url, root / "prefect-client", state_dir=root / "client-state"
        )
        try:
            stack.start()
            added = stack.cli("--json", "ticket", "add", "--from", str(TEAM / "stories.yaml"))
            report = json.loads(added.stdout)
            assert {t["state"] for t in stack.tickets().values()} == {"held"}
            stack.cli("ticket", "approve", "--batch", report["batch"], "--yes")

            # The first story: a job on a worker, then `promote = "on_pass"` opens its pull request.
            first = report["tickets"]["export"]
            shown = stack.wait_for(first, lambda t: bool(t.get("pr_url")), "the pull request")
            assert stack.hosts_of(first) == [WORKER]

            # The gate merges it once CI is green, and the ticket is done.
            with github.lock:
                github.api.set_check_run(APP, shown["branch"], "ci", "success")
            stack.wait_state([first], "done")
            with github.lock:
                assert any(r.path.endswith("/merge") for r in github.api.requests)
        finally:
            stack.stop()
            prefect_io.reset()
