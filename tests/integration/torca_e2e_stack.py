"""A whole torca installation on one machine, for the end-to-end tests (``test_e2e*.py``).

One harness Prefect server, ``torca bridge run``, two ``torca worker run`` processes (Worker 1 has
no declared capability, Worker 2 declares ``special``), the fake runner, a ``codex_cli`` runner
``codex`` whose stub binary (``plugins/torca-runner-codex/tests/fixtures/bin/codex``) and login
are on Worker 2 alone, and the fake publisher on bare repositories. Tickets are added and read
with the ``torca`` command line, as a user would.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import tomli_w
from torca_testing.fake_publisher import FakePublisher
from torca_testing.prefect_harness import ManagedProcess, PrefectServer, build_env, wait_until

from torca import prefect_io
from torca.contracts.jobspec import RepoRef
from torca.flows.job import FAKE_PUBLISHER_ROOT_VAR
from torca.model import job_key

SLUG = "example-org/web"
CAPABILITY = "special"
WORKERS = ("worker-1", "worker-2")
CODEX = "codex"
"""A second runner, available on Worker 2 only (its stub ``codex`` is on that worker's ``PATH``)."""
# The stub `codex` and its output belong to the runner package (plugins/torca-runner-codex).
FIXTURES = (
    Path(__file__).resolve().parents[2] / "plugins" / "torca-runner-codex" / "tests" / "fixtures"
)
GIT = shutil.which("git") or "git"
TIMEOUT = 150.0
"""Longest wait for a ticket to reach a state (a job takes a few seconds on an idle machine)."""


def torca_exe() -> str:
    exe = Path(sys.executable).with_name("torca")
    return str(exe) if exe.exists() else "torca"


def git(cwd: Path, *args: str) -> str:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(cwd),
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
    return done.stdout.strip()


class Stack:
    """The running installation. Build it with :func:`running_stack`."""

    INFRA_BACKOFF: tuple[int, ...] = (6, 6, 6)
    """``[retry] infra_backoff``: seconds before the next run after an infra failure."""
    WORKER_NAMES: tuple[str, ...] = WORKERS
    """The workers :meth:`start` starts."""

    def __init__(self, server: PrefectServer, root: Path) -> None:
        self.server = server
        self.root = root
        self.forge = FakePublisher(root / "forge")
        self.repo_url = self.forge.create_repo(SLUG)
        self.config = root / "torca.toml"
        self.repo = RepoRef(url=self.repo_url, slug=SLUG, base_branch="main")
        self.processes: dict[str, ManagedProcess] = {}

    # ------------------------------------------------------------------------------ set-up

    def seed_repo(self, *extra_branches: str) -> None:
        """A first commit on ``main`` (and a branch from it for each name in ``extra_branches``)."""
        seed = self.root / "seed"
        seed.mkdir()
        git(seed, "init", "-q", "-b", "main")
        (seed / "README.md").write_text("hello\n")
        git(seed, "add", "--all")
        git(seed, "commit", "-q", "-m", "first")
        git(seed, "push", "-q", self.repo_url, "main")
        for name in extra_branches:
            git(seed, "push", "-q", self.repo_url, f"main:refs/heads/{name}")

    def write_config(self) -> None:
        bridge = self.root / "bridge"
        self.config.write_text(
            tomli_w.dumps(
                {
                    "bridge": {
                        "installation": "e2e",
                        "data_dir": str(bridge / "data"),
                        "state_dir": str(bridge / "state"),
                    },
                    "prefect": {"api_url": self.server.api_url, "pool": "torca-e2e"},
                    "defaults": {"runner": "fake", "timeout_s": 120},
                    "runners": {
                        "fake": {"type": "fake"},
                        CODEX: {"type": "codex_cli"},
                    },
                    "routes": {"default": {}, "special": {"requires": [CAPABILITY]}},
                    "projects": {
                        "web": {"repo": self.repo_url, "publisher": "fake", "route": "default"},
                        "rare": {"repo": self.repo_url, "publisher": "fake", "route": "special"},
                        "coded": {
                            "repo": self.repo_url,
                            "publisher": "fake",
                            "route": "default",
                            "runner": CODEX,
                        },
                    },
                    "retry": {"infra_backoff": list(self.INFRA_BACKOFF)},
                    "intake": {"poll_interval_s": 2, "lookahead": 4},
                    "reconcile": {"interval_s": 30},
                }
            ),
            encoding="utf-8",
        )

    def write_host(self, name: str) -> Path:
        host = self.root / name
        host.mkdir()
        path = host / "host.toml"
        path.write_text(
            tomli_w.dumps(
                {
                    "name": name,
                    "scratch": str(host / "scratch"),
                    "limit": 2,
                    "slots": "fixed",
                    "capabilities": [CAPABILITY] if name == WORKERS[1] else [],
                    "routes": "auto",
                    "allowed_repos": [self.repo_url],
                    "bridge": {"api_url": self.server.api_url},
                    # A small CI machine must not make the host decline.
                    "guards": {
                        "min_free_disk_gb": 0,
                        "min_free_ram_gb": 0,
                        "max_load_per_cpu": "off",
                        "busy_above_pct": "off",
                    },
                }
            ),
            encoding="utf-8",
        )
        (host / "home").mkdir()
        if name == WORKERS[1]:  # a Codex login; the stub binary comes with `PATH` (_spawn)
            (host / "home" / ".codex").mkdir()
            (host / "home" / ".codex" / "auth.json").write_text("{}", encoding="utf-8")
        return path

    def start(self) -> None:
        self.seed_repo_if_needed()
        self.write_config()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        for name in self.WORKER_NAMES:
            self._spawn(name, ["worker", "run"], self.root / name, self.write_host(name))
        wait_until(self._hosts_reported, 90, what="the workers to report")

    def seed_repo_if_needed(self) -> None:
        if not (self.root / "seed").exists():
            self.seed_repo()

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        home.mkdir(exist_ok=True)
        extra = {
            "TORCA_DATA_DIR": str(home / "data"),
            "XDG_STATE_HOME": str(home / "xdg-state"),
            "HOME": str(home / "home"),
            # The served flows load their configuration without a command line.
            "TORCA_CONFIG": str(self.config),
            FAKE_PUBLISHER_ROOT_VAR: str(self.forge.root),
            # The Bridge looks for due intake runs every 2 s, not every 10 s.
            "PREFECT_RUNNER_POLL_FREQUENCY": "2",
        }
        (home / "home").mkdir(exist_ok=True)
        if host is not None:  # the job flow finds host.toml in the config folder
            extra["TORCA_CONFIG_DIR"] = str(host.parent)
            if host.parent.name == WORKERS[1]:
                extra["PATH"] = os.pathsep.join([str(FIXTURES / "bin"), os.environ["PATH"]])
                extra["TORCA_TEST_CODEX_FIXTURE"] = str(
                    FIXTURES / "runner_output" / "codex_cli" / "success.jsonl"
                )
        cmd = [self.executable(name), "--config", str(self.config)]
        self.processes[name] = self.server.start_process(
            [*cmd, *args], name=name, scratch_dir=home / "prefect-scratch", extra_env=extra
        )

    def _bridge_ready(self) -> str:
        done = self.cli("intake", "--dry-run", check=False)
        if done.returncode:
            return f"rc={done.returncode} {done.stderr[-500:]}"
        return "ready"

    def _hosts_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        names = {h["host"] for h in hosts if h["accepting"] and not h["stale"]}
        return set(self.WORKER_NAMES) <= names

    def executable(self, name: str) -> str:
        """The ``torca`` command of process ``name`` (``bridge``, a worker, or ``cli``)."""
        return torca_exe()

    def stop(self) -> None:
        for proc in reversed(list(self.processes.values())):
            proc.stop()

    # ------------------------------------------------------------------------------- driving

    def cli(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        """``torca --config <torca.toml> <args>`` in its own process, as a user runs it."""
        done = subprocess.run(  # noqa: S603 - our own CLI
            [self.executable("cli"), "--config", str(self.config), *args],
            env=build_env(
                self.server.api_url,
                self.server.home,
                extra_env={"HOME": str(self.root / "home")},
            ),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if check:
            assert done.returncode == 0, f"torca {' '.join(args)}: {done.stderr}\n{done.stdout}"
        return done

    def add(self, title: str, project: str = "web", *options: str, script: str = "") -> int:
        """Add a ticket; ``script`` is a ``torca-fake:`` line for the fake runner."""
        body = f"torca-fake: {script}\n" if script else "do the work\n"
        done = self.cli(
            "--json", "ticket", "add", title, "--repo", project, "--body", body, *options
        )
        ticket_id = json.loads(done.stdout)["id"]
        assert isinstance(ticket_id, int)
        return ticket_id

    def tickets(self) -> dict[int, dict[str, Any]]:
        done = self.cli("--json", "ticket", "list")
        return {t["id"]: t for t in json.loads(done.stdout)["tickets"]}

    def show(self, ticket_id: int) -> dict[str, Any]:
        done = self.cli("--json", "ticket", "show", str(ticket_id))
        shown: dict[str, Any] = json.loads(done.stdout)
        return shown

    def wait_state(
        self, ids: list[int], state: str, timeout: float = TIMEOUT
    ) -> dict[int, dict[str, Any]]:
        """Wait until every ticket in ``ids`` has the state ``state``; return them."""

        def reached() -> dict[int, dict[str, Any]]:
            now = self.tickets()
            return now if all(now[i]["state"] == state for i in ids) else {}  # {} is falsy

        try:
            got = wait_until(reached, timeout, interval=1.0, what=f"tickets {ids} to be {state}")
        except TimeoutError as error:
            raise TimeoutError(f"{error}\n{self.diagnose(ids)}") from None
        return {i: got[i] for i in ids}

    def diagnose(self, ids: list[int]) -> str:
        """What a failing wait shows: the tickets, ``torca status`` and the process logs."""
        parts = [self.cli("ticket", "show", str(i), check=False).stdout for i in ids[:3]]
        parts.append(self.cli("status", check=False).stdout)
        dry = self.cli("intake", "--dry-run", check=False)
        parts.append(f"intake --dry-run:\n{dry.stdout}{dry.stderr}")
        for name, proc in self.processes.items():
            parts.append(f"--- {name} log (tail)\n{proc.log()[-2500:]}")
        return "\n".join(parts)

    def wait_for(
        self, ticket_id: int, predicate: Callable[[dict[str, Any]], object], what: str
    ) -> dict[str, Any]:
        def check() -> dict[str, Any]:
            shown = self.show(ticket_id)
            return shown if predicate(shown) else {}  # {} is falsy

        try:
            return wait_until(check, TIMEOUT, interval=1.0, what=what)
        except TimeoutError as error:
            raise TimeoutError(f"{error}\n{self.diagnose([ticket_id])}") from None

    def hosts_of(self, ticket_id: int) -> list[str]:
        """The workers that ran the ticket's jobs, one per run (from the job runs' host tag)."""
        hosts: list[str] = []
        for run_no in range(1, self.show(ticket_id)["runs"] + 1):
            key = job_key("e2e", "tickets", str(ticket_id), run_no)
            for run in prefect_io.find_runs([prefect_io.key_tag(key)]):
                hosts += [
                    t.removeprefix(prefect_io.HOST_TAG_PREFIX)
                    for t in run.tags
                    if t.startswith(prefect_io.HOST_TAG_PREFIX)
                ]
        return hosts

    def branches(self) -> list[str]:
        out = git(self.forge.remote_path(SLUG), "for-each-ref", "--format=%(refname:short)")
        return out.splitlines()


@contextmanager
def running_stack(
    server: PrefectServer, root: Path, stack_cls: type[Stack] = Stack
) -> Iterator[Stack]:
    stack = stack_cls(server, root)
    prefect_io.configure(server.api_url, root / "prefect-client", state_dir=root / "client-state")
    try:
        stack.start()
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()
