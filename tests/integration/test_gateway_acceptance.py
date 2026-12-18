"""M2 acceptance 11: a remote host joins through the gateway and runs a ``repos`` job over HTTPS.

The harness Prefect server listens on loopback; the gateway runs in front of it (in this process)
and serves the Bridge's torca repos at ``/git/<project>.git``. ``worker-remote`` joins with
``torca worker join <gateway>/api --token -``, so its ``host.toml`` names the gateway and a 0600
token file; ``allowed_repos`` lists only the gateway's git URL. Project ``app`` publishes to torca
repos with ``[repos] ssh_host`` set, so the JobSpec's ``repo.url`` is an ``ssh://`` URL that this
worker could not reach (and may not use): the job only succeeds through the gateway.

The worker runs on the Bridge machine, where it would find the entry on disk and use ``file://``;
a ``sitecustomize`` shim hides the entry, as on a remote host.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w
import uvicorn

from tests.integration.test_gateway_worker import POLL_S, TOKEN_TTL_S, Recorder, Seen
from tests.integration.torca_e2e_stack import Stack, git, torca_exe
from torca import prefect_io
from torca.gateway import tokens
from torca.gateway.app import create_app, store_verifier
from torca.store import DB_NAME, Store
from torca.testing.prefect_harness import PrefectServer, free_port, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform != "linux", reason="process worker, Linux only"),
    pytest.mark.timeout(600),
]

SLUG = "example-org/app"
PROJECT = "app"
FORGE_URL = f"https://github.com/{SLUG}.git"
WORKER = "worker-remote"
CAPABILITY = "remote-machine"

_HIDE_ENTRY = """\
try:
    from torca.publishers.repos import ReposPublisher
except Exception:
    pass
else:
    ReposPublisher._entry_installation = staticmethod(lambda local_path: None)
"""


class AcceptanceStack(Stack):
    """Project ``app`` on torca repos, and one worker joined through the gateway."""

    def __init__(self, server: PrefectServer, root: Path, gateway: str, token: str) -> None:
        super().__init__(server, root)
        self.gateway = gateway  # http://127.0.0.1:PORT, without /api
        self.token = token
        self.origin = root / "github" / f"{SLUG}.git"
        self.cli_home = root / "home"
        self.entry = root / "bridge" / "data" / "repos" / f"{PROJECT}.git"
        self.host_dir = root / WORKER
        self.join_output = ""

    @property
    def git_url(self) -> str:
        return f"{self.gateway}/git/{PROJECT}.git"

    def seed_forge(self) -> None:
        self.origin.mkdir(parents=True)
        git(self.origin, "init", "-q", "--bare", "-b", "main")
        seed = self.root / "forge-seed"
        seed.mkdir()
        git(seed, "init", "-q", "-b", "main")
        (seed / "README.md").write_text("hello\n")
        git(seed, "add", "--all")
        git(seed, "commit", "-q", "-m", "first")
        git(seed, "push", "-q", str(self.origin), "main")
        # `torca repos fetch` (the CLI user) reads github.com from the local remote.
        self.cli_home.mkdir(parents=True, exist_ok=True)
        (self.cli_home / ".gitconfig").write_text(
            f'[url "file://{self.root / "github"}/"]\n\tinsteadOf = https://github.com/\n'
        )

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
                    "runners": {"fake": {"type": "fake"}},
                    "routes": {"remote": {"requires": [CAPABILITY]}},
                    "publishers": {"store": {"type": "repos"}},
                    # The JobSpec's url is ssh://; this worker has no SSH set-up at all.
                    "repos": {"ssh_host": "torca@bridge.example"},
                    "projects": {
                        PROJECT: {"repo": FORGE_URL, "publisher": "store", "route": "remote"}
                    },
                    "retry": {"infra_backoff": [6, 6, 6]},
                    "intake": {"poll_interval_s": 2, "lookahead": 4},
                    "reconcile": {"interval_s": 30},
                }
            ),
            encoding="utf-8",
        )

    def _worker_env(self) -> dict[str, str]:
        home = self.host_dir
        return {
            "TORCA_DATA_DIR": str(home / "data"),
            "XDG_STATE_HOME": str(home / "xdg-state"),
            "HOME": str(home / "home"),
            "TORCA_CONFIG": str(self.config),
            "TORCA_CONFIG_DIR": str(home),
            "PREFECT_RUNNER_POLL_FREQUENCY": "2",
            "PYTHONPATH": str(self.root / "remote-shim"),
        }

    def join(self) -> Path:
        """``torca worker join <gateway>/api --token -`` as the operator runs it on the host."""
        (self.host_dir / "home").mkdir(parents=True)
        shim = self.root / "remote-shim"
        shim.mkdir()
        (shim / "sitecustomize.py").write_text(_HIDE_ENTRY)
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), **self._worker_env()}
        done = subprocess.run(  # noqa: S603 - our own CLI
            [
                *(torca_exe(), "--config", str(self.config), "worker", "join"),
                *(f"{self.gateway}/api", "--token", "-", "--no-service"),
                *("--name", WORKER, "--limit", "1", "--capability", CAPABILITY),
                *("--scratch", str(self.host_dir / "scratch")),
            ],
            input=self.token + "\n",
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        self.join_output = done.stdout + done.stderr
        # 4: a hard host check (a guard on a small CI machine) failed; host.toml is written.
        assert done.returncode in (0, 4), self.join_output
        path = self.host_dir / "host.toml"
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        data["allowed_repos"] = [self.git_url]
        data["guards"] = {
            "min_free_disk_gb": 0,
            "min_free_ram_gb": 0,
            "max_load_per_cpu": "off",
            "busy_above_pct": "off",
        }
        path.write_text(tomli_w.dumps(data), encoding="utf-8")
        return path

    def start(self) -> None:
        self.seed_forge()
        self.write_config()
        self.cli("repos", "fetch", PROJECT)
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self.join()
        self.processes[WORKER] = self.server.start_process(
            [torca_exe(), "--config", str(self.config), "worker", "run"],
            name=WORKER,
            scratch_dir=self.host_dir / "prefect-scratch",
            extra_env=self._worker_env(),
        )
        wait_until(self._hosts_reported, 90, what="the worker to report through the gateway")

    def _hosts_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        return any(h["host"] == WORKER and h["accepting"] and not h["stale"] for h in hosts)

    def entry_branches(self) -> list[str]:
        return git(self.entry, "for-each-ref", "--format=%(refname:short)").splitlines()


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Store:
    return Store(Path(tmp_path_factory.mktemp("acceptance-store")) / DB_NAME)


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer, store: Store, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[AcceptanceStack, Recorder]]:
    root = tmp_path_factory.mktemp("acc")
    port = free_port()
    app = create_app(
        store_verifier(store),
        prefect_server.api_url,
        repos_root=root / "bridge" / "data" / "repos",
    )
    recorder = Recorder(app)
    server = uvicorn.Server(
        uvicorn.Config(recorder, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    wait_until(lambda: server.started, 15, what="the gateway to start")
    token, _ = tokens.issue(store, WORKER, "cli:test")
    recorder.token = token
    running = AcceptanceStack(prefect_server, root, f"http://127.0.0.1:{port}", token)
    # The test's own Prefect calls go to the server directly, as the Bridge's do.
    prefect_io.configure(
        prefect_server.api_url, root / "prefect-client", state_dir=root / "client-state"
    )
    try:
        running.start()
        yield running, recorder
    finally:
        running.stop()
        prefect_io.reset()
        server.should_exit = True
        thread.join(10)


def test_remote_host_repos_job_through_gateway(stack: tuple[AcceptanceStack, Recorder]) -> None:
    acc, rec = stack
    host = tomllib.loads((acc.host_dir / "host.toml").read_text(encoding="utf-8"))
    token_file = Path(host["bridge"]["token"].removeprefix("file:"))
    assert host["bridge"]["api_url"] == f"{acc.gateway}/api"
    assert token_file.stat().st_mode & 0o777 == 0o600
    assert acc.token not in acc.join_output
    assert any(
        line.startswith("gateway") and " ok " in line for line in acc.join_output.splitlines()
    )

    ticket = acc.add("Add a greeting", PROJECT)
    shown = acc.wait_for(ticket, lambda t: t["state"] == "in_review", "the repos job to end")
    branch = shown["branch"]
    assert branch in acc.entry_branches()
    assert git(acc.entry, "rev-list", "--count", f"main..{branch}") == "1"

    # Clone and push went through the gateway's /git route, with the token.
    git_calls = [s for s in rec.seen if s.path.startswith(f"/git/{PROJECT}.git/")]
    assert any(s.path.endswith("/git-upload-pack") and s.status == 200 for s in git_calls)
    assert any(s.path.endswith("/git-receive-pack") and s.status == 200 for s in git_calls)
    assert all(s.with_token for s in git_calls if s.status == 200)
    # The token is never on a command line or in a log of the worker.
    assert acc.token not in acc.processes[WORKER].log()
    for log in (acc.host_dir / "scratch").rglob("*.log"):
        assert acc.token not in log.read_text(errors="replace"), log


def test_revoked_token_refused_within_one_poll(
    stack: tuple[AcceptanceStack, Recorder], store: Store
) -> None:
    _, rec = stack
    store.revoke_host_tokens(host=WORKER)
    revoked_at = time.monotonic()

    def first_refusal() -> Seen | None:
        return next(
            (s for s in rec.seen if s.with_token and s.status == 401 and s.at >= revoked_at), None
        )

    refused: Any = wait_until(first_refusal, TOKEN_TTL_S + POLL_S + 20, interval=0.5, what="a 401")
    assert refused.at - revoked_at <= TOKEN_TTL_S + POLL_S + 5
