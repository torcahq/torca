"""End to end: workers without a GitHub token, torca repos, promote, squash merge, ``done``.

SPEC acceptance 10 and 10c under a real Prefect server. Project ``app`` publishes to torca repos
(``publisher = "store"``) and promotes through the Bridge's ``gh`` publisher. Two workers, neither
with ``[secrets]``:

- ``worker-local`` runs on the Bridge machine and clones the entry over ``file://``;
- ``worker-remote`` reaches the entry at its ``ssh://`` URL. A stub ``ssh`` on its ``PATH`` plays
  ``sshd``: it finds the worker's key in an ``authorized_keys`` written by ``torca repos authorize``
  and runs that line's forced command (``torca repos serve``) with ``SSH_ORIGINAL_COMMAND`` set.

"GitHub" is the stateful emulator (``tests/support/github_api.py``) served over HTTP on
``127.0.0.1``, because the Bridge and the CLI are other processes, plus a local bare repository
that ``https://github.com/`` is rewritten to (``url.<base>.insteadOf`` in the Bridge user's
``~/.gitconfig``). Promote pushes there and the Bridge fetches the base branch from there.

One scenario runs once per module (fixture ``scenario``); each test checks one part of it.
"""

from __future__ import annotations

import base64
import json
import os
import re
import secrets
import shlex
import struct
import subprocess
import sys
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
import tomli_w

from tests.integration.torca_e2e_stack import GIT, Stack, git, torca_exe
from tests.support.github_api import GithubEmulator
from torca import prefect_io
from torca.config.load import load_config
from torca.model import job_key
from torca.store import Store
from torca.testing.prefect_harness import PrefectServer, descendants, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform != "linux", reason="process workers and /proc, Linux only"),
    pytest.mark.timeout(900),
]

SLUG = "example-org/app"
PROJECT = "app"
FORGE_URL = f"https://github.com/{SLUG}.git"
LOCAL, REMOTE = "worker-local", "worker-remote"
CAPS = {LOCAL: "bridge-machine", REMOTE: "remote-machine"}
SSH_HOST = "torca@bridge.example"
TOKEN = "ghp_e2e" + secrets.token_hex(16)
BOT = "torca-bot"
RECONCILE_S = 4
"""``[reconcile] interval_s``: a merged pull request is seen within a few seconds."""


# ----------------------------------------------------------------------------------- GitHub


class GithubServer:
    """:class:`GithubEmulator` behind a real HTTP server, for the Bridge's own processes."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self) -> None:
                size = int(self.headers.get("content-length") or 0)
                request = httpx.Request(
                    self.command,
                    outer.url + self.path,
                    headers=dict(self.headers.items()),
                    content=self.rfile.read(size) if size else b"",
                )
                with outer.lock:
                    response = outer.router.handler(request)
                body = response.content
                self.send_response(response.status_code)
                for key, value in response.headers.items():
                    if key.lower() not in ("content-length", "transfer-encoding", "connection"):
                        self.send_header(key, value)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_PATCH = do_PUT = do_DELETE = _answer

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.router = respx.Router(assert_all_called=False)
        self.api = GithubEmulator(self.router, base_url=self.url)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self) -> GithubServer:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


# -------------------------------------------------------------------------------------- SSH

_STUB_SSH = '''#!{python}
"""Stub ssh: what sshd does with a key pinned to a forced command, without the network."""
import json, os, shlex, sys

AUTHORIZED_KEYS, LOG, BRIDGE_HOME, PATH = {authorized!r}, {log!r}, {home!r}, {path!r}
WITH_VALUE = set("BbcDEeFIiJLlmOoPpQRSWw")
args, key = sys.argv[1:], None
while args and args[0].startswith("-") and len(args[0]) > 1:
    opt = args.pop(0)
    if opt[1] in WITH_VALUE and len(opt) == 2:
        value = args.pop(0)
        if opt == "-i":
            key = value
host, request = args[0], " ".join(args[1:])
public = open(key + ".pub").read().split()[:2] if key else []
forced = None
for line in open(AUTHORIZED_KEYS):
    options, _, rest = line.strip().partition(" ssh-")
    if public and ("ssh-" + rest).split()[:2] == public:
        assert options.startswith('command="') and options.endswith('",restrict'), options
        forced = options[len('command="'):-len('",restrict')]
with open(LOG, "a") as log:
    record = {{"host": host, "request": request, "forced": forced, "env": dict(os.environ)}}
    log.write(json.dumps(record) + "\\n")
if forced is None:
    sys.stderr.write(host + ": Permission denied (publickey).\\n")
    sys.exit(255)
env = {{"HOME": BRIDGE_HOME, "PATH": PATH, "SSH_ORIGINAL_COMMAND": request}}
if "GIT_PROTOCOL" in os.environ:
    env["GIT_PROTOCOL"] = os.environ["GIT_PROTOCOL"]
os.execve("/bin/sh", ["sh", "-c", forced], env)
'''

# Test only: worker-remote runs on the Bridge machine, where it would find the Bridge's entry on
# disk and clone it over file://. Hiding the entry makes it use the ssh:// URL, as a remote does.
_HIDE_ENTRY = """\
try:
    from torca.publishers.repos import ReposPublisher
except Exception:
    pass
else:
    ReposPublisher._entry_installation = staticmethod(lambda local_path: None)
"""


def _public_key(comment: str) -> str:
    """A well-formed ``ssh-ed25519`` public key line (random, no private half is needed)."""
    kind = b"ssh-ed25519"
    blob = struct.pack(">I", len(kind)) + kind + struct.pack(">I", 32) + secrets.token_bytes(32)
    return f"ssh-ed25519 {base64.b64encode(blob).decode()} {comment}"


# ------------------------------------------------------------------------------------ stack


class ReposStack(Stack):
    """The e2e stack with project ``app`` on torca repos, GitHub, and the two workers above."""

    def __init__(self, server: PrefectServer, root: Path, github: GithubServer) -> None:
        super().__init__(server, root)
        self.github = github
        self.forge_root = root / "github"
        self.origin = self.forge_root / f"{SLUG}.git"
        self.token_file = root / "bridge-secrets" / "github-gh.token"
        self.bridge_home = root / "bridge" / "home"
        self.cli_home = root / "home"
        self.entry = root / "bridge" / "data" / "repos" / f"{PROJECT}.git"
        self.ssh_log = root / "ssh.log"
        self.store_url = ""

    # The GitHub side ---------------------------------------------------------------------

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
        self.github.api.add_repo(SLUG)
        self.github.api.add_user(BOT, TOKEN)
        self.github.api.grant(SLUG, BOT, "write")
        self.token_file.parent.mkdir(mode=0o700)
        self.token_file.write_text(TOKEN + "\n")
        self.token_file.chmod(0o600)
        # The Bridge user's (and the CLI user's) git sends github.com to the local remote.
        for home in (self.bridge_home, self.cli_home):
            home.mkdir(parents=True, exist_ok=True)
            (home / ".gitconfig").write_text(
                f'[url "file://{self.forge_root}/"]\n\tinsteadOf = https://github.com/\n'
            )

    def forge_refs(self) -> list[str]:
        return git(self.origin, "for-each-ref", "--format=%(refname)").splitlines()

    def squash_merge(self, number: int, branch: str) -> str:
        """Merge pull request ``number`` with ``squash`` on the emulator and on the remote."""
        work = self.root / "merge"
        git(self.root, "clone", "-q", str(self.origin), str(work))
        git(work, "fetch", "-q", "origin", f"refs/heads/{branch}:refs/remotes/origin/pr")
        git(work, "merge", "-q", "--squash", "origin/pr")
        git(work, "commit", "-q", "-m", f"Squashed pull request #{number}")
        git(work, "push", "-q", "origin", "main")
        with self.github.lock:
            self.github.api.merge_pr(SLUG, number, "squash")
        return git(work, "rev-parse", "HEAD")

    # torca configuration -----------------------------------------------------------------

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
                    "routes": {
                        "local": {"requires": [CAPS[LOCAL]]},
                        "remote": {"requires": [CAPS[REMOTE]]},
                    },
                    "publishers": {
                        "store": {"type": "repos"},
                        "gh": {
                            "type": "github",
                            "token": f"file:{self.token_file}",
                            "api_url": self.github.url,
                        },
                    },
                    "repos": {"ssh_host": SSH_HOST},
                    "projects": {
                        PROJECT: {
                            "repo": FORGE_URL,
                            "publisher": "store",
                            "promote": "on_pass",
                            "promote_via": "gh",
                            "route": "local",
                            "verify": {"commands": ["true"]},
                        },
                    },
                    "retry": {"infra_backoff": [6, 6, 6]},
                    "intake": {"poll_interval_s": 2, "lookahead": 4},
                    "reconcile": {"interval_s": RECONCILE_S},
                }
            ),
            encoding="utf-8",
        )

    def write_host(self, name: str) -> Path:
        host = self.root / name
        (host / "home").mkdir(parents=True, exist_ok=True)
        doc: dict[str, Any] = {
            "name": name,
            "scratch": str(host / "scratch"),
            "limit": 1,
            "capabilities": [CAPS[name]],
            "routes": "auto",
            "allowed_repos": [self.store_url],
            "bridge": {"api_url": self.server.api_url},
            "guards": {"min_free_disk_gb": 0, "min_free_ram_gb": 0},
        }
        if name == REMOTE:
            doc["repos"] = {"ssh_key": str(self.remote_key())}
        path = host / "host.toml"
        path.write_text(tomli_w.dumps(doc), encoding="utf-8")
        return path

    def remote_key(self) -> Path:
        return self.root / REMOTE / "home" / ".ssh" / "torca_repos"

    def set_up_remote_ssh(self) -> None:
        """One git-only key for worker-remote, authorized on the Bridge, and the stub ``ssh``."""
        key = self.remote_key()
        key.parent.mkdir(parents=True)
        key.write_text("not a real private key\n")
        key.chmod(0o600)
        key.with_suffix(".pub").write_text(_public_key("torca worker-remote") + "\n")
        line = self.cli("repos", "authorize", "--key-file", str(key.with_suffix(".pub")))
        line_text = line.stdout.strip()
        # The forced command reads the Bridge user's own torca.toml for the repos folder.
        own = self.bridge_home / ".config" / "torca" / "torca.toml"
        own.parent.mkdir(parents=True)
        own.symlink_to(self.config)
        ssh_dir = self.bridge_home / ".ssh"
        ssh_dir.mkdir(mode=0o700)
        (ssh_dir / "authorized_keys").write_text(line_text + "\n")
        stub_dir = self.root / "stub-bin"
        stub_dir.mkdir()
        path = os.pathsep.join(
            dict.fromkeys(
                [str(Path(torca_exe()).parent), str(Path(GIT).parent), "/usr/bin", "/bin"]
            )
        )
        stub = stub_dir / "ssh"
        stub.write_text(
            _STUB_SSH.format(
                python=sys.executable,
                authorized=str(ssh_dir / "authorized_keys"),
                log=str(self.ssh_log),
                home=str(self.bridge_home),
                path=path,
            )
        )
        stub.chmod(0o755)
        shim = self.root / "remote-shim"
        shim.mkdir()
        (shim / "sitecustomize.py").write_text(_HIDE_ENTRY)

    def ssh_calls(self) -> list[dict[str, Any]]:
        if not self.ssh_log.exists():
            return []
        return [json.loads(line) for line in self.ssh_log.read_text().splitlines()]

    # Running -----------------------------------------------------------------------------

    def start(self) -> None:
        self.seed_forge()
        self.write_config()
        # The operator's steps from docs/repos-migration.md, as far as they apply here.
        self.cli("repos", "fetch", PROJECT)
        self.store_url = self.cli("repos", "url", PROJECT).stdout.strip()
        self.set_up_remote_ssh()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        for name in (LOCAL, REMOTE):
            self._spawn(name, ["worker", "run"], self.root / name, self.write_host(name))
        wait_until(self._hosts_reported, 90, what="both workers to report")

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        if name != REMOTE:
            super()._spawn(name, args, home, host)
            return
        # As Stack._spawn, plus the stub ssh first on PATH and the shim that hides the entry.
        assert host is not None
        home.mkdir(exist_ok=True)
        extra = {
            "TORCA_DATA_DIR": str(home / "data"),
            "XDG_STATE_HOME": str(home / "xdg-state"),
            "HOME": str(home / "home"),
            "TORCA_CONFIG": str(self.config),
            "TORCA_CONFIG_DIR": str(host.parent),
            "PREFECT_RUNNER_POLL_FREQUENCY": "2",
            "PATH": os.pathsep.join([str(self.root / "stub-bin"), os.environ.get("PATH", "")]),
            "PYTHONPATH": str(self.root / "remote-shim"),
        }
        self.processes[name] = self.server.start_process(
            [torca_exe(), "--config", str(self.config), *args],
            name=name,
            scratch_dir=home / "prefect-scratch",
            extra_env=extra,
        )

    def _hosts_reported(self) -> bool:
        done = self.cli("--json", "status", check=False)
        assert done.returncode == 0, done.stderr
        hosts = json.loads(done.stdout)["hosts"]
        return {LOCAL, REMOTE} <= {h["host"] for h in hosts if h["accepting"] and not h["stale"]}

    def job_runs(self, ticket_id: int) -> list[prefect_io.RunInfo]:
        runs: list[prefect_io.RunInfo] = []
        for run_no in range(1, self.show(ticket_id)["runs"] + 1):
            key = job_key("e2e", "tickets", str(ticket_id), run_no)
            runs += prefect_io.find_runs([prefect_io.key_tag(key)])
        return runs

    def worker_environments(self) -> dict[int, dict[str, str]]:
        """``/proc/<pid>/environ`` of every live process of both workers."""
        found: dict[int, dict[str, str]] = {}
        for name in (LOCAL, REMOTE):
            proc = self.processes[name]
            for pid in {proc.pid, *descendants(proc.pid)}:
                try:
                    raw = Path(f"/proc/{pid}/environ").read_bytes()
                except OSError:
                    continue
                pairs = (item.partition(b"=") for item in raw.split(b"\0") if item)
                found[pid] = {
                    k.decode(errors="replace"): v.decode(errors="replace") for k, _, v in pairs
                }
        return found


# -------------------------------------------------------------------------------- promote


def _promote_pending(stack: ReposStack, ticket_id: int) -> str:
    """Promote the ticket's waiting result now; return the source the promote is recorded with."""
    # S10c: replace with a reconcile pass once promote = "on_pass" lands
    done = stack.cli("--json", "promote", str(ticket_id))
    view = json.loads(done.stdout)
    assert [row["status"] for row in view["tickets"]] == ["promoted"], view
    source = view["source"]
    assert isinstance(source, str)
    return source


# ------------------------------------------------------------------------------- scenario


@dataclass
class Scenario:
    stack: ReposStack
    first: int
    second: int
    state_after_job: str = ""
    branch: str = ""
    pr_url: str = ""
    promote_source: str = ""
    refs_after_promote: list[str] = field(default_factory=list)
    pull_heads: list[str] = field(default_factory=list)
    squash: str = ""
    state_after_reconcile: str = ""
    shown_first: dict[str, Any] = field(default_factory=dict)
    shown_second: dict[str, Any] = field(default_factory=dict)
    worker_envs: dict[int, dict[str, str]] = field(default_factory=dict)


def _gap_back_to_in_review(stack: ReposStack, ticket_id: int) -> None:
    """GAP: a successful repos job without a pull request ends ``done``, not ``in_review``
    (src/torca/policy.py, T5 "success without a pull request"). Put the ticket where a repos
    result should wait, so that the rest of the scenario can be tested.

    The state machine has no edge from ``done`` back, so this does what ``Store.move`` does
    without its transition check: one update and one ``state`` event."""
    store = Store.in_data_dir(load_config(str(stack.config)).bridge.data_dir)
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'in_review' WHERE id = ?", (ticket_id,))
        store.record(db, ticket_id, "state", body="test: GAP, a repos result waits in review")


def _wait_done_by_reconcile(stack: ReposStack, ticket_id: int) -> str:
    """The ticket's state once it is ``done``, or after several reconcile passes."""

    def done() -> str:
        state = stack.tickets()[ticket_id]["state"]
        return state if state == "done" else ""

    try:
        return wait_until(done, RECONCILE_S * 8, interval=1.0, what="the merged ticket to be done")
    except TimeoutError:
        return str(stack.tickets()[ticket_id]["state"])


@pytest.fixture(scope="module")
def scenario(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Scenario]:
    root = tmp_path_factory.mktemp("repos-e2e")
    with GithubServer() as github:
        stack = ReposStack(prefect_server, root, github)
        prefect_io.configure(
            prefect_server.api_url, root / "prefect-client", state_dir=root / "client-state"
        )
        try:
            stack.start()
            first = stack.add("Add a greeting", PROJECT, "--route", "remote")
            shown = stack.wait_for(
                first, lambda t: t["state"] in ("in_review", "done"), "ticket 1's job to end"
            )
            state_after_job = shown["state"]
            if state_after_job == "done":
                _gap_back_to_in_review(stack, first)
                shown = stack.show(first)
            # Added once ticket 1 waits in review, so that the gap above cannot start it early.
            second = stack.add("Build on the greeting", PROJECT, "--after", str(first))
            run = Scenario(stack, first, second, state_after_job=state_after_job)

            run.branch = shown["branch"]
            run.promote_source = _promote_pending(stack, first)
            run.pr_url = stack.show(first)["pr_url"]
            run.refs_after_promote = stack.forge_refs()
            with github.lock:
                run.pull_heads = [
                    r.body["head"]
                    for r in github.api.requests
                    if r.method == "POST" and r.path == f"/repos/{SLUG}/pulls"
                ]

            number = int(run.pr_url.rstrip("/").rsplit("/", 1)[-1])
            run.squash = stack.squash_merge(number, run.branch)
            run.state_after_reconcile = _wait_done_by_reconcile(stack, first)
            if run.state_after_reconcile != "done":
                # GAP: reconcile asks the project's own (repos) publisher for the pull request,
                # so it never sees the merge. Close it by hand so the second ticket can start.
                stack.cli("review", str(first), "--merged")
            stack.wait_state([first], "done")
            # in_review once the T5 gap is fixed; done until then.
            stack.wait_for(
                second, lambda t: t["state"] in ("in_review", "done"), "ticket 2's job to end"
            )
            run.shown_first = stack.show(first)
            run.shown_second = stack.show(second)
            run.worker_envs = stack.worker_environments()
            yield run
        finally:
            stack.stop()
            prefect_io.reset()


# ----------------------------------------------------------------------------------- tests


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="GAP: a successful repos job without a pull request is decided done, not "
    "in_review (src/torca/policy.py, T5)",
)
def test_repos_result_waits_in_review(scenario: Scenario) -> None:
    assert scenario.state_after_job == "in_review"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="GAP: reconcile reads the pull request through the project's repos publisher, "
    "which never reports a merge (src/torca/core/reconcile.py _pull_requests)",
)
def test_repos_promote_merge_done(scenario: Scenario) -> None:
    shown = scenario.shown_first
    assert shown["pr_url"] == scenario.pr_url
    assert scenario.pr_url.startswith(f"{scenario.stack.github.url}/{SLUG}/pull/")
    promotions = shown["promotions"]
    assert len(promotions) == 1, promotions
    assert promotions[0]["source"] == scenario.promote_source
    assert promotions[0]["pr_url"] == scenario.pr_url
    assert promotions[0]["branch"] == scenario.branch
    # The squash merge on GitHub is what makes the ticket done, at the next reconcile.
    assert scenario.state_after_reconcile == "done"


def test_promotion_recorded(scenario: Scenario) -> None:
    """The parts of the merge scenario that do not depend on the reconcile gap above."""
    shown = scenario.shown_first
    assert shown["state"] == "done"
    assert shown["pr_url"] == scenario.pr_url
    promotions = shown["promotions"]
    assert len(promotions) == 1, promotions
    assert promotions[0]["source"] == scenario.promote_source
    assert promotions[0]["branch"] == scenario.branch
    assert scenario.stack.hosts_of(scenario.first) == [REMOTE]


def test_second_ticket_starts_from_merged_base(scenario: Scenario) -> None:
    stack, second = scenario.stack, scenario.shown_second
    assert re.fullmatch(rf"torca/{scenario.second}-.+/r1", second["branch"]), second
    assert stack.hosts_of(scenario.second) == [LOCAL]
    # The entry's base is the merged main, and the second result is built on the squash commit.
    assert git(stack.entry, "rev-parse", "refs/heads/main") == scenario.squash
    git(stack.entry, "merge-base", "--is-ancestor", scenario.squash, second["branch"])


def test_only_result_branch_pushed(scenario: Scenario) -> None:
    assert re.fullmatch(rf"torca/{scenario.first}-.+/r1", scenario.branch), scenario.branch
    assert sorted(scenario.refs_after_promote) == sorted(
        ["refs/heads/main", f"refs/heads/{scenario.branch}"]
    )
    assert scenario.pull_heads == [scenario.branch]


def test_no_forge_token_reaches_workers(scenario: Scenario) -> None:
    stack = scenario.stack
    for name in (LOCAL, REMOTE):
        host = (stack.root / name / "host.toml").read_text()
        assert "secrets" not in host
        assert TOKEN not in host
    # Every JobSpec the Bridge sent: no token, and repos as the publisher type.
    runs = stack.job_runs(scenario.first) + stack.job_runs(scenario.second)
    assert runs
    for run in runs:
        params = json.dumps(run.parameters, default=str)
        assert TOKEN not in params
        assert '"repos"' in params
    # Every live worker process, and the environment git gave ssh during the remote job.
    envs = list(scenario.worker_envs.values()) + [c["env"] for c in stack.ssh_calls()]
    assert len(envs) > 2
    for env in envs:
        assert TOKEN not in json.dumps(env)
        assert not {"GITHUB_TOKEN", "GH_TOKEN", "TORCA_GIT_TOKEN"} & env.keys()


def test_remote_worker_through_forced_command(scenario: Scenario) -> None:
    stack = scenario.stack
    calls = [c for c in stack.ssh_calls() if c["request"].startswith("git-")]
    entry = str(stack.entry)
    assert calls, "worker-remote never called ssh"
    remote_jobs = stack.root / REMOTE / "scratch"
    for call in calls:
        # Only worker-remote's job used SSH; worker-local cloned and pushed over file://.
        assert Path(call["env"]["HOME"]).is_relative_to(remote_jobs), call["env"]["HOME"]
        assert call["host"] == SSH_HOST
        assert call["forced"] is not None
        assert shlex.split(call["forced"])[1:3] == ["repos", "serve"]
    requests = [shlex.split(c["request"]) for c in calls]
    assert ["git-upload-pack", entry] in requests  # the clone
    assert ["git-receive-pack", entry] in requests  # the push of the result branch
    assert (
        f"refs/heads/{scenario.branch}"
        in git(stack.entry, "for-each-ref", "--format=%(refname)").splitlines()
    )

    # The forced command refuses anything but git on an entry, as sshd would run it.
    stub = stack.root / "stub-bin" / "ssh"
    done = subprocess.run(  # noqa: S603 - our own stub
        [str(stub), "-i", str(stack.remote_key()), SSH_HOST, "cat /etc/passwd"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        stdin=subprocess.DEVNULL,
    )
    assert done.returncode == 1, done
    assert "torca repos serve: refused" in done.stderr
