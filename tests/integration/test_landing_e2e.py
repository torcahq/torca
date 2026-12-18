"""End to end: landing parallel results without a person or an agent fixing conflicts in place.

``docs/landing.md`` under a real Prefect server: one worker, the fake runner, and project ``app``
on torca repos (``publisher`` of type ``repos``, verify ``true``) with
``[projects.app.landing] keep_both = ["CHANGELOG.md"]`` and ``max_rebuilds = 1``. The ``merge``
runner is configured, so a conflict first gets a merge run.

- A held ticket: two tickets that both touch ``src/a.py``; the second waits until the first is
  ``done``.
- An additive conflict: two results append to ``CHANGELOG.md``; once one is merged, the other
  conflicts, a merge run resolves it, and it merges with both lines. Marked ``xfail``: the merge
  run does not get the project's ``keep_both``, and the ``repos`` publisher refuses its push.
- A real conflict: two results change the same line of ``src/b.py``; once one is merged, the
  other's merge run fails, it is rebuilt on the new base, and the rebuild merges.
- The cap: the same, but the base moves again under the rebuild; the next failed merge blocks it.

The fake runner's ``edit`` script writes the files the ticket names. It exists only in this test:
a ``sitecustomize`` on the worker's ``PYTHONPATH`` adds it (the built-in scripts only write a
file named after the job key). The test plays the operator: it merges a result branch into the
"forge" (a local bare repository that ``https://github.com/`` is rewritten to) and runs
``torca review <id> --merged --commit <sha>``.
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.integration.torca_e2e_stack import Stack, git, torca_exe
from torca import prefect_io
from torca.model import job_key
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
]

SLUG = "example-org/app"
PROJECT = "app"
FORGE_URL = f"https://github.com/{SLUG}.git"
WORKER = "worker-1"
RECONCILE_S = 3
"""``[reconcile] interval_s``: a moved base is noticed within a few seconds."""
WAIT_S = 240.0
"""Longest wait for one step of a scenario. A job round trip takes 15 to 35 s on a quiet machine;
on a CI runner shared by 4 test workers one step took over 120 s."""
SCENARIO_S = 480
"""Each scenario must finish within this time (the stack's start-up is not counted)."""
B_PY = 'first = 1\nvalue = "base"\nlast = 3\n'

# Test only: the fake runner's ``edit`` script. Each ``torca-edit:`` line of the prompt is one
# edit, applied in the job's checkout; then the files are committed:
#   torca-edit: write <path> <text>        the file is <text> and a newline
#   torca-edit: append <path> <text>       <text> and a newline are added at the end
#   torca-edit: line <path> <n> <text>     line <n> (from 1) becomes <text>
_EDIT_SCRIPT = """\
try:
    from torca.testing import fake_runner as _fake
except Exception:
    pass
else:
    import re as _re

    from torca.plugins import Outcome as _Outcome
    from torca.testing.fake_agent import _git

    _EDIT = _re.compile(r"^[ \\t]*torca-edit:[ \\t]*(\\S.*?)[ \\t]*$", _re.MULTILINE)
    _plain = _fake.FakeRunner._run_in_process

    def _edit(workspace, line):
        op, path, rest = (line.split(None, 2) + ["", ""])[:3]
        target = workspace / path
        target.parent.mkdir(parents=True, exist_ok=True)
        old = target.read_text() if target.exists() else ""
        if op == "write":
            target.write_text(rest + "\\n")
        elif op == "append":
            target.write_text(old + rest + "\\n")
        elif op == "line":
            number, _, text = rest.partition(" ")
            lines = old.splitlines()
            lines[int(number) - 1] = text
            target.write_text("\\n".join(lines) + "\\n")
        else:
            raise ValueError("unknown edit " + repr(line))
        return path

    def _run_in_process(self, script, req):
        if script.name != "edit":
            return _plain(self, script, req)
        paths = [_edit(req.workspace, line) for line in _EDIT.findall(req.prompt)]
        _git(req.workspace, "add", "--all")
        _git(req.workspace, "commit", "-q", "-m", "fake: edit " + ", ".join(paths))
        return self._result(
            _Outcome.SUCCESS, "completed", req, summary_md="Edited " + ", ".join(paths) + ".",
            turns=1, cost=0.0,
        )

    _fake.FakeRunner._run_in_process = _run_in_process
"""


class LandingStack(Stack):
    """The e2e stack with one worker and project ``app`` on torca repos."""

    def __init__(self, server: PrefectServer, root: Path) -> None:
        super().__init__(server, root)
        self.origin = root / "github" / f"{SLUG}.git"
        self.entry = root / "bridge" / "data" / "repos" / f"{PROJECT}.git"
        self.shim = root / "fake-edit"
        self.merges = 0
        self.added: list[int] = []

    # set-up --------------------------------------------------------------------------------

    def seed_forge(self) -> None:
        self.origin.mkdir(parents=True)
        git(self.origin, "init", "-q", "--bare", "-b", "main")
        seed = self.root / "forge-seed"
        seed.mkdir()
        git(seed, "init", "-q", "-b", "main")
        (seed / "README.md").write_text("hello\n")
        (seed / "CHANGELOG.md").write_text("# Changelog\n\n")
        (seed / "src").mkdir()
        (seed / "src" / "a.py").write_text("a = 1\n")
        (seed / "src" / "b.py").write_text(B_PY)
        git(seed, "add", "--all")
        git(seed, "commit", "-q", "-m", "first")
        git(seed, "push", "-q", str(self.origin), "main")
        # The Bridge's and the CLI user's git send github.com to the local bare repository.
        for home in (self.root / "bridge" / "home", self.root / "home"):
            home.mkdir(parents=True, exist_ok=True)
            (home / ".gitconfig").write_text(
                f'[url "file://{self.root / "github"}/"]\n\tinsteadOf = https://github.com/\n'
            )
        self.shim.mkdir()
        (self.shim / "sitecustomize.py").write_text(_EDIT_SCRIPT)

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
                    "runners": {"fake": {"type": "fake"}, "merge": {"type": "merge"}},
                    "routes": {"default": {}},
                    "publishers": {"store": {"type": "repos"}},
                    "repos": {"ssh_host": "torca@bridge.example"},
                    "projects": {
                        PROJECT: {
                            "repo": FORGE_URL,
                            "publisher": "store",
                            "route": "default",
                            "verify": {"commands": ["true"]},
                            "landing": {"keep_both": ["CHANGELOG.md"], "max_rebuilds": 1},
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
        path = host / "host.toml"
        path.write_text(
            tomli_w.dumps(
                {
                    "name": name,
                    "scratch": str(host / "scratch"),
                    "limit": 3,
                    "slots": "fixed",
                    "capabilities": [],
                    "routes": "auto",
                    "allowed_repos": [self.store_url],
                    "bridge": {"api_url": self.server.api_url},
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
        return path

    def start(self) -> None:
        self.seed_forge()
        self.write_config()
        self.cli("repos", "fetch", PROJECT)
        self.store_url = self.cli("repos", "url", PROJECT).stdout.strip()
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the bridge to serve intake")
        self._spawn(WORKER, ["worker", "run"], self.root / WORKER, self.write_host(WORKER))
        wait_until(self._hosts_reported, 90, what="the worker to report")

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        home.mkdir(exist_ok=True)
        (home / "home").mkdir(exist_ok=True)
        extra = {
            "TORCA_DATA_DIR": str(home / "data"),
            "XDG_STATE_HOME": str(home / "xdg-state"),
            "HOME": str(home / "home"),
            "TORCA_CONFIG": str(self.config),
            "PREFECT_RUNNER_POLL_FREQUENCY": "1",
            "PYTHONPATH": str(self.shim),
        }
        if host is not None:
            extra["TORCA_CONFIG_DIR"] = str(host.parent)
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
        return WORKER in {h["host"] for h in hosts if h["accepting"] and not h["stale"]}

    # driving -------------------------------------------------------------------------------

    def ticket(self, title: str, *edits: str, touches: tuple[str, ...] = ()) -> int:
        body = "torca-fake: edit\n" + "".join(f"torca-edit: {e}\n" for e in edits)
        options = [opt for path in touches for opt in ("--touches", path)]
        done = self.cli(
            "--json", "ticket", "add", title, "--repo", PROJECT, "--body", body, *options
        )
        ticket_id = json.loads(done.stdout)["id"]
        assert isinstance(ticket_id, int)
        self.added.append(ticket_id)
        return ticket_id

    def ticket_row(self, ticket_id: int) -> dict[str, Any]:
        """The ticket's row of ``torca ticket list`` (cheaper than ``ticket show``)."""
        return self.tickets()[ticket_id]

    def until(
        self, ticket_id: int, predicate: Callable[[dict[str, Any]], object], what: str
    ) -> None:
        """Wait (at most the scenario's time) until ``predicate`` holds for the ticket's row."""
        try:
            wait_until(
                lambda: predicate(self.ticket_row(ticket_id)), WAIT_S, interval=1.0, what=what
            )
        except TimeoutError as error:
            raise TimeoutError(f"{error}\n{self.diagnose([ticket_id])}") from None

    def waiting(self, ticket_id: int) -> str:
        """Why intake does not start the ticket now (``torca intake --dry-run``)."""
        done = self.cli("--json", "intake", "--dry-run")
        for ticket in json.loads(done.stdout)["tickets"]:
            if ticket["ticket"] == f"tickets/{ticket_id}" and not ticket["would_start"]:
                return str(ticket["reason"])
        return ""

    def events(self, ticket_id: int, kind: str | None = None) -> list[dict[str, Any]]:
        args = ["events", "export", "--ticket", str(ticket_id)]
        lines = self.cli(*args, *(["--kind", kind] if kind else [])).stdout.splitlines()
        return [json.loads(line) for line in lines if line.strip()]

    def finished(self, ticket_id: int, run: int) -> dict[str, Any] | None:
        """The ``job.finished`` data of run ``run`` of the ticket, once it is recorded."""
        key = job_key("e2e", "tickets", str(ticket_id), run)
        found = [e for e in self.events(ticket_id, "job.finished") if e["job_key"] == key]
        return found[-1]["data"] if found else None

    def spec(self, ticket_id: int, run: int) -> dict[str, Any]:
        """The JobSpec the Bridge sent for run ``run`` of the ticket."""
        key = job_key("e2e", "tickets", str(ticket_id), run)
        runs = prefect_io.find_runs([prefect_io.key_tag(key)])
        assert runs, f"no flow run for {key}"
        spec: dict[str, Any] = runs[-1].parameters["spec"]
        return spec

    def merge(self, ticket_id: int) -> str:
        """Play the operator: merge the ticket's result branch into the forge, mark it merged."""
        branch = self.show(ticket_id)["branch"]
        self.merges += 1
        work = self.root / f"merge-{self.merges}"
        git(self.root, "clone", "-q", str(self.origin), str(work))
        git(work, "fetch", "-q", str(self.entry), f"refs/heads/{branch}:refs/remotes/result")
        git(work, "merge", "-q", "--no-ff", "-m", f"Merge ticket {ticket_id}", "result")
        git(work, "push", "-q", "origin", "main")
        sha = git(work, "rev-parse", "HEAD")
        done = self.cli("review", str(ticket_id), "--merged", "--commit", sha, check=False)
        # The landing step may see the merged branch on the forge first and set the ticket
        # `done` itself; then the operator's `--merged` finds nothing left to do.
        if done.returncode != 0:
            assert "is done, not in_review" in done.stderr, done.stderr
            assert self.show(ticket_id)["state"] == "done"
        return sha

    def commit_to_base(self, path: str, content: str, message: str) -> str:
        """Play the operator: a commit straight on the forge's base branch."""
        self.merges += 1
        work = self.root / f"merge-{self.merges}"
        git(self.root, "clone", "-q", str(self.origin), str(work))
        (work / path).write_text(content)
        git(work, "commit", "-q", "-am", message)
        git(work, "push", "-q", "origin", "main")
        return git(work, "rev-parse", "HEAD")

    def base_file(self, path: str) -> str:
        return git(self.origin, "show", f"main:{path}") + "\n"


def _state(state: str) -> Callable[[dict[str, Any]], bool]:
    return lambda t: t["state"] == state


def _review_after(runs: int) -> Callable[[dict[str, Any]], bool]:
    """In review with at least ``runs`` runs claimed."""
    return lambda t: t["state"] == "in_review" and t["runs"] >= runs


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LandingStack]:
    root = tmp_path_factory.mktemp("landing-e2e")
    running = LandingStack(prefect_server, root)
    prefect_io.configure(
        prefect_server.api_url, root / "prefect-client", state_dir=root / "client-state"
    )
    try:
        running.start()
        yield running
    finally:
        running.stop()
        prefect_io.reset()


@pytest.fixture
def clock(stack: LandingStack) -> Iterator[None]:
    """Fails a scenario that took longer than :data:`SCENARIO_S` (start-up not counted). Cancels
    the scenario's tickets that are still open, so they do not slow the next one down."""
    began = time.monotonic()
    yield
    took = time.monotonic() - began
    rows = stack.tickets()
    for ticket_id in stack.added:
        if rows[ticket_id]["state"] not in ("done", "blocked", "cancelled"):
            stack.cli("ticket", "cancel", str(ticket_id), check=False)
    assert took < SCENARIO_S, f"the scenario took {took:.0f} s"


# ----------------------------------------------------------------------------------- tests


@pytest.mark.timeout(SCENARIO_S, func_only=True)
def test_overlap_held(stack: LandingStack, clock: None) -> None:
    first = stack.ticket("Rename a", "write src/a.py a = 'one'", touches=("src/a.py",))
    second = stack.ticket("Document a", "append src/a.py # about a", touches=("src/a.py",))
    stack.until(first, _state("in_review"), "ticket 1 to wait in review")
    # The second waits while the first is in flight, for the shared file.
    assert stack.show(second)["state"] == "ready"
    assert stack.waiting(second) == f"overlaps ticket {first}: src/a.py"
    assert stack.show(second)["runs"] == 0

    stack.merge(first)
    assert stack.show(first)["state"] == "done"
    stack.until(second, _state("in_review"), "ticket 2 to run once ticket 1 is done")
    stack.merge(second)
    assert stack.base_file("src/a.py") == "a = 'one'\n# about a\n"


@pytest.mark.timeout(SCENARIO_S, func_only=True)
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "GAP: the merge run gets no keep_both (config/resolve.py _runner_spec passes only the "
        "runner's own options), and the repos publisher refuses its push_to "
        "(publishers/repos.py: 'push_to is not supported with the repos publisher')"
    ),
)
def test_additive_conflict_resolved(stack: LandingStack, clock: None) -> None:
    first = stack.ticket("Log export", "append CHANGELOG.md - Added CSV export.")
    second = stack.ticket("Log import", "append CHANGELOG.md - Added CSV import.")
    stack.until(first, _state("in_review"), "ticket 3 to wait in review")
    stack.until(second, _state("in_review"), "ticket 4 to wait in review")
    old_branch = stack.ticket_row(second)["branch"]

    stack.merge(first)
    stack.until(second, lambda _: stack.events(second, "landing.merge_queued"), "a merge run")
    conflict = stack.events(second, "landing.conflict")[-1]["data"]
    assert conflict["paths"] == ["CHANGELOG.md"], conflict
    queued = stack.events(second, "landing.merge_queued")
    assert [q["data"]["run"] for q in queued] == [2], queued
    assert queued[0]["data"]["runner"] == "merge"
    assert queued[0]["data"]["branch"] == old_branch

    # The merge run resolves the additive conflict on the same branch, and verify passes.
    stack.until(second, lambda _: stack.finished(second, 2), "the merge run to end")
    spec = stack.spec(second, 2)
    assert spec["runner"]["type"] == "merge"
    assert spec["verify"]["commands"] == ["true"]
    # GAP: the project's keep_both does not reach the merge run.
    assert spec["runner"]["options"].get("keep_both") == ["CHANGELOG.md"], spec["runner"]
    finished = stack.finished(second, 2)
    # GAP: with keep_both, the merge run still cannot push its merge commit to torca repos.
    assert finished is not None
    assert finished["outcome"] == "success", finished
    stack.until(second, _review_after(2), "ticket 4 to wait in review again")
    assert stack.ticket_row(second)["branch"] == old_branch
    assert not stack.events(second, "landing.rebuild")

    stack.merge(second)
    assert stack.ticket_row(second)["state"] == "done"
    assert stack.base_file("CHANGELOG.md") == (
        "# Changelog\n\n- Added CSV export.\n- Added CSV import.\n"
    )


@pytest.mark.timeout(SCENARIO_S, func_only=True)
def test_real_conflict_rebuilt(stack: LandingStack, clock: None) -> None:
    first = stack.ticket("Value five", 'line src/b.py 2 value = "five"')
    second = stack.ticket("Value six", 'line src/b.py 2 value = "six"')
    stack.until(first, _state("in_review"), "ticket 5 to wait in review")
    stack.until(second, _state("in_review"), "ticket 6 to wait in review")
    old_branch = stack.ticket_row(second)["branch"]

    base = stack.merge(first)
    # The merge run fails on src/b.py, so the ticket is rebuilt on the new base as run 3.
    stack.until(second, _review_after(3), "the rebuild of ticket 6 to wait in review")
    finished = stack.finished(second, 2)
    assert finished is not None, "no merge run"
    assert finished["outcome"] == "task_failed", finished
    assert finished["detail"].startswith("merge_conflict: src/b.py"), finished
    rebuild = stack.events(second, "landing.rebuild")
    assert [r["data"]["run"] for r in rebuild] == [3], rebuild
    previous = rebuild[0]["data"]["previous_attempt"]
    assert previous == {"branch": old_branch, "base": base, "paths": ["src/b.py"]}

    # The rebuild's JobSpec is a normal run on the base, with the previous attempt in its task.
    spec = stack.spec(second, 3)
    assert spec["runner"]["type"] == "fake"
    assert spec["repo"].get("start_ref") in (None, "main"), spec["repo"]
    assert "## Previous attempt" in spec["prompt"]
    assert old_branch in spec["prompt"]
    shown = stack.ticket_row(second)
    assert shown["branch"] != old_branch, shown
    assert shown["branch"].endswith("/r3"), shown

    stack.merge(second)
    assert stack.ticket_row(second)["state"] == "done"
    assert stack.base_file("src/b.py") == 'first = 1\nvalue = "six"\nlast = 3\n'


@pytest.mark.timeout(SCENARIO_S, func_only=True)
def test_rebuild_cap_blocks(stack: LandingStack, clock: None) -> None:
    first = stack.ticket("Value seven", 'line src/b.py 2 value = "seven"')
    second = stack.ticket("Value eight", 'line src/b.py 2 value = "eight"')
    stack.until(first, _state("in_review"), "ticket 7 to wait in review")
    stack.until(second, _state("in_review"), "ticket 8 to wait in review")

    stack.merge(first)
    stack.until(second, _review_after(3), "the rebuild of ticket 8 to wait in review")
    assert len(stack.events(second, "landing.rebuild")) == 1
    # The base moves again under the rebuild, on the same line: the rebuild conflicts again.
    stack.commit_to_base("src/b.py", 'first = 1\nvalue = "operator"\nlast = 3\n', "operator change")
    stack.until(second, _state("blocked"), "ticket 8 to be blocked")
    # The second conflict got a merge run (r4) that failed, and no second rebuild (cap 1).
    assert [q["data"]["run"] for q in stack.events(second, "landing.merge_queued")] == [2, 4]
    assert len(stack.events(second, "landing.rebuild")) == 1
    blocked = stack.events(second, "landing.blocked")
    assert len(blocked) == 1, blocked
    assert blocked[0]["data"]["paths"] == ["src/b.py"]
    notes = [e.get("body") or "" for e in stack.events(second)]
    assert any(n == "merge_conflict: src/b.py" for n in notes), notes
