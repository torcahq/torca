"""The batch landing train end to end (R2-LAND-TRAIN): reconcile passes over a torca repos project.

Project ``app`` has ``[projects.app.gate] mode = "batch"``. Its "forge" repository is a local bare
repository that ``https://github.com/`` is rewritten to (``url.<base>.insteadOf`` in the Bridge
user's ``~/.gitconfig``); the results are branches pushed into the project's torca repos entry, as
workers push them. Prefect is the fake: the test plays the worker, running each submitted test
job's verify commands in a clone of the candidate branch, and hands its result to the report
flow's :func:`~torca.core.report.report_pass`.

Four approved results, one of which breaks the test: three land in one push, the bad one stays in
review with the failure, and a fix pushed to it lands in the next pass.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from torca import plugins, prefect_io
from torca.codestore import CodeStore
from torca.config.schema import TorcaConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.core.reconcile import ReconcileDeps, reconcile_pass
from torca.core.report import ReportDeps, report_pass
from torca.core.train import FAILED_EVENT, LANDED_EVENT, RED_EVENT, STARTED_EVENT
from torca.model import ItemState, Outcome
from torca.store import DB_NAME, Store
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

pytestmark = pytest.mark.timeout(120)

GIT = shutil.which("git") or "git"
T0 = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
URL = "https://github.com/example-org/app.git"
IDENT = {
    "GIT_AUTHOR_NAME": "torca",
    "GIT_AUTHOR_EMAIL": "torca@localhost",
    "GIT_COMMITTER_NAME": "torca",
    "GIT_COMMITTER_EMAIL": "torca@localhost",
}

_FORGE: list[FakeForge] = []


class SharedForge(FakeForge):
    def __new__(cls, **_kwargs: Any) -> FakeForge:  # type: ignore[misc]
        return _FORGE[0]


def git(cwd: Path, *args: str) -> str:
    env = {**os.environ, **IDENT}
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, check=True, capture_output=True, text=True
    )
    return done.stdout.strip()


@dataclass
class Env:
    tmp: Path
    store: Store
    tracker: TicketsTracker
    config: TorcaConfig
    code_store: CodeStore
    forge_repo: Path
    dev: Path
    prefect: FakePrefectIO = field(default_factory=FakePrefectIO)
    clock: list[datetime] = field(default_factory=lambda: [T0])
    done_jobs: set[str] = field(default_factory=set)
    test_runs: list[str] = field(default_factory=list)

    def result(self, n: int, files: dict[str, str]) -> int:
        """An approved ``in_review`` ticket whose result branch is in the entry."""
        ticket, _ = self.store.add_ticket(
            project="app", title=f"Fix {n}", created_by="cli:t", labels=["approved"]
        )
        branch = f"torca/{ticket.id}-fix-{n}/r1"
        git(self.dev, "checkout", "--quiet", "-B", branch, "origin/main")
        self.commit(files, f"fix {n}")
        git(self.dev, "push", "--quiet", "entry", f"HEAD:refs/heads/{branch}")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ? WHERE id = ?",
                (ItemState.IN_REVIEW.value, branch, ticket.id),
            )
        return ticket.id

    def commit(self, files: dict[str, str], message: str) -> None:
        for name, text in files.items():
            (self.dev / name).write_text(text)
        git(self.dev, "add", "--all")
        git(self.dev, "commit", "--quiet", "-m", message)

    def reconcile(self) -> None:
        self.clock[0] += timedelta(minutes=1)
        deps = ReconcileDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=self.prefect,
            clock=lambda: self.clock[0],
            notifiers={},
            code_store=self.code_store,
        )
        outcome = reconcile_pass(deps)
        assert not [s for s in outcome.skipped if "gate" in s], outcome.skipped

    def work(self) -> int:
        """Play the worker for every test job not run yet; returns how many ran."""
        ran = 0
        for run in list(self.prefect.runs.values()):
            if run.deployment != prefect_io.JOB_DEPLOYMENT or run.id in self.done_jobs:
                continue
            self.done_jobs.add(run.id)
            spec = JobSpec.model_validate(run.parameters["spec"])
            assert spec.runner.type == "merge"
            assert spec.runner.options["empty_commit"] is True
            assert spec.verify.on_fail == "fail"
            work = self.tmp / f"job-{run.id}"
            git(self.tmp, "clone", "--quiet", "-b", str(spec.repo.start_ref),
                str(spec.repo.local_path), str(work))  # fmt: skip
            passed = all(
                subprocess.run(["sh", "-c", cmd], cwd=work, check=False).returncode == 0  # noqa: S603, S607
                for cmd in spec.verify.commands
            )
            # As core.job.publish reports it: a failed verify is task_failed "verify failed".
            outcome = Outcome.SUCCESS if passed else Outcome.TASK_FAILED
            result = JobResult(
                job_key=spec.job_key,
                outcome=outcome,
                detail="" if passed else "verify failed",
                verify={"ran": True, "passed": passed},
            )
            deps = cast(ReportDeps, SimpleNamespace(store=self.store))
            report_pass(result, deps)
            self.test_runs.append(spec.job_key)
            ran += 1
        return ran

    def until_idle(self, max_passes: int = 12) -> None:
        for _ in range(max_passes):
            self.reconcile()
            if not self.work():
                self.reconcile()  # (f2) sees what landed
                return
        raise AssertionError("the train did not settle")

    def state(self, ticket: int) -> ItemState:
        found = self.store.get_ticket(ticket)
        assert found is not None
        return found.state

    def events(self, kind: str) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events() if e.type == kind]


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    home = tmp_path / "home"
    home.mkdir()
    forge_root = tmp_path / "github"
    (forge_root / "example-org").mkdir(parents=True)
    (home / ".gitconfig").write_text(
        f'[url "file://{forge_root}/"]\n\tinsteadOf = https://github.com/\n'
        "[user]\n\tname = torca\n\temail = torca@localhost\n"
    )
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
    forge_repo = forge_root / "example-org" / "app.git"
    git(tmp_path, "init", "--quiet", "--bare", "-b", "main", str(forge_repo))
    dev = tmp_path / "dev"
    git(tmp_path, "clone", "--quiet", str(forge_repo), str(dev))
    (dev / "app.txt").write_text("app\n")
    git(dev, "add", "--all")
    git(dev, "commit", "--quiet", "-m", "base")
    git(dev, "push", "--quiet", "origin", "HEAD:main")

    _FORGE[:] = [FakeForge()]
    monkeypatch.setitem(plugins.PUBLISHERS, "github", f"{__name__}.SharedForge")
    config = TorcaConfig.model_validate(
        {
            "runners": {"claude": {"type": "claude_agent"}, "merger": {"type": "merge"}},
            "publishers": {"repos": {"type": "repos"}, "gh": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": URL,
                    "publisher": "repos",
                    "promote_via": "gh",
                    "gate": {
                        "enabled": True,
                        "mode": "batch",
                        "test": ["! grep -rq BROKEN --include=*.txt ."],
                    },
                },
            },
            "bridge": {"installation": "inst"},
            "repos": {"path": str(tmp_path / "repos")},
            "reconcile": {"route_starved_after_s": 10**9},
        }
    )
    code_store = CodeStore(tmp_path / "repos", installation="inst")
    entry = code_store.ensure_entry("app", origin=URL, branch_prefix="torca")
    code_store.refresh_base("app", "main")
    git(dev, "remote", "add", "entry", str(entry))
    store = Store(tmp_path / DB_NAME)
    return Env(tmp_path, store, TicketsTracker(store=store), config, code_store, forge_repo, dev)


def test_three_land_in_one_push_the_bad_one_stays_then_its_fix_lands(env: Env) -> None:
    good = [env.result(n, {f"f{n}.txt": f"fix {n}\n"}) for n in (1, 2, 4)]
    bad = env.result(3, {"f3.txt": "BROKEN\n"})
    pushes_before = git(env.forge_repo, "rev-list", "--count", "main")

    env.until_idle()

    landed = env.events(LANDED_EVENT)
    assert len(landed) == 1
    assert sorted(landed[0]["tickets"]) == sorted(good)
    assert env.events(STARTED_EVENT)[0]["tickets"] == [*good, bad]
    assert env.events(FAILED_EVENT)[0]["tickets"] == [bad]
    # One fast-forward push: the forge's main is the tested candidate.
    assert git(env.forge_repo, "rev-parse", "main") == landed[0]["commit"]
    assert int(git(env.forge_repo, "rev-list", "--count", "main")) > int(pushes_before)
    for ticket in good:
        assert env.state(ticket) is ItemState.DONE
    assert env.state(bad) is ItemState.IN_REVIEW
    assert [e.ticket_id for e in env.store.list_events() if e.type == RED_EVENT] == [bad]
    comments = [e for e in env.store.ticket_events(bad) if "batch train" in (e.body or "")]
    assert comments
    # Halving: 4 together, both halves, both quarters of the red half, then the confirming run.
    assert len(env.test_runs) <= 6

    # A fix pushed to the bad result lands in the next pass.
    branch = env.store.get_ticket(bad).branch  # type: ignore[union-attr]
    assert branch is not None
    git(env.dev, "checkout", "--quiet", branch)
    env.commit({"f3.txt": "fixed\n"}, "fix the fix")
    git(env.dev, "push", "--quiet", "entry", f"HEAD:refs/heads/{branch}")
    env.until_idle()

    assert len(env.events(LANDED_EVENT)) == 2
    assert env.events(LANDED_EVENT)[1]["tickets"] == [bad]
    assert env.state(bad) is ItemState.DONE
    assert (env.dev / "f3.txt").exists()
    git(env.dev, "fetch", "--quiet", "origin")
    shown = git(env.dev, "show", "origin/main:f3.txt")
    assert shown == "fixed"
