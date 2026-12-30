"""The ``merge`` runner (R2-LAND-MERGE): real git in ``tmp_path``."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from torca.contracts.cause import Cause
from torca.contracts.parts import Limits
from torca.host.process import ProcessHost
from torca.model import Outcome
from torca.plugins import RunContext, Runner, RunnerRequest, RunnerResult, load
from torca.runners.merge import MergeRunner, resolve_additive

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(60),
]

GIT = shutil.which("git") or "git"
_ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.com",
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
}


def git(cwd: Path, *args: str) -> str:
    env = {**os.environ, **_ENV, "HOME": str(cwd)}
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, check=True, capture_output=True, text=True
    )
    return done.stdout.strip()


class Repo:
    """An origin with ``main`` and a result branch ``torca/1``, cloned as a job workspace."""

    def __init__(self, tmp: Path, files: dict[str, str]) -> None:
        self.tmp = tmp
        self.origin = tmp / "origin.git"
        self.dev = tmp / "dev"
        git(tmp, "init", "--quiet", "--bare", "-b", "main", str(self.origin))
        git(tmp, "clone", "--quiet", str(self.origin), str(self.dev))
        self.commit(files, "base")
        git(self.dev, "push", "--quiet", "origin", "HEAD:main")
        git(self.dev, "checkout", "--quiet", "-b", "torca/1")

    def commit(self, files: dict[str, str], message: str) -> None:
        for name, text in files.items():
            path = self.dev / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git(self.dev, "add", "--all")
        git(self.dev, "commit", "--quiet", "-m", message)

    def result(self, files: dict[str, str]) -> None:
        self.commit(files, "result")
        git(self.dev, "push", "--quiet", "origin", "torca/1")

    def move_base(self, files: dict[str, str]) -> None:
        git(self.dev, "checkout", "--quiet", "main")
        self.commit(files, "base moved")
        git(self.dev, "push", "--quiet", "origin", "main")
        git(self.dev, "checkout", "--quiet", "torca/1")

    def job(self) -> Path:
        """A job workspace: ``repo/`` cloned at the result branch, ``meta.json`` with the spec."""
        job = self.tmp / "job"
        job.mkdir()
        (job / "logs").mkdir()
        (job / "meta.json").write_text(
            json.dumps({"phase": "agent_running", "spec": {"repo": {"base_branch": "main"}}})
        )
        # Clone first, then move the base, so the runner's fetch has something to bring.
        git(job, "clone", "--quiet", "--origin", "origin", str(self.origin), "repo")
        repo = job / "repo"
        git(repo, "checkout", "--quiet", "-B", "torca/1", "origin/torca/1")
        git(repo, "config", "user.name", "t")
        git(repo, "config", "user.email", "t@example.com")
        return repo

    def run(self, repo: Path, **options: Any) -> RunnerResult:
        environ = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), **_ENV}
        runner = MergeRunner(environ=environ, pass_env=tuple(_ENV))
        req = RunnerRequest(
            job_key="k",
            workspace=repo,
            prompt="",
            limits=Limits(timeout_s=30),
            options=options,
            log_dir=repo.parent / "logs",
        )
        ctx = RunContext(
            process=ProcessHost(),
            emit=lambda _t, _d: None,
            cancel_requested=lambda: False,
            log_dir=repo.parent / "logs",
        )
        return runner.run(req, ctx)


def _parents(repo: Path) -> list[str]:
    return git(repo, "rev-list", "--parents", "-n", "1", "HEAD").split()[1:]


def test_runner_facts() -> None:
    runner = MergeRunner()
    assert isinstance(runner, Runner)
    assert load("runner", "merge") is MergeRunner
    probe = runner.probe()
    assert probe.available
    assert probe.authenticated is True
    assert runner.credentials().env == {}


def test_clean_merge_success(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"a.txt": "a\n", "b.txt": "b\n"})
    r.result({"a.txt": "a changed\n"})
    repo = r.job()
    r.move_base({"b.txt": "b changed\n"})

    res = r.run(repo)

    assert res.outcome is Outcome.SUCCESS, res.detail
    assert (repo / "b.txt").read_text() == "b changed\n"
    assert (repo / "a.txt").read_text() == "a changed\n"
    assert len(_parents(repo)) == 2
    assert res.usage.turns == 0
    assert res.usage.cost_usd == 0
    assert res.windows == []
    assert res.quota is None


def test_additive_conflict_in_keep_both_resolved(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"CHANGELOG.md": "# Changes\n\nend\n"})
    r.result({"CHANGELOG.md": "# Changes\n\n- ours\n\nend\n"})
    repo = r.job()
    r.move_base({"CHANGELOG.md": "# Changes\n\n- theirs\n\nend\n"})

    res = r.run(repo, keep_both=["*.md"])

    assert res.outcome is Outcome.SUCCESS, res.detail
    assert "CHANGELOG.md" in res.detail
    assert (repo / "CHANGELOG.md").read_text() == "# Changes\n\n- theirs\n\n- ours\n\nend\n"
    assert git(repo, "status", "--porcelain") == ""
    assert len(_parents(repo)) == 2


def test_python_duplicates_dropped_prose_kept(tmp_path: Path) -> None:
    py_base = "import a\n\nX = 1\n"
    md_base = "# Doc\n\nend\n"
    r = Repo(tmp_path, {"reg.py": py_base, "doc.md": md_base})
    r.result(
        {
            "reg.py": "import a\nimport os\nimport ours\n\nX = 1\n",
            "doc.md": "# Doc\n\n```sh\nours\n```\n\nend\n",
        }
    )
    repo = r.job()
    r.move_base(
        {
            "reg.py": "import a\nimport os\nimport theirs\n\nX = 1\n",
            "doc.md": "# Doc\n\n```sh\ntheirs\n```\n\nend\n",
        }
    )

    res = r.run(repo, keep_both=["*.py", "*.md"])

    assert res.outcome is Outcome.SUCCESS, res.detail
    assert (
        repo / "reg.py"
    ).read_text() == "import a\nimport os\nimport theirs\nimport ours\n\nX = 1\n"
    doc = (repo / "doc.md").read_text()
    assert doc.count("```") == 4  # both fences of both sides kept
    assert "theirs\n```\n" in doc
    assert "ours\n```\n" in doc
    assert doc.index("theirs") < doc.index("ours")


def test_non_additive_conflict_fails_with_paths(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"x.py": "VALUE = 1\n", "y.py": "Y = 1\n"})
    r.result({"x.py": "VALUE = 2\n", "y.py": "Y = 2\n"})
    head = git(r.dev, "rev-parse", "torca/1")
    repo = r.job()
    r.move_base({"x.py": "VALUE = 3\n", "y.py": "Y = 3\n"})

    res = r.run(repo, keep_both=["*.py"])

    assert res.outcome is Outcome.TASK_FAILED
    assert res.detail == "merge_conflict: x.py, y.py"
    assert res.cause is Cause.MERGE_CONFLICT
    assert res.cause_paths == ["x.py", "y.py"]
    assert git(repo, "rev-parse", "HEAD") == head
    assert git(repo, "status", "--porcelain") == ""  # merge aborted


def test_conflict_outside_keep_both_fails(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"CHANGELOG.md": "# Changes\n\nend\n", "src/app.py": "A = 1\n"})
    r.result({"CHANGELOG.md": "# Changes\n\n- ours\n\nend\n", "src/app.py": "A = 1\nB = 1\n"})
    repo = r.job()
    r.move_base({"CHANGELOG.md": "# Changes\n\n- theirs\n\nend\n", "src/app.py": "A = 1\nC = 1\n"})

    res = r.run(repo, keep_both=["CHANGELOG.md"])

    assert res.outcome is Outcome.TASK_FAILED
    assert res.detail == "merge_conflict: src/app.py"
    assert (repo / "CHANGELOG.md").read_text() == "# Changes\n\n- ours\n\nend\n"


def test_never_force_pushes(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"CHANGELOG.md": "# Changes\n\nend\n"})
    r.result({"CHANGELOG.md": "# Changes\n\n- ours\n\nend\n"})
    old_head = git(r.dev, "rev-parse", "torca/1")
    repo = r.job()
    r.move_base({"CHANGELOG.md": "# Changes\n\n- theirs\n\nend\n"})
    new_base = git(r.dev, "rev-parse", "main")

    res = r.run(repo, keep_both=["CHANGELOG.md"])

    assert res.outcome is Outcome.SUCCESS, res.detail
    assert _parents(repo) == [old_head, new_base]
    # The result fast-forwards the existing branch: a plain push is accepted.
    git(repo, "push", "--quiet", "origin", "HEAD:torca/1")
    assert git(r.dev, "ls-remote", str(r.origin), "torca/1").split()[0] == git(
        repo, "rev-parse", "HEAD"
    )


def test_base_from_options_and_missing_base(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"a.txt": "a\n"})
    r.result({"a.txt": "b\n"})
    repo = r.job()
    res = r.run(repo, base="nope")
    assert res.outcome is Outcome.TASK_FAILED
    assert "nope" in res.detail


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("a\n<<<<<<< ours\nx\n||||||| base\n=======\ny\n>>>>>>> theirs\nb\n", "a\ny\nx\nb\n"),
        ("<<<<<<< ours\nx\n||||||| base\nold\n=======\ny\n>>>>>>> theirs\n", None),
        ("<<<<<<< ours\nx\n=======\ny\n>>>>>>> theirs\n", None),  # not diff3
        ("<<<<<<< ours\nx\n||||||| base\n=======\ny\n", None),  # unterminated
        ("no conflict\n", None),
    ],
)
def test_resolve_additive(text: str, expected: str | None) -> None:
    assert resolve_additive(text, dedup=False) == expected


def test_resolve_additive_dedup_keeps_blank_lines() -> None:
    text = "<<<<<<< o\nimport os\n\nimport a\n||||||| b\n=======\nimport os\n\n>>>>>>> t\n"
    assert resolve_additive(text, dedup=True) == "import os\n\n\nimport a\n"
    assert resolve_additive(text, dedup=False) == "import os\n\nimport os\n\nimport a\n"


def test_empty_commit_when_nothing_to_merge(tmp_path: Path) -> None:
    """An empty merge commit for a job that must verify: the candidate already holds the base, so
    the runner makes an empty commit and the job still verifies and publishes."""
    r = Repo(tmp_path, {"a.txt": "a\n"})
    r.result({"a.txt": "a changed\n"})
    repo = r.job()
    head = git(repo, "rev-parse", "HEAD")

    plain = r.run(repo)
    assert plain.outcome is Outcome.SUCCESS
    assert git(repo, "rev-parse", "HEAD") == head

    res = r.run(repo, empty_commit=True)
    assert res.outcome is Outcome.SUCCESS, res.detail
    assert _parents(repo) == [head]
    assert git(repo, "rev-parse", "HEAD^{tree}") == git(repo, "rev-parse", f"{head}^{{tree}}")


def test_empty_commit_not_made_after_a_real_merge(tmp_path: Path) -> None:
    r = Repo(tmp_path, {"a.txt": "a\n", "b.txt": "b\n"})
    r.result({"a.txt": "a changed\n"})
    repo = r.job()
    r.move_base({"b.txt": "b changed\n"})
    res = r.run(repo, empty_commit=True)
    assert res.outcome is Outcome.SUCCESS
    assert len(_parents(repo)) == 2
