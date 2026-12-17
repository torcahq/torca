import os
import shutil
import subprocess
from pathlib import Path

import pytest

from torca.codestore import CodeStore, CodeStoreError
from torca.codestore_batch import TMP_DIR_NAME, build_batch, commit_emails, push_base

GIT = shutil.which("git") or "git"
pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

BATCH_REF = "refs/heads/torca/batch/b1"


@pytest.fixture(autouse=True)
def isolated_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The Bridge user's git set-up, isolated: an empty HOME and no system config."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for key, value in {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }.items():
        monkeypatch.setenv(key, value)


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=False, env=dict(os.environ)
    )
    if result.returncode != 0:
        raise AssertionError(f"git {args} failed: {result.stderr}")
    return result.stdout


def refs(bare: Path) -> dict[str, str]:
    out = git(bare, "for-each-ref", "--format=%(refname) %(objectname)")
    return dict(line.split(" ", 1) for line in out.splitlines())


class Entry:
    """A torca repos entry with ``main`` and a work clone to push result branches from."""

    def __init__(self, tmp: Path) -> None:
        origin = tmp / "origin.git"
        git(tmp, "init", "-q", "--bare", "-b", "main", str(origin))
        seed = tmp / "seed"
        git(tmp, "clone", "-q", str(origin), str(seed))
        git(seed, "checkout", "-q", "-b", "main")
        self.commit(seed, "base.txt", "1\n2\n3\n")
        git(seed, "push", "-q", "origin", "main")
        store = CodeStore(tmp / "repos", installation="test")
        store.ensure_entry("app", f"file://{origin}")
        store.refresh_base("app", "main")
        self.path = store.entry_path("app")
        self.work = tmp / "work"
        git(tmp, "clone", "-q", str(self.path), str(self.work))

    @staticmethod
    def commit(work: Path, filename: str, content: str) -> None:
        (work / filename).write_text(content)
        git(work, "add", filename)
        git(work, "commit", "-q", "-m", f"change {filename}")

    def result(self, branch: str, filename: str, content: str) -> str:
        git(self.work, "checkout", "-q", "-B", branch, "origin/main")
        self.commit(self.work, filename, content)
        git(self.work, "push", "-q", "origin", f"HEAD:refs/heads/{branch}")
        return git(self.work, "rev-parse", "HEAD").strip()

    def ls(self, rev: str) -> dict[str, str]:
        out = git(self.path, "ls-tree", "-r", "--format=%(path)", rev).split()
        return {p: git(self.path, "show", f"{rev}:{p}") for p in out}


@pytest.fixture
def entry(tmp_path: Path) -> Entry:
    return Entry(tmp_path)


def assert_no_worktree(entry: Entry) -> None:
    listed = git(entry.path, "worktree", "list", "--porcelain")
    assert listed.count("worktree ") == 1  # only the bare entry itself
    tmp = entry.path / TMP_DIR_NAME
    assert not tmp.exists() or not any(tmp.iterdir())


def test_batch_merges_three_in_order(entry: Entry) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    entry.result("torca/2", "two.txt", "2\n")
    entry.result("torca/3", "three.txt", "3\n")

    result = build_batch(entry.path, "main", "b1", [(3, "torca/3"), (1, "torca/1"), (2, "torca/2")])

    assert result.ok
    assert result.changed
    assert result.branch == "torca/batch/b1"
    assert refs(entry.path)[BATCH_REF] == result.commit
    subjects = git(entry.path, "log", "--first-parent", "--format=%s|%an <%ae>", BATCH_REF)
    assert subjects.splitlines()[:3] == [
        "torca: ticket 2|torca <torca@localhost>",
        "torca: ticket 1|torca <torca@localhost>",
        "torca: ticket 3|torca <torca@localhost>",
    ]
    assert set(entry.ls(BATCH_REF)) == {"base.txt", "one.txt", "two.txt", "three.txt"}
    assert_no_worktree(entry)


def test_conflict_reported_no_ref_written(entry: Entry) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    entry.result("torca/2", "base.txt", "1\nTWO\n3\n")
    entry.result("torca/3", "base.txt", "1\nTHREE\n3\n")
    before = refs(entry.path)

    result = build_batch(entry.path, "main", "b1", [(1, "torca/1"), (2, "torca/2"), (3, "torca/3")])

    assert not result.ok
    assert result.conflict_ticket == 3
    assert result.files == ["base.txt"]
    assert refs(entry.path) == before
    assert BATCH_REF not in before
    assert_no_worktree(entry)


def test_rebuild_unchanged_keeps_ref(entry: Entry) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    entry.result("torca/2", "two.txt", "2\n")
    branches = [(1, "torca/1"), (2, "torca/2")]
    first = build_batch(entry.path, "main", "b1", branches)

    again = build_batch(entry.path, "main", "b1", branches)

    assert again.ok
    assert not again.changed
    assert again.commit == first.commit == refs(entry.path)[BATCH_REF]

    entry.result("torca/4", "four.txt", "4\n")
    grown = build_batch(entry.path, "main", "b1", [*branches, (4, "torca/4")])
    assert grown.ok
    assert grown.changed
    assert grown.commit != first.commit
    assert refs(entry.path)[BATCH_REF] == grown.commit
    assert "four.txt" in entry.ls(BATCH_REF)


def test_base_and_result_refs_untouched(entry: Entry) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    entry.result("torca/2", "two.txt", "2\n")
    before = refs(entry.path)
    head = (entry.path / "HEAD").read_text()

    result = build_batch(entry.path, "main", "b1", [(1, "torca/1"), (2, "torca/2")])

    after = refs(entry.path)
    assert result.ok
    assert after.pop(BATCH_REF) == result.commit
    assert after == before
    assert (entry.path / "HEAD").read_text() == head


def test_worktree_removed_on_error(entry: Entry) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    # A result branch with no history in common with main: git refuses to merge it, which is an
    # error, not a conflict.
    git(entry.work, "checkout", "-q", "--orphan", "torca/9")
    entry.commit(entry.work, "other.txt", "x\n")
    git(entry.work, "push", "-q", "origin", "HEAD:refs/heads/torca/9")
    before = refs(entry.path)

    with pytest.raises(CodeStoreError, match="ticket 9"):
        build_batch(entry.path, "main", "b1", [(1, "torca/1"), (9, "torca/9")])

    assert refs(entry.path) == before
    assert_no_worktree(entry)


@pytest.mark.parametrize("name", ["", "-x", ".x", "a/b", "a b", "a..b", "x" * 65, "x.lock"])
def test_bad_name_refused(entry: Entry, name: str) -> None:
    entry.result("torca/1", "one.txt", "1\n")
    before = refs(entry.path)
    with pytest.raises(CodeStoreError, match="invalid batch name"):
        build_batch(entry.path, "main", name, [(1, "torca/1")])
    assert refs(entry.path) == before


@pytest.mark.parametrize("branch", ["main", "other/1", "torca/batch/old", "torca/missing"])
def test_branch_outside_prefix_or_missing_refused(entry: Entry, branch: str) -> None:
    git(entry.path, "branch", "other/1", "main")
    git(entry.path, "branch", "torca/batch/old", "main")
    with pytest.raises(CodeStoreError):
        build_batch(entry.path, "main", "b1", [(1, branch)])
    assert BATCH_REF not in refs(entry.path)
    assert_no_worktree(entry)


def test_global_config_not_read(entry: Entry, tmp_path: Path) -> None:
    # A broken global config: every git command that read it would fail.
    entry.result("torca/1", "one.txt", "1\n")
    (tmp_path / "home" / ".gitconfig").write_text("[broken\n")
    result = build_batch(entry.path, "main", "b1", [(1, "torca/1")])
    assert result.ok


def test_commit_emails_lists_the_results_own_commits(entry: Entry) -> None:
    head = entry.result("torca/1", "one.txt", "1\n")
    found = commit_emails(entry.path, head, "main")
    assert found == [(head, "test@example.org", "test@example.org")]
    assert commit_emails(entry.path, "main", "main") == []
    assert_no_worktree(entry)


def test_push_base_fast_forwards_and_never_forces(entry: Entry, tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    entry.result("torca/1", "one.txt", "1\n")
    built = build_batch(entry.path, "main", "b1", [(1, "torca/1")])
    assert built.commit is not None
    assert push_base(entry.path, f"file://{origin}", "main", built.commit)
    assert git(origin, "rev-parse", "main").strip() == built.commit
    assert refs(entry.path)["refs/heads/main"] == built.commit

    # The forge's base moves elsewhere: the old candidate is no fast-forward and is refused.
    other = tmp_path / "other"
    git(tmp_path, "clone", "-q", str(origin), str(other))
    entry.commit(other, "else.txt", "x\n")
    git(other, "push", "-q", "origin", "HEAD:main")
    moved = git(origin, "rev-parse", "main").strip()
    entry.result("torca/2", "two.txt", "2\n")
    stale = build_batch(entry.path, "main", "b2", [(2, "torca/2")])
    assert stale.commit is not None
    assert push_base(entry.path, f"file://{origin}", "main", stale.commit) is False
    assert git(origin, "rev-parse", "main").strip() == moved


def test_push_base_refuses_a_credential_url_and_the_result_prefix(entry: Entry) -> None:
    with pytest.raises(CodeStoreError, match="credential"):
        push_base(entry.path, "https://user:secret@example.org/app.git", "main", "main")
    with pytest.raises(CodeStoreError, match="result prefix"):
        push_base(entry.path, "file:///nowhere", "torca/x", "main")
