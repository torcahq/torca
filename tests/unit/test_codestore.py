import fcntl
import json
import os
import shutil
import stat
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from torca.codestore import ASKPASS_NAME, MARKER_NAME, CodeStore, CodeStoreError, clone_url
from torca.config.secrets import SecretValue
from torca.host.process import ProcessHost, ProcessResult

GIT = shutil.which("git") or "git"
pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")


@pytest.fixture(autouse=True)
def isolated_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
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
    return dict(os.environ)


def git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=False, env=dict(os.environ)
    )
    if check and result.returncode != 0:
        raise AssertionError(f"git {args} failed: {result.stderr}")
    return result


def commit(work: Path, filename: str, content: str) -> str:
    (work / filename).write_text(content)
    git(work, "add", filename)
    git(work, "commit", "-q", "-m", f"change {filename}")
    return git(work, "rev-parse", "HEAD").stdout.strip()


def refs(bare: Path) -> dict[str, str]:
    out = git(bare, "for-each-ref", "--format=%(refname) %(objectname)").stdout
    pairs = (line.split(" ", 1) for line in out.splitlines())
    return {ref: sha for ref, sha in pairs}


class Origin:
    """A bare "origin" repository with a ``main`` branch, and a work clone to change it."""

    def __init__(self, tmp: Path) -> None:
        self.bare = tmp / "origin.git"
        git(tmp, "init", "-q", "--bare", "-b", "main", str(self.bare))
        self.work = tmp / "origin-work"
        git(tmp, "clone", "-q", str(self.bare), str(self.work))
        git(self.work, "checkout", "-q", "-b", "main")
        self.first = commit(self.work, "a.txt", "a\n")
        git(self.work, "push", "-q", "origin", "main")

    @property
    def url(self) -> str:
        return f"file://{self.bare}"

    def main(self) -> str:
        return git(self.bare, "rev-parse", "refs/heads/main").stdout.strip()


@pytest.fixture
def origin(tmp_path: Path) -> Origin:
    return Origin(tmp_path)


@pytest.fixture
def store(tmp_path: Path) -> CodeStore:
    return CodeStore(tmp_path / "repos", installation="test-install")


@pytest.fixture
def entry(store: CodeStore, origin: Origin) -> Path:
    path = store.ensure_entry("app", origin.url)
    store.refresh_base("app", "main")
    return path


def worker_clone(tmp: Path, entry: Path, dirname: str = "worker") -> Path:
    work = tmp / dirname
    git(tmp, "clone", "-q", clone_url(entry, None), str(work))
    return work


# ----------------------------------------------------------------------------------- entries


def test_ensure_entry_idempotent(store: CodeStore, origin: Origin, caplog: Any) -> None:
    path = store.ensure_entry("app", origin.url)
    assert path == store.root / "app.git"
    assert store.exists("app")
    hook = path / "hooks" / "pre-receive"
    marker = json.loads((path / MARKER_NAME).read_text())
    assert marker == {"installation": "test-install", "name": "app", "branch_prefix": "torca"}
    assert stat.S_IMODE(hook.stat().st_mode) == 0o755
    for key, value in (
        ("receive.denyDeletes", "true"),
        ("receive.denyNonFastForwards", "true"),
        ("core.logAllRefUpdates", "true"),
        ("remote.origin.url", origin.url),
    ):
        assert git(path, "config", "--get", key).stdout.strip() == value

    hook.write_text("#!/bin/sh\nexit 0\n")
    store.ensure_entry("app", origin.url)
    assert "refs/heads/torca/" in hook.read_text()
    assert git(path, "config", "--get-all", "remote.origin.url").stdout.strip() == origin.url

    caplog.set_level("INFO", logger="torca.codestore")
    store.ensure_entry("app", "https://github.com/example-org/app.git", branch_prefix="res")
    assert "origin of entry app changed" in caplog.text
    assert git(path, "config", "--get", "remote.origin.url").stdout.strip() == (
        "https://github.com/example-org/app.git"
    )
    assert json.loads((path / MARKER_NAME).read_text())["branch_prefix"] == "res"
    assert "refs/heads/res/" in hook.read_text()
    assert [e.name for e in store.list_entries()] == ["app"]
    info = store.list_entries()[0]
    assert info.origin == "https://github.com/example-org/app.git"
    assert info.marker["installation"] == "test-install"
    assert not list(path.glob(f".{MARKER_NAME}.*"))  # no temp file left


@pytest.mark.parametrize(
    "name", ["..", "../x", "a/b", ".hidden", "-x", "", "a b", "a..b", "x\n", "café"]
)
def test_bad_entry_name_refused(store: CodeStore, origin: Origin, name: str) -> None:
    with pytest.raises(CodeStoreError, match="invalid entry name"):
        store.ensure_entry(name, origin.url)
    with pytest.raises(CodeStoreError):
        store.entry_path(name)
    assert not store.root.exists() or not any(store.root.glob("*.git"))


def test_bad_branch_prefix_and_credential_origin_refused(store: CodeStore, origin: Origin) -> None:
    for prefix in ["", "a b", "x/../y", "'x", "/x", "x/"]:
        with pytest.raises(CodeStoreError, match="invalid branch prefix"):
            store.ensure_entry("app", origin.url, branch_prefix=prefix)
    with pytest.raises(CodeStoreError, match="credential"):
        store.ensure_entry("app", "https://user:secret-value@example.com/example-org/app.git")


# ----------------------------------------------------------------------------------- refresh


def test_refresh_base_fetches_under_the_entry_lock(
    store: CodeStore, origin: Origin, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two processes refreshing one entry take turns (git refuses a concurrent ref update)."""
    store.ensure_entry("app", origin.url)
    real_git = store._git
    held: list[bool] = []

    def git_spy(name: str, *args: str, **kwargs: Any) -> ProcessResult:
        if args and args[0] == "fetch":
            with open(store.root / ".app.fetch.lock", "a+b") as other:
                try:
                    fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    held.append(True)
                else:
                    fcntl.flock(other, fcntl.LOCK_UN)
                    held.append(False)
        return real_git(name, *args, **kwargs)

    monkeypatch.setattr(store, "_git", git_spy)
    assert store.refresh_base("app", "main") == origin.main()
    assert held == [True]
    # Released afterwards: another process can take it at once.
    with open(store.root / ".app.fetch.lock", "a+b") as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_refresh_base_fetches_base_only(store: CodeStore, origin: Origin) -> None:
    git(origin.work, "checkout", "-q", "-b", "feature")
    commit(origin.work, "f.txt", "f\n")
    git(origin.work, "push", "-q", "origin", "feature")
    git(origin.work, "tag", "v1")
    git(origin.work, "push", "-q", "origin", "v1")
    path = store.ensure_entry("app", origin.url)

    sha = store.refresh_base("app", "main")

    assert sha == origin.main()
    assert refs(path) == {"refs/heads/main": sha}
    assert git(path, "symbolic-ref", "HEAD").stdout.strip() == "refs/heads/main"

    git(origin.work, "checkout", "-q", "main")
    new = commit(origin.work, "b.txt", "b\n")
    git(origin.work, "push", "-q", "origin", "main")
    assert store.refresh_base("app", "main") == new

    with pytest.raises(CodeStoreError, match="result prefix"):
        store.refresh_base("app", "torca/1-x/r1")
    with pytest.raises(CodeStoreError):
        store.refresh_base("app", "missing")
    with pytest.raises(CodeStoreError, match="invalid base branch"):
        store.refresh_base("app", "--upload-pack=x")


def test_fetch_never_prunes_results(tmp_path: Path, store: CodeStore, origin: Origin) -> None:
    git(origin.work, "checkout", "-q", "-b", "old")
    commit(origin.work, "o.txt", "o\n")
    git(origin.work, "push", "-q", "origin", "old")
    path = store.ensure_entry("app", origin.url)
    store.refresh_base("app", "main")
    # The ``old`` branch was fetched into the entry by hand (as if a past refresh had done so).
    git(path, "fetch", "-q", "origin", "refs/heads/old:refs/heads/old")

    work = worker_clone(tmp_path, path)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    result = commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")

    # origin force-pushes main and deletes a branch.
    git(origin.work, "checkout", "-q", "main")
    git(origin.work, "commit", "-q", "--amend", "-m", "rewritten")
    git(origin.work, "push", "-q", "--force", "origin", "main")
    git(origin.work, "push", "-q", "origin", "--delete", "old")

    assert store.refresh_base("app", "main") == origin.main()
    after = refs(path)
    assert after["refs/heads/torca/1-x/r1"] == result
    assert "refs/heads/old" in after
    assert store.result_branches("app", "torca") == {"torca/1-x/r1": result}


# -------------------------------------------------------------------------------------- hook


def test_hook_refuses_non_prefix_ref(tmp_path: Path, entry: Path) -> None:
    work = worker_clone(tmp_path, entry)
    commit(work, "x.txt", "x\n")
    for refspec in ["HEAD:refs/heads/main", "HEAD:refs/heads/other", "HEAD:refs/heads/torcax/1"]:
        result = git(work, "push", "origin", refspec, check=False)
        assert result.returncode != 0
        assert "torca: refusing" in result.stderr
    git(work, "tag", "v9")
    result = git(work, "push", "origin", "refs/tags/v9", check=False)
    assert result.returncode != 0
    assert "torca: refusing refs/tags/v9" in result.stderr
    assert set(refs(entry)) == {"refs/heads/main"}


def test_hook_refuses_delete_and_force(tmp_path: Path, entry: Path) -> None:
    work = worker_clone(tmp_path, entry)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    first = commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")

    result = git(work, "push", "origin", "--delete", "torca/1-x/r1", check=False)
    assert result.returncode != 0
    result = git(work, "push", "origin", ":refs/heads/main", check=False)
    assert result.returncode != 0

    git(work, "commit", "-q", "--amend", "-m", "rewritten")
    result = git(work, "push", "--force", "origin", "torca/1-x/r1", check=False)
    assert result.returncode != 0
    assert refs(entry)["refs/heads/torca/1-x/r1"] == first
    assert "refs/heads/main" in refs(entry)


def test_hook_rejects_deletes_even_without_receive_setting(tmp_path: Path, entry: Path) -> None:
    git(entry, "config", "receive.denyDeletes", "false")
    work = worker_clone(tmp_path, entry)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    result = git(work, "push", "origin", "--delete", "torca/1-x/r1", check=False)
    assert result.returncode != 0
    assert "torca: refusing to delete refs/heads/torca/1-x/r1" in result.stderr


def test_hook_allows_new_and_fast_forward_result_branch(
    tmp_path: Path, store: CodeStore, entry: Path
) -> None:
    work = worker_clone(tmp_path, entry)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    second = commit(work, "r.txt", "r2\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    git(work, "push", "-q", "origin", "HEAD:refs/heads/torca/2-y/r1")

    assert store.result_branches("app", "torca") == {
        "torca/1-x/r1": second,
        "torca/2-y/r1": second,
    }
    assert store.has_branch("app", "torca/1-x/r1")
    assert store.has_branch("app", "refs/heads/torca/2-y/r1")
    assert not store.has_branch("app", "torca/3-z/r1")
    # core.logAllRefUpdates keeps a reflog of the result branch.
    assert (entry / "logs" / "refs" / "heads" / "torca" / "1-x" / "r1").is_file()


def test_hook_ignores_global_hooks_path(
    tmp_path: Path, store: CodeStore, entry: Path, isolated_git: dict[str, str]
) -> None:
    empty = tmp_path / "no-hooks"
    empty.mkdir()
    git(tmp_path, "config", "--global", "core.hooksPath", str(empty))
    work = worker_clone(tmp_path, entry)
    commit(work, "x.txt", "x\n")
    assert git(work, "push", "origin", "HEAD:refs/heads/other", check=False).returncode != 0


# -------------------------------------------------------------------------------------- push


def test_push_branch_exact_refspec_only(tmp_path: Path, store: CodeStore, entry: Path) -> None:
    work = worker_clone(tmp_path, entry)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    sha = commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    git(work, "push", "-q", "origin", "HEAD:refs/heads/torca/2-y/r1")
    git(entry, "tag", "v1", "refs/heads/main")

    target = tmp_path / "target.git"
    git(tmp_path, "init", "-q", "--bare", str(target))
    assert store.push_branch("app", f"file://{target}", "torca/1-x/r1", None) == sha
    assert refs(target) == {"refs/heads/torca/1-x/r1": sha}

    # A second push of the same commit is a no-op; a diverged target is refused (no force).
    assert store.push_branch("app", f"file://{target}", "torca/1-x/r1", None) == sha
    git(work, "checkout", "-q", "-b", "elsewhere", "main")
    commit(work, "e.txt", "e\n")
    git(work, "push", "-q", "--force", f"file://{target}", "HEAD:refs/heads/torca/1-x/r1")
    with pytest.raises(CodeStoreError, match="git push failed"):
        store.push_branch("app", f"file://{target}", "torca/1-x/r1", None)


def test_push_branch_refuses_outside_prefix(tmp_path: Path, store: CodeStore, entry: Path) -> None:
    target = tmp_path / "target.git"
    git(tmp_path, "init", "-q", "--bare", str(target))
    url = f"file://{target}"
    for branch in ["main", "torcax/1", "torca", "../torca/x", "-f"]:
        with pytest.raises(CodeStoreError):
            store.push_branch("app", url, branch, None)
    with pytest.raises(CodeStoreError, match="does not exist"):
        store.push_branch("app", url, "torca/9-missing/r1", None)
    with pytest.raises(CodeStoreError, match="outside the result prefix"):
        store.push_branch("app", url, "torca/1-x/r1", None, branch_prefix="res")
    with pytest.raises(CodeStoreError, match="credential"):
        store.push_branch(
            "app", "https://u:p4ssw0rd@example.com/example-org/app.git", "torca/1", None
        )
    assert refs(target) == {}


class RecordingHost(ProcessHost):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def run(self, cmd: Sequence[str], *, env: Mapping[str, str], **kwargs: Any) -> ProcessResult:
        self.calls.append(([str(c) for c in cmd], dict(env)))
        return super().run(cmd, env=env, **kwargs)


def test_token_only_via_askpass(tmp_path: Path, origin: Origin) -> None:
    host = RecordingHost()
    store = CodeStore(tmp_path / "repos", installation="test-install", process_host=host)
    token = SecretValue("tok-" + "x" * 30 + "-secret", "env:TEST_TOKEN")
    value = token.get_secret_value()
    path = store.ensure_entry("app", origin.url)
    store.refresh_base("app", "main", token)
    work = worker_clone(tmp_path, path)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    target = tmp_path / "target.git"
    git(tmp_path, "init", "-q", "--bare", str(target))
    store.push_branch("app", f"file://{target}", "torca/1-x/r1", token)

    askpass = store.root / ASKPASS_NAME
    assert stat.S_IMODE(askpass.stat().st_mode) == 0o700
    with_token = [(argv, env) for argv, env in host.calls if value in env.values()]
    assert [argv[2] for argv, _ in with_token] == ["-c", "-c"]
    assert {argv[4] for argv, _ in with_token} == {"fetch", "push"}
    for argv, env in host.calls:
        assert all(value not in a for a in argv)
        if value in env.values():
            assert env["GIT_ASKPASS"] == str(askpass)
            assert env["TORCA_GIT_TOKEN"] == value
            assert "credential.helper=" in argv
        else:
            assert "TORCA_GIT_TOKEN" not in env
    # The token is in no file of the store, the origin, the target or the user's home.
    for root in (store.root, origin.bare, target, Path(os.environ["HOME"])):
        for file in root.rglob("*"):
            if file.is_file():
                assert value.encode() not in file.read_bytes(), file
    assert value not in git(path, "config", "--list").stdout

    # The askpass helper prints the token from its own environment only.
    out = subprocess.run(  # noqa: S603 - the helper the store wrote
        [str(askpass), "Password for 'https://example.com': "],
        capture_output=True,
        text=True,
        check=True,
        env={"PATH": os.environ["PATH"], "TORCA_GIT_TOKEN": value},
    ).stdout
    assert out.strip() == value


def test_failure_message_is_redacted(tmp_path: Path, store: CodeStore) -> None:
    token = SecretValue("tok-" + "y" * 30 + "-secret", "env:TEST_TOKEN")
    value = token.get_secret_value()
    store.ensure_entry("app", f"file://{tmp_path}/missing-{value}.git")
    with pytest.raises(CodeStoreError) as raised:
        store.refresh_base("app", "main", token)
    assert value not in str(raised.value)


# ------------------------------------------------------------------------------- comparisons


def test_is_merged_ancestor_and_cherry(tmp_path: Path, store: CodeStore, origin: Origin) -> None:
    path = store.ensure_entry("app", origin.url)
    store.refresh_base("app", "main")
    work = worker_clone(tmp_path, path)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    git(work, "checkout", "-q", "-b", "torca/2-y/r1", "main")
    commit(work, "s.txt", "s\n")
    git(work, "push", "-q", "origin", "torca/2-y/r1")
    git(work, "checkout", "-q", "-b", "torca/3-z/r1", "main")
    commit(work, "t.txt", "t\n")
    git(work, "push", "-q", "origin", "torca/3-z/r1")

    assert not store.is_merged("app", "torca/1-x/r1", "main")
    assert "r.txt" in store.diff_stat("app", "torca/1-x/r1", "main")

    # r1 merged as-is (fast-forward), r2 cherry-picked (a squash merge of one commit), r3 not.
    git(origin.work, "pull", "-q", "--ff-only", str(path), "torca/1-x/r1")
    git(origin.work, "fetch", "-q", str(path), "torca/2-y/r1")
    git(origin.work, "cherry-pick", "FETCH_HEAD")
    git(origin.work, "push", "-q", "origin", "main")
    store.refresh_base("app", "main")

    assert store.is_merged("app", "torca/1-x/r1", "main")
    assert store.is_merged("app", "refs/heads/torca/2-y/r1", "main")
    assert not store.is_merged("app", "torca/3-z/r1", "main")
    with pytest.raises(CodeStoreError, match="does not exist"):
        store.is_merged("app", "torca/9-missing/r1", "main")


def test_behind_count(tmp_path: Path, store: CodeStore, origin: Origin, entry: Path) -> None:
    work = worker_clone(tmp_path, entry)
    git(work, "checkout", "-q", "-b", "torca/1-x/r1")
    commit(work, "r.txt", "r\n")
    git(work, "push", "-q", "origin", "torca/1-x/r1")
    assert store.behind("app", "torca/1-x/r1", "main") == 0

    git(origin.work, "checkout", "-q", "main")
    commit(origin.work, "b.txt", "b\n")
    commit(origin.work, "c.txt", "c\n")
    git(origin.work, "push", "-q", "origin", "main")
    store.refresh_base("app", "main")
    assert store.behind("app", "torca/1-x/r1", "main") == 2
    assert store.behind("app", "main", "torca/1-x/r1") == 1


def test_clone_url_forms(tmp_path: Path) -> None:
    path = tmp_path / "repos" / "app.git"
    assert clone_url(path, None) == f"file://{path}"
    assert clone_url(path, "torca@bridge.example.com") == f"ssh://torca@bridge.example.com{path}"
    assert clone_url(path, "bridge.example.com:2222") == f"ssh://bridge.example.com:2222{path}"
    rel = Path("relative/app.git")
    assert clone_url(rel, None) == f"file://{Path.cwd() / rel}"


def test_missing_entry_and_empty_store(store: CodeStore) -> None:
    assert store.list_entries() == []
    assert not store.exists("app")
    with pytest.raises(CodeStoreError, match="no entry"):
        store.result_branches("app", "torca")
    with pytest.raises(CodeStoreError, match="no entry"):
        store.refresh_base("app", "main")
