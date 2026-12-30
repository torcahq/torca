import json
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from torca.contracts.jobspec import CleanupPolicy, ContextRepo, GitSpec, JobSpec
from torca.host import workspace as workspace_mod
from torca.host.process import ProcessHost, ProcessResult
from torca.host.workspace import (
    LEFTOVERS_MESSAGE,
    BaseMissing,
    CredentialLeak,
    DeniedFile,
    Fenced,
    GitError,
    IdentityRefused,
    PushRefused,
    TransientGitError,
    Workspace,
    WorkspaceError,
    claude_project_slug,
    email_allowed,
    identity_env,
    job_dir_name,
    mirror_config_problem,
    mirror_git_dir,
)
from torca.model import JobPhase, Outcome

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and process groups"),
    pytest.mark.timeout(120),
]

TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
PREFIX = "torca"
BRANCH = "torca/42-fix-login/r1"
GIT = shutil.which("git") or "git"


# ----------------------------------------------------------------------------------------- helpers


def git_env(home: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "LANG": "C.UTF-8",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }


class Git:
    """Test-side git, outside the code under test."""

    def __init__(self, home: Path) -> None:
        home.mkdir(parents=True, exist_ok=True)
        self.env = git_env(home)

    def __call__(self, cwd: Path, *args: str) -> str:
        done = subprocess.run(  # noqa: S603 - fixed program, test input only
            [GIT, *args], cwd=cwd, env=self.env, capture_output=True, text=True, check=False
        )
        assert done.returncode == 0, f"git {args}: {done.stderr}"
        return done.stdout.strip()

    def commit(self, cwd: Path, name: str, content: str, message: str | None = None) -> str:
        path = cwd / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        self(cwd, "add", "--all")
        self(cwd, "commit", "-q", "-m", message or f"add {name}")
        return self(cwd, "rev-parse", "HEAD")


@pytest.fixture
def git(tmp_path: Path) -> Git:
    return Git(tmp_path / "test-home")


@pytest.fixture
def remote(tmp_path: Path, git: Git) -> dict[str, Any]:
    """A bare remote with branches main, trunk, stage, dev, feature/x and tag v1."""
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main")
    main0 = git.commit(seed, "README.md", "hello\n")
    git(seed, "tag", "v1")
    git.commit(seed, ".gitignore", "*.log\n")
    main = git(seed, "rev-parse", "HEAD")
    for name in ("trunk", "stage", "dev"):
        git(seed, "branch", name)
    git(seed, "checkout", "-q", "-b", "feature/x")
    feature = git.commit(seed, "feature.txt", "feature\n")
    git(seed, "checkout", "-q", "main")
    bare = tmp_path / "remote.git"
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare))
    return {"url": str(bare), "seed": seed, "main": main, "main0": main0, "feature": feature}


def make_spec(url: str, **over: Any) -> JobSpec:
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": "torca:a1b2:tickets:42:r1",
        "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": url, "base_branch": "main"},
        "branch": BRANCH,
        "prompt": "Fix it",
        "runner": {
            "name": "claude",
            "type": "claude_agent",
            "limits": {"timeout_s": 60, "max_turns": 5},
        },
        "publish": {"publisher": "github"},
        # The identity the test-side git commits with, as torca's would for an agent.
        "git": {"name": "test", "email": "test@example.org"},
    }
    data.update(over)
    return JobSpec.model_validate(data)


@pytest.fixture
def base_env(tmp_path: Path) -> dict[str, str]:
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8"}


@pytest.fixture
def new_ws(tmp_path: Path, remote: dict[str, Any], base_env: dict[str, str]):
    counter = iter(range(1, 1000))

    def make(**over: Any) -> Workspace:
        spec = make_spec(remote["url"], **over)
        return Workspace.create(tmp_path / f"scratch{next(counter)}", spec, base_env=base_env)

    return make


@pytest.fixture
def ws(new_ws) -> Workspace:
    return new_ws()


def remote_ref(git: Git, remote: dict[str, Any], name: str) -> str | None:
    out = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, "rev-parse", "--verify", "--quiet", f"refs/heads/{name}"],
        cwd=remote["url"],
        env=git.env,
        capture_output=True,
        text=True,
        check=False,
    )
    return out.stdout.strip() or None


def all_bytes(root: Path) -> list[tuple[Path, bytes]]:
    found = []
    for dirpath, _, files in os.walk(root):
        for f in files:
            p = Path(dirpath) / f
            if not p.is_symlink():
                found.append((p, p.read_bytes()))
    return found


def push_kwargs(**over: Any) -> dict[str, Any]:
    kw: dict[str, Any] = {
        "fence": lambda: True,
        "branch_prefix": PREFIX,
        "push_to": None,
        "base_branch": "main",
    }
    kw.update(over)
    return kw


# -------------------------------------------------------------------------------------- layout


def test_create_layout_and_meta(ws: Workspace):
    for name in ("repo", "home", "tmp", "out", "logs"):
        assert (ws.root / name).is_dir()
    assert ws.root.parent.name == "jobs"
    assert ws.root.name == job_dir_name(ws.spec.job_key)
    assert ws.askpass.parent == ws.root
    assert not ws.askpass.is_relative_to(ws.repo)
    meta = ws.read_meta()
    assert meta["phase"] == "preparing"
    assert meta["pgid"] is None
    assert meta["job_key"] == ws.spec.job_key
    assert meta["spec"]["branch"] == BRANCH
    ws.record_pgid(4242)
    ws.set_phase(JobPhase.AGENT_RUNNING)
    meta = ws.read_meta()
    assert (meta["pgid"], meta["phase"]) == (4242, "agent_running")


def test_create_refuses_existing_workspace(tmp_path: Path, remote, base_env):
    spec = make_spec(remote["url"])
    Workspace.create(tmp_path, spec, base_env=base_env)
    with pytest.raises(WorkspaceError, match="already exists"):
        Workspace.create(tmp_path, spec, base_env=base_env)


def test_job_dir_name_is_safe_and_unique():
    a = job_dir_name("torca:a1:tickets:a/b:r1")
    b = job_dir_name("torca:a1:tickets:a-b:r1")
    assert a != b
    assert "/" not in a
    assert ":" not in a


def test_askpass_prints_token_from_its_env_only(ws: Workspace):
    env = {"PATH": os.environ["PATH"], "TORCA_GIT_TOKEN": TOKEN}
    out = subprocess.run(  # noqa: S603 - the helper under test
        [str(ws.askpass), "Password for 'https://example.org': "],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip() == TOKEN
    user = subprocess.run(  # noqa: S603 - the helper under test
        [str(ws.askpass), "Username for 'https://example.org': "],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert user.stdout.strip() == "x-access-token"
    assert TOKEN not in ws.askpass.read_text()


# --------------------------------------------------------------------------------------- clone


def test_clone_of_a_missing_base_names_the_branch(ws: Workspace, remote):
    with pytest.raises(BaseMissing, match="release/9") as raised:
        ws.clone(remote["url"], TOKEN, "release/9")
    assert raised.value.branch == "release/9"
    assert isinstance(raised.value, GitError)  # not a network error: the clone is not retried


def test_clone_no_credentials_persisted(ws: Workspace, remote, git: Git):
    start = ws.clone(remote["url"], TOKEN, "main")
    assert start == remote["main"]
    assert git(ws.repo, "rev-parse", "--abbrev-ref", "HEAD") == BRANCH
    assert git(ws.repo, "config", "remote.origin.url") == remote["url"]
    # A grep of the whole job directory (clone, logs, meta, helper) finds no token.
    leaks = [p for p, data in all_bytes(ws.root) if TOKEN.encode() in data]
    assert leaks == []
    ws.check_no_credentials(TOKEN)

    config = ws.repo / ".git" / "config"
    clean = config.read_text()
    for planted in (
        '[remote "x"]\n\turl = https://x-access-token:' + TOKEN + "@example.org/r.git\n",
        '[remote "x"]\n\turl = https://' + TOKEN + "@example.org/r.git\n",
        "[http]\n\textraheader = AUTHORIZATION: basic FAKE\n",
        "[credential]\n\thelper = store\n",
        "[user]\n\tnote = " + TOKEN + "\n",
    ):
        config.write_text(clean + planted)
        with pytest.raises(CredentialLeak):
            ws.check_no_credentials(TOKEN)
    # An SSH URL with the usual user name is not a credential.
    config.write_text(clean + '[remote "y"]\n\turl = ssh://git@example.org/r.git\n')
    ws.check_no_credentials(TOKEN)


def test_clone_raises_credential_leak_when_config_holds_one(ws: Workspace, remote, monkeypatch):
    original = Workspace._git

    def planting(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if args and args[0] == "clone":
            with (self.repo / ".git" / "config").open("a") as f:
                f.write("[http]\n\textraheader = AUTHORIZATION: bearer FAKE\n")
        return result

    monkeypatch.setattr(Workspace, "_git", planting)
    with pytest.raises(CredentialLeak):
        ws.clone(remote["url"], TOKEN, "main")


def test_clone_uses_mirror_when_present(tmp_path: Path, new_ws, remote, git: Git):
    mirror = tmp_path / "cache" / "git" / "local" / "web.git"
    mirror.parent.mkdir(parents=True)
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(mirror))
    # A commit the mirror does not have yet: the best-effort fetch brings it in first.
    work = tmp_path / "work"
    git(tmp_path, "clone", "-q", remote["url"], str(work))
    newer = git.commit(work, "new.txt", "new\n")
    git(work, "push", "-q", "origin", "main")

    ws = new_ws()
    assert ws.clone(remote["url"], TOKEN, "main", mirror=mirror) == newer
    assert git(mirror, "rev-parse", "refs/heads/main") == newer
    log_text = (ws.logs / "git.log").read_text()
    assert f"--reference-if-able {mirror.resolve()} --dissociate" in log_text
    # --dissociate: no alternates left, so the clone works without the mirror.
    assert not (ws.repo / ".git" / "objects" / "info" / "alternates").exists()
    shutil.rmtree(mirror)
    git(ws.repo, "fsck", "--no-progress")
    assert git(ws.repo, "log", "--format=%H", "-1") == newer

    # Without a mirror (missing path) it still clones.
    plain = new_ws()
    assert plain.clone(remote["url"], None, "main", mirror=tmp_path / "missing.git") == newer
    assert "--reference-if-able" not in (plain.logs / "git.log").read_text()


def test_mirror_refresh_fetches_the_clone_url_not_the_mirror_origin(
    tmp_path: Path, new_ws, remote, git: Git
):
    """The token goes only to the checked clone URL, whatever the mirror's own remote says."""
    mirror = tmp_path / "web.git"
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(mirror))
    git(mirror, "remote", "set-url", "origin", str(tmp_path / "elsewhere.git"))
    work = tmp_path / "work"
    git(tmp_path, "clone", "-q", remote["url"], str(work))
    newer = git.commit(work, "new.txt", "new\n")
    git(work, "push", "-q", "origin", "main")

    ws = new_ws()
    assert ws.clone(remote["url"], TOKEN, "main", mirror=mirror) == newer
    assert git(mirror, "rev-parse", "refs/heads/main") == newer
    log_text = (ws.logs / "git.log").read_text()
    assert "elsewhere.git" not in log_text


def test_mirror_with_url_rewrite_is_not_refreshed(tmp_path: Path, new_ws, remote, git: Git):
    mirror = tmp_path / "web.git"
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(mirror))
    git(mirror, "config", f"url.{tmp_path}/evil.git.insteadOf", remote["url"])
    before = git(mirror, "rev-parse", "refs/heads/main")
    work = tmp_path / "work"
    git(tmp_path, "clone", "-q", remote["url"], str(work))
    newer = git.commit(work, "new.txt", "new\n")
    git(work, "push", "-q", "origin", "main")

    ws = new_ws()
    assert ws.clone(remote["url"], TOKEN, "main", mirror=mirror) == newer  # clone still fetches
    assert git(mirror, "rev-parse", "refs/heads/main") == before  # mirror left alone
    assert "evil.git" not in (ws.logs / "git.log").read_text()


def test_clone_mirror_fetch_failure_is_best_effort(tmp_path: Path, ws: Workspace, remote, git):
    mirror = tmp_path / "broken.git"
    git(tmp_path, "init", "-q", "--bare", str(mirror))  # no remote: the fetch fails
    assert ws.clone(remote["url"], None, "main", mirror=mirror) == remote["main"]


def test_start_ref_checked_out(new_ws, remote, git: Git):
    for start_ref, expected in (
        ("feature/x", remote["feature"]),
        ("refs/heads/feature/x", remote["feature"]),
        ("v1", remote["main0"]),
        (remote["main0"], remote["main0"]),
        (None, remote["main"]),
    ):
        ws = new_ws()
        assert ws.clone(remote["url"], None, "main", start_ref=start_ref) == expected
        assert git(ws.repo, "rev-parse", "HEAD") == expected
        assert git(ws.repo, "rev-parse", "--abbrev-ref", "HEAD") == BRANCH
        assert ws.read_meta()["base_commit"] == expected
    with pytest.raises(GitError, match="start_ref"):
        new_ws().clone(remote["url"], None, "main", start_ref="no-such-branch")
    with pytest.raises(GitError, match="base branch"):
        new_ws().clone(remote["url"], None, "no-such-base")


def test_clone_network_failure_is_transient(ws: Workspace):
    with pytest.raises(TransientGitError):
        ws.clone("http://127.0.0.1:9/r.git", TOKEN, "main")


def test_clone_refuses_url_with_credentials(ws: Workspace):
    with pytest.raises(CredentialLeak):
        ws.clone("https://user:" + TOKEN + "@example.org/r.git", None, "main")


# -------------------------------------------------------------------------------------- result


def test_leftovers_committed(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    assert not ws.head_changed()
    assert ws.commit_leftovers() is False
    (ws.repo / "README.md").write_text("changed\n")
    (ws.repo / "src").mkdir()
    (ws.repo / "src" / "new.py").write_text("x = 1\n")
    (ws.repo / "debug.log").write_text("ignored\n")
    assert ws.commit_leftovers() is True
    assert git(ws.repo, "log", "-1", "--format=%s") == LEFTOVERS_MESSAGE
    assert git(ws.repo, "show", "--name-only", "--format=", "HEAD").splitlines() == [
        "README.md",
        "src/new.py",
    ]
    assert ws.head_changed()
    assert ws.head_changed(remote["main"])
    assert git(ws.repo, "status", "--porcelain") == ""
    assert (ws.repo / "debug.log").exists()  # ignored files stay uncommitted
    assert ws.commit_leftovers() is False


def test_head_changed_by_agent_commit(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, "a.txt", "a\n")
    assert ws.head_changed()
    assert ws.commit_leftovers() is False


def test_write_diff_patch(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, "a.txt", "alpha\n")
    patch = ws.write_diff_patch()
    assert patch == ws.out / "diff.patch"
    text = patch.read_text()
    assert "a.txt" in text
    assert "+alpha" in text


# ---------------------------------------------------------------------------------------- push


PUSH_CASES = [
    # (id, ref, push_to, base_branch, start_ref, allowed)
    ("prefix", "torca/42-fix-login/r1", None, "main", None, True),
    ("prefix-refs-heads", "refs/heads/torca/42/r2", None, "main", None, True),
    ("push-to-ff", "feature/x", "feature/x", "main", "feature/x", True),
    ("push-to-non-ff", "feature/x", "feature/x", "main", None, False),
    ("push-to-missing", "fix/none", "fix/none", "main", None, False),
    ("main", "main", None, "main", None, False),
    ("main-as-push-to", "main", "main", "trunk", None, False),
    ("refs-heads-main", "refs/heads/main", None, "trunk", None, False),
    ("stage", "stage", "stage", "main", None, False),
    ("dev", "dev", "dev", "main", None, False),
    ("base-branch", "trunk", None, "trunk", None, False),
    ("base-branch-as-push-to", "trunk", "trunk", "trunk", None, False),
    ("other", "feature/y", None, "main", None, False),
    ("other-with-push-to", "feature/y", "feature/x", "main", None, False),
    ("prefix-without-slash", "torcax/1", None, "main", None, False),
    ("bare-prefix", "torca", None, "main", None, False),
    ("invalid-name", "torca/a..b", None, "main", None, False),
]


@pytest.mark.parametrize(
    ("ref", "push_to", "base_branch", "start_ref", "allowed"),
    [c[1:] for c in PUSH_CASES],
    ids=[c[0] for c in PUSH_CASES],
)
def test_push_refusal_rules(
    new_ws, remote, git: Git, ref, push_to, base_branch, start_ref, allowed
):
    ws = new_ws()
    ws.clone(remote["url"], TOKEN, "main", start_ref=start_ref)
    head = git.commit(ws.repo, "change.txt", "change\n")
    name = ref.removeprefix("refs/heads/")
    before = remote_ref(git, remote, name)
    kw = push_kwargs(push_to=push_to, base_branch=base_branch)
    if allowed:
        assert ws.push(ref, TOKEN, **kw) == head
        assert remote_ref(git, remote, name) == head
    else:
        with pytest.raises(PushRefused):
            ws.push(ref, TOKEN, **kw)
        assert remote_ref(git, remote, name) == before


def test_push_never_forces_prefix_ref(new_ws, remote, git: Git):
    first = new_ws()
    first.clone(remote["url"], None, "main")
    git.commit(first.repo, "one.txt", "1\n")
    first.push(BRANCH, None, **push_kwargs())
    pushed = remote_ref(git, remote, BRANCH)

    second = new_ws()
    second.clone(remote["url"], None, "main")
    git.commit(second.repo, "two.txt", "2\n")
    with pytest.raises(PushRefused):
        second.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == pushed
    assert "--force" not in (second.logs / "git.log").read_text()


def test_push_network_failure_is_transient(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, "a.txt", "a\n")
    git(ws.repo, "remote", "set-url", "origin", "http://127.0.0.1:9/r.git")
    with pytest.raises(TransientGitError):
        ws.push(BRANCH, TOKEN, **push_kwargs())


def test_deny_glob_blocks_push(new_ws, remote, git: Git):
    for path in (".env", "config/.env.local", "keys/id_rsa", "certs/server.pem"):
        ws = new_ws()
        ws.clone(remote["url"], None, "main")
        git.commit(ws.repo, path, "SECRET=FAKE\n")
        with pytest.raises(DeniedFile) as err:
            ws.push(BRANCH, None, **push_kwargs())
        assert err.value.paths == [path]
        assert remote_ref(git, remote, BRANCH) is None
    # A project that allows such files passes no globs.
    ws.push(BRANCH, None, **push_kwargs(), deny_globs=())
    assert remote_ref(git, remote, BRANCH) == ws.head()


# ------------------------------------------------------------------------------- commit identity

BOT = {"name": "example-bot", "email": "bot@example.org"}


def commit_as(git: Git, cwd: Path, name: str, **identity: str) -> str:
    """Commit ``name`` with the test-side git, overriding ``GIT_<AUTHOR|COMMITTER>_<NAME|EMAIL>``
    with ``identity`` (``author_email="x@example.com"``)."""
    (cwd / name).write_text(name + "\n")
    env = {**git.env, **{f"GIT_{k.upper()}": v for k, v in identity.items()}}
    for args in (("add", "--all"), ("commit", "-q", "-m", f"add {name}")):
        done = subprocess.run(  # noqa: S603 - fixed program, test input only
            [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
        )
        assert done.returncode == 0, done.stderr
    return git(cwd, "rev-parse", "HEAD")


def idents(git: Git, cwd: Path, rev: str = "HEAD") -> str:
    return git(cwd, "log", "-1", "--format=%an <%ae> / %cn <%ce>", rev)


def test_clone_and_agent_commits_carry_the_identity(new_ws, remote, git: Git, tmp_path: Path):
    ws = new_ws(git=BOT)
    ws.clone(remote["url"], None, "main")
    assert git(ws.repo, "config", "--local", "user.name") == "example-bot"
    assert git(ws.repo, "config", "--local", "user.email") == "bot@example.org"

    # A fake agent: no identity of its own beyond the job's environment and the clone's config.
    (ws.repo / "agent.txt").write_text("agent\n")
    agent_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(ws.home),
        "GIT_CONFIG_NOSYSTEM": "1",
        **identity_env(ws.spec.git),
    }
    for args in (("add", "agent.txt"), ("commit", "-q", "-m", "agent work")):
        subprocess.run([GIT, *args], cwd=ws.repo, env=agent_env, check=True)  # noqa: S603
    expected = "example-bot <bot@example.org> / example-bot <bot@example.org>"
    assert idents(git, ws.repo) == expected

    # A tool that drops the environment still gets the clone's own config.
    bare_env = {k: v for k, v in agent_env.items() if not k.startswith("GIT_AUTHOR")}
    bare_env = {k: v for k, v in bare_env.items() if not k.startswith("GIT_COMMITTER")}
    (ws.repo / "tool.txt").write_text("tool\n")
    for args in (("add", "tool.txt"), ("commit", "-q", "-m", "tool work")):
        subprocess.run([GIT, *args], cwd=ws.repo, env=bare_env, check=True)  # noqa: S603
    assert idents(git, ws.repo) == expected

    # torca's own commit of leftover changes.
    (ws.repo / "left.txt").write_text("left\n")
    assert ws.commit_leftovers()
    assert idents(git, ws.repo) == expected
    ws.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == ws.head()


def test_default_identity_without_config(ws: Workspace, remote, git: Git):
    plain = ws.spec.model_copy(update={"git": GitSpec()})
    ws.spec = plain
    ws.clone(remote["url"], None, "main")
    assert git(ws.repo, "config", "--local", "user.email") == workspace_mod.GIT_IDENTITY[1]
    assert identity_env(plain.git)["GIT_COMMITTER_NAME"] == workspace_mod.GIT_IDENTITY[0]


@pytest.mark.parametrize(
    "foreign",
    [
        {"author_email": "someone@example.com"},
        {"committer_email": "someone@example.com"},
        {"author_name": "Someone", "author_email": "", "committer_email": "someone@example.com"},
    ],
    ids=["author", "committer-only", "both"],
)
def test_foreign_identity_refused_before_push(new_ws, remote, git: Git, foreign: dict[str, str]):
    ws = new_ws(git=BOT)
    ws.clone(remote["url"], None, "main")
    commit_as(
        git, ws.repo, "ok.txt", author_email="bot@example.org", committer_email="bot@example.org"
    )
    commit_as(git, ws.repo, "foreign.txt", **foreign)
    fenced: list[bool] = []

    def fence() -> bool:
        fenced.append(True)
        return True

    with pytest.raises(IdentityRefused) as err:
        ws.push(BRANCH, None, **push_kwargs(fence=fence))
    assert str(err.value) == "identity_refused: 1 commit(s)"
    assert err.value.count == 1
    assert isinstance(err.value, PushRefused)
    assert "@" not in str(err.value)
    assert remote_ref(git, remote, BRANCH) is None
    assert fenced == []  # refused before the fencing check, so before the push
    assert ws.repo.is_dir()


def test_identity_refusal_counts_commits(new_ws, remote, git: Git):
    ws = new_ws(git=BOT)
    ws.clone(remote["url"], None, "main")
    for n in range(2):
        commit_as(git, ws.repo, f"f{n}.txt", author_email="someone@example.com")
    with pytest.raises(IdentityRefused, match=r"^identity_refused: 2 commit\(s\)$"):
        ws.check_identity()


def test_allowed_globs_pass(new_ws, remote, git: Git):
    ws = new_ws(git={**BOT, "allowed_emails": ["*@users.noreply.github.com"]})
    ws.clone(remote["url"], None, "main")
    commit_as(
        git, ws.repo, "a.txt",
        author_email="12345+Someone@Users.Noreply.GitHub.com",
        committer_email="bot@example.org",
    )  # fmt: skip
    ws.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == ws.head()


def test_commits_already_on_the_remote_are_not_checked(new_ws, remote, git: Git):
    # feature/x on the remote was made by test@example.org, which the job may not use; merging it
    # publishes no new foreign commit.
    ws = new_ws(git=BOT)
    ws.clone(remote["url"], None, "main")
    agent = {**identity_env(ws.spec.git)}
    env = {**git.env, **agent}
    subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, "merge", "-q", "--no-ff", "-m", "merge feature", "origin/feature/x"],
        cwd=ws.repo, env=env, check=True,
    )  # fmt: skip
    ws.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == ws.head()


def test_email_allowed():
    spec = GitSpec(email="bot@example.org", allowed_emails=["*@example.com"])
    assert email_allowed("BOT@example.org", spec)
    assert email_allowed("a@example.com", spec)
    assert not email_allowed("a@example.com.evil", spec)
    assert not email_allowed("", spec)
    # The default allows exactly the identity's e-mail.
    default = GitSpec()
    assert email_allowed("torca@localhost", default)
    assert not email_allowed("user@host.localdomain", default)


def test_check_deny_globs_only_added_files(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, "README.md", "edited\n")
    git.commit(ws.repo, "docs/keys.md", "x\n")
    ws.check_deny_globs(None, ["*.key", "README*"])  # README.md is modified, not added
    with pytest.raises(DeniedFile):
        ws.check_deny_globs(remote["main"], ["docs/*.md"])


def test_fence_false_prevents_push(ws: Workspace, remote, git: Git):
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, "a.txt", "a\n")
    calls: list[bool] = []

    def fence() -> bool:
        calls.append(True)
        return False

    with pytest.raises(Fenced):
        ws.push(BRANCH, None, **push_kwargs(fence=fence))
    assert calls == [True]
    assert remote_ref(git, remote, BRANCH) is None


def test_fence_not_called_when_rules_refuse(ws: Workspace, remote):
    ws.clone(remote["url"], None, "main")
    called: list[bool] = []

    def fence() -> bool:
        called.append(True)
        return True

    with pytest.raises(PushRefused):
        ws.push("main", None, **push_kwargs(fence=fence))
    assert called == []


# -------------------------------------------------------------------------------- context repos


def test_context_repo_excluded_and_guarded(tmp_path: Path, ws: Workspace, remote, git: Git):
    docs_seed = tmp_path / "docs-seed"
    docs_seed.mkdir()
    git(docs_seed, "init", "-q", "-b", "main")
    git.commit(docs_seed, "SPEC.md", "private\n")
    docs = tmp_path / "docs.git"
    git(tmp_path, "clone", "-q", "--bare", str(docs_seed), str(docs))

    ws.clone(remote["url"], None, "main")
    ws.clone_context_repos(
        [ContextRepo(url=str(docs), dest=".spec"), ContextRepo(url=str(docs), dest="a/b")],
        TOKEN,
    )
    assert (ws.repo / ".spec" / "SPEC.md").read_text() == "private\n"
    assert (ws.repo / "a" / "b" / "SPEC.md").exists()
    exclude = (ws.repo / ".git" / "info" / "exclude").read_text().splitlines()
    assert "/.spec/" in exclude
    assert "/a/b/" in exclude
    assert git(ws.repo, "status", "--porcelain") == ""

    # The agent's leftover changes never pick the context repo up.
    (ws.repo / ".spec" / "SPEC.md").write_text("edited by the agent\n")
    (ws.repo / "work.txt").write_text("work\n")
    assert ws.commit_leftovers()
    assert git(ws.repo, "show", "--name-only", "--format=", "HEAD") == "work.txt"
    ws.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == ws.head()

    # A commit that touches the context repo's dest is refused.
    git(ws.repo, "add", "-f", ".spec")  # the nested clone, as a gitlink
    git(ws.repo, "commit", "-q", "-m", "leak")
    pushed = remote_ref(git, remote, BRANCH)
    with pytest.raises(PushRefused, match="context"):
        ws.push(BRANCH, None, **push_kwargs())
    assert remote_ref(git, remote, BRANCH) == pushed


def test_context_repo_from_spec_guarded_without_clone(new_ws, remote, git: Git):
    ws = new_ws(context_repos=[{"url": "git@example.org:example-org/docs.git", "dest": ".spec"}])
    ws.clone(remote["url"], None, "main")
    git.commit(ws.repo, ".spec/notes.md", "x\n")
    with pytest.raises(PushRefused):
        ws.push(BRANCH, None, **push_kwargs())


# ------------------------------------------------------------------------------------ after job


class SpyHost(ProcessHost):
    def __init__(self, **kw: Any) -> None:
        super().__init__(**kw)
        self.timeouts: list[float | None] = []

    def run(self, cmd, *, timeout_s, **kw) -> ProcessResult:
        self.timeouts.append(timeout_s)
        return super().run(cmd, timeout_s=timeout_s, **kw)


def test_after_job_runs_with_job_env(tmp_path: Path, ws: Workspace, base_env, monkeypatch, caplog):
    seen = tmp_path / "seen.txt"
    host = SpyHost(term_grace_s=0.5)
    commands = [
        f'echo "$TORCA_JOB_ID $TORCA_JOB_SLOT $HOME" > {seen}',
        "exit 3",
        f"echo second >> {seen}",
    ]
    with caplog.at_level(logging.WARNING, logger="torca.host.workspace"):
        results = ws.run_after_job(commands, {**base_env, "HOME": str(ws.home)}, host, slot=1)
    assert seen.read_text().splitlines() == [f"{ws.spec.job_key} 1 {ws.home}", "second"]
    assert host.timeouts == [60.0, 60.0, 60.0]
    assert [r.exit_code for r in results if r] == [0, 3, 0]
    assert "exit 3" in caplog.text

    # A hanging command is killed at the timeout (shortened here) and logged; nothing is raised.
    monkeypatch.setattr(workspace_mod, "AFTER_JOB_TIMEOUT_S", 0.5)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="torca.host.workspace"):
        (hung,) = ws.run_after_job(["sleep 600"], base_env, host)
    assert hung is not None
    assert hung.timed_out
    assert "timed out" in caplog.text
    assert "timeout after 0.5 s" in (ws.logs / "after_job.log").read_text()


def test_after_job_never_raises(ws: Workspace, base_env, caplog):
    class Broken(ProcessHost):
        def run(self, *a: Any, **kw: Any) -> ProcessResult:
            raise OSError("cannot start")

    with caplog.at_level(logging.WARNING, logger="torca.host.workspace"):
        assert ws.run_after_job(["true", "true"], base_env, Broken()) == [None, None]
    assert "could not run" in caplog.text


# ------------------------------------------------------------------------------------- clean-up


def _fill_rebuildable(ws: Workspace, outside: Path) -> None:
    (ws.repo / "a" / "b" / "node_modules" / "pkg").mkdir(parents=True)
    (ws.repo / "a" / "b" / "node_modules" / "pkg" / "x.js").write_text("x")
    ro = ws.repo / "node_modules" / "ro"
    ro.mkdir(parents=True)
    (ro / "f").write_text("f")
    ro.chmod(0o500)
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    (ws.repo / ".venv").symlink_to(outside)
    (ws.home / ".cache").mkdir()
    (ws.tmp / "t").write_text("t")


def test_cleanup_stage1(tmp_path: Path, new_ws, remote, git: Git):
    policy = CleanupPolicy(rebuildable=["node_modules", ".venv"])

    kept = new_ws()
    kept.clone(remote["url"], None, "main")
    git.commit(kept.repo, "a.txt", "alpha\n")
    _fill_rebuildable(kept, tmp_path / "outside")
    kept.cleanup_stage1(Outcome.TASK_FAILED, policy)
    assert kept.repo.is_dir()
    assert (kept.repo / "a" / "b").is_dir()
    assert not (kept.repo / "a" / "b" / "node_modules").exists()
    assert not (kept.repo / "node_modules").exists()
    assert not (kept.repo / ".venv").exists()
    assert (tmp_path / "outside" / "keep.txt").exists()  # the symlink target is left alone
    assert not kept.home.exists()
    assert not kept.tmp.exists()
    assert "+alpha" in (kept.out / "diff.patch").read_text()
    assert (kept.logs / "git.log").exists()
    assert kept.read_meta()["outcome"] == "task_failed"

    gone = new_ws()
    gone.clone(remote["url"], None, "main")
    git.commit(gone.repo, "b.txt", "beta\n")
    gone.write_diff_patch()
    gone.cleanup_stage1(Outcome.SUCCESS, policy)
    assert not gone.repo.exists()
    assert not gone.home.exists()
    assert not gone.tmp.exists()
    assert "+beta" in (gone.out / "diff.patch").read_text()
    assert gone.meta_path.exists()


def test_cleanup_stage1_before_clone_and_transcript(tmp_path: Path, ws: Workspace):
    user_home = tmp_path / "user-home"
    transcript = user_home / ".claude" / "projects" / claude_project_slug(ws.repo.resolve())
    transcript.mkdir(parents=True)
    (transcript / "session.jsonl").write_text("{}\n")
    other = user_home / ".claude" / "projects" / "-other-project"
    other.mkdir()
    ws.cleanup_stage1(Outcome.INFRA_FAILURE, CleanupPolicy(), keep_home=True, user_home=user_home)
    assert not transcript.exists()
    assert other.exists()
    assert not (ws.out / "diff.patch").exists()  # no clone, no patch
    assert ws.repo.is_dir()
    assert json.loads(ws.meta_path.read_text())["outcome"] == "infra_failure"


def test_claude_project_slug():
    assert claude_project_slug(Path("/srv/jobs/a_b.c/repo")) == "-srv-jobs-a-b-c-repo"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("http.sslVerify", "false"),
        ("core.sshCommand", "ssh -o ProxyCommand=nc"),
        ("http.proxy", "http://proxy.invalid:3128"),
        ("include.path", "other.gitconfig"),
    ],
)
def test_mirror_with_unknown_config_key_is_not_refreshed(
    tmp_path: Path, new_ws, remote, git: Git, key: str, value: str
):
    """Only known-safe keys may sit in a mirror that is fetched with the token."""
    mirror = tmp_path / "web.git"
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(mirror))
    git(mirror, "config", key, value)
    assert mirror_config_problem(mirror) == f"its config sets {key.lower()}"
    ws = new_ws()
    ws.clone(remote["url"], TOKEN, "main", mirror=mirror)
    assert (
        " fetch "
        not in (ws.logs / "git.log").read_text().replace("\n", " ").split("--reference-if-able")[0]
    )


def test_mirror_git_dir_refuses_gitfile_and_non_repos(tmp_path: Path, remote, git: Git):
    bare = tmp_path / "web.git"
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(bare))
    assert mirror_git_dir(bare) == bare
    work = tmp_path / "work"
    git(tmp_path, "clone", "-q", remote["url"], str(work))
    assert mirror_git_dir(work) == work / ".git"
    linked = tmp_path / "linked"
    linked.mkdir()
    (linked / ".git").write_text(f"gitdir: {bare}\n")
    assert mirror_git_dir(linked) is None
    shared = tmp_path / "shared.git"
    git(tmp_path, "clone", "-q", "--mirror", remote["url"], str(shared))
    (shared / "commondir").write_text(f"{tmp_path / 'other.git'}\n")  # config would come from there
    assert mirror_git_dir(shared) is None
    plain = tmp_path / "plain"
    plain.mkdir()
    (plain / "config").write_text("[core]\n")
    assert mirror_git_dir(plain) is None


# ------------------------------------------------------------------------- protected branches


def _publish(**over: Any) -> dict[str, Any]:
    return {"publisher": "github", **over}


def _clone_refusing(new_ws, remote, git: Git, ref: str, *, publish: dict[str, Any], **kw) -> None:
    ws = new_ws(publish=publish)
    ws.clone(remote["url"], TOKEN, "main")
    git.commit(ws.repo, "change.txt", "change\n")
    with pytest.raises(PushRefused):
        ws.push(ref, TOKEN, **push_kwargs(push_to=ref, **kw))


def test_the_remote_default_branch_is_never_pushed_to(tmp_path: Path, new_ws, remote, git: Git):
    git(Path(remote["url"]), "symbolic-ref", "HEAD", "refs/heads/trunk")
    # No setting names trunk, and the ticket's base is another branch.
    _clone_refusing(
        new_ws, remote, git, "trunk", publish=_publish(protected_branches=[]), base_branch="dev"
    )


def test_a_name_and_a_glob_of_protected_branches_are_refused(new_ws, remote, git: Git):
    git(remote["seed"], "branch", "release/2")
    git(remote["seed"], "push", "-q", remote["url"], "release/2")
    publish = _publish(protected_branches=["refs/heads/stage", "release/*"])
    _clone_refusing(new_ws, remote, git, "stage", publish=publish)
    _clone_refusing(new_ws, remote, git, "release/2", publish=publish)


def test_a_spec_without_the_field_keeps_the_three_old_names(new_ws, remote, git: Git):
    for name in ("main", "stage", "dev"):
        _clone_refusing(new_ws, remote, git, name, publish=_publish(), base_branch="trunk")


def test_an_empty_list_leaves_only_base_and_default(new_ws, remote, git: Git):
    ws = new_ws(publish=_publish(protected_branches=[]))
    ws.clone(remote["url"], TOKEN, "main", start_ref="stage")
    head = git.commit(ws.repo, "change.txt", "change\n")
    assert ws.push("stage", TOKEN, **push_kwargs(push_to="stage", base_branch="trunk")) == head


@pytest.mark.parametrize("name", ["main", "master"])
def test_main_and_master_are_refused_when_the_default_branch_is_unknown(
    new_ws, remote, git: Git, name: str
):
    ws = new_ws(publish=_publish(protected_branches=[]))
    ws.clone(remote["url"], TOKEN, "main")
    git(ws.repo, "remote", "set-head", "origin", "--delete")
    assert ws.remote_default_branch() is None
    with pytest.raises(PushRefused, match="default branch is unknown"):
        ws.check_push_ref(name, branch_prefix=PREFIX, push_to=name, base_branch="trunk")
    assert ws.check_push_ref(
        "feature/x", branch_prefix=PREFIX, push_to="feature/x", base_branch="main"
    )
