import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from torca.contracts.jobspec import JobSpec, RepoRef
from torca.host.workspace import PushRefused, Workspace
from torca.plugins import (
    PUBLISHERS,
    Publisher,
    PublisherAuthError,
    PublisherError,
    PublishRequest,
    load,
)
from torca.publishers.repos import ENTRY_MARKER, ReposPublisher

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and process groups"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"
BRANCH = "torca/42-fix-login/r1"
SSH_URL = "ssh://git@bridge.example.org/example-org/app.git"
GIT_ENV = {
    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
    "LANG": "C.UTF-8",
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_AUTHOR_NAME": "test",
    "GIT_AUTHOR_EMAIL": "test@example.org",
    "GIT_COMMITTER_NAME": "test",
    "GIT_COMMITTER_EMAIL": "test@example.org",
}


def git(cwd: Path, *args: str, home: Path) -> str:
    env = {**GIT_ENV, "HOME": str(home)}
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def refs(bare: Path, home: Path) -> dict[str, str]:
    out = git(bare, "for-each-ref", "--format=%(refname) %(objectname)", home=home)
    return dict(line.split(" ", 1) for line in out.splitlines())


def make_store(tmp_path: Path) -> tuple[Path, Path]:
    """A bare repo standing in for the project's torca repos entry, and a HOME for git."""
    home = tmp_path / "home"
    home.mkdir()
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main", home=home)
    (seed / "README.md").write_text("hi\n")
    git(seed, "add", "-A", home=home)
    git(seed, "commit", "-q", "-m", "init", home=home)
    git(seed, "branch", "feature/x", home=home)
    bare = tmp_path / "store.git"
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare), home=home)
    return bare, home


def make_workspace(tmp_path: Path, bare: Path, base_env: dict[str, str]) -> Workspace:
    spec = JobSpec.model_validate(
        {
            "schema": "torca.jobspec/1",
            "installation": "a1b2",
            "job_key": "torca:a1b2:tickets:42:r1",
            "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
            "run": 1,
            "project": "app",
            "route": "default",
            "repo": {"url": str(bare), "base_branch": "main"},
            "branch": BRANCH,
            "prompt": "Fix it",
            "runner": {
                "name": "c",
                "type": "claude_agent",
                "limits": {"timeout_s": 60, "max_turns": 5},
            },
            "publish": {"publisher": "repos"},
            # The identity the test-side git commits with, as torca's would for an agent.
            "git": {"name": "test", "email": "test@example.org"},
        }
    )
    w = Workspace.create(tmp_path / "scratch", spec, base_env=base_env)
    w.clone(str(bare), None, "main")
    (w.repo / "fix.txt").write_text("fixed\n")
    env = {**GIT_ENV, "HOME": str(w.home)}
    for args in (("add", "-A"), ("commit", "-q", "-m", "fix")):
        subprocess.run([GIT, *args], cwd=w.repo, env=env, check=True)  # noqa: S603
    return w


@pytest.fixture
def store(tmp_path: Path) -> tuple[Path, Path]:
    return make_store(tmp_path)


@pytest.fixture
def ws(tmp_path: Path, store: tuple[Path, Path]) -> Workspace:
    return make_workspace(tmp_path, store[0], GIT_ENV)


def request(bare: Path, **over: Any) -> PublishRequest:
    data: dict[str, Any] = {
        "repo": RepoRef(url=str(bare), base_branch="main"),
        "branch": BRANCH,
        "base": "main",
        "title": "Fix login",
    }
    data.update(over)
    return PublishRequest(**data)


def test_is_a_publisher():
    pub = ReposPublisher()
    assert isinstance(pub, Publisher)
    assert pub.type == "repos"
    assert pub.git_auth(RepoRef(url=SSH_URL, base_branch="main")) is None  # type: ignore[func-returns-value]  # checks the Protocol contract


def test_publish_creates_branch_only(ws: Workspace, store: tuple[Path, Path]):
    bare, home = store
    before = refs(bare, home)
    result = ReposPublisher().publish(request(bare), workspace=ws)
    after = refs(bare, home)
    assert result.branch == BRANCH
    assert result.commit == ws.head()
    assert result.pr_url is None
    added = {k: v for k, v in after.items() if k not in before}
    assert added == {f"refs/heads/{BRANCH}": ws.head()}
    assert {k: after[k] for k in before} == before


def test_refuses_non_prefix_ref(ws: Workspace, store: tuple[Path, Path]):
    bare, home = store
    before = refs(bare, home)
    pub = ReposPublisher()
    for branch in ("feature/x", "main", "other/42"):
        with pytest.raises(PushRefused):
            pub.publish(request(bare, branch=branch), workspace=ws)
    assert refs(bare, home) == before


def test_push_to_refused(ws: Workspace, store: tuple[Path, Path]):
    bare, home = store
    before = refs(bare, home)
    with pytest.raises(PublisherError, match="push_to is not supported with the repos publisher"):
        ReposPublisher().publish(
            request(bare, branch="feature/x", push_to="feature/x"), workspace=ws
        )
    assert refs(bare, home) == before


def test_no_pr_even_if_open_pr(ws: Workspace, store: tuple[Path, Path]):
    bare, _ = store
    pub = ReposPublisher()
    assert pub.publish(request(bare, open_pr=True), workspace=ws).pr_url is None
    # Calling again (the job flow's second, open_pr call) is idempotent.
    assert pub.publish(request(bare, open_pr=True, draft=True), workspace=ws).pr_url is None
    repo = RepoRef(url=str(bare), base_branch="main")
    assert pub.find_pr(repo, BRANCH) is None
    assert pub.pr_state(repo, BRANCH) == "none"


def test_hook_refusal_gives_reason(ws: Workspace, store: tuple[Path, Path]):
    bare, home = store
    hook = bare / "hooks" / "pre-receive"
    hook.write_text("#!/bin/sh\necho 'branch is not allowed by the store' >&2\nexit 1\n")
    hook.chmod(0o755)
    before = refs(bare, home)
    with pytest.raises(PublisherError, match="branch is not allowed by the store") as info:
        ReposPublisher().publish(request(bare), workspace=ws)
    assert not isinstance(info.value, PublisherAuthError)
    assert str(info.value).startswith("torca repos refused the push")
    assert refs(bare, home) == before


def test_clone_source_local_vs_ssh(tmp_path: Path):
    repo = RepoRef(url=SSH_URL, base_branch="main")
    entry = tmp_path / "entry.git"
    entry.mkdir()
    pub = ReposPublisher(installation="a1b2")
    # missing marker
    assert pub.clone_source(repo, str(entry)) == SSH_URL
    # marker matches
    (entry / ENTRY_MARKER).write_text(json.dumps({"installation": "a1b2"}))
    assert pub.clone_source(repo, str(entry)) == f"file://{entry}"
    # no local path
    assert pub.clone_source(repo, None) == SSH_URL
    # wrong installation
    (entry / ENTRY_MARKER).write_text(json.dumps({"installation": "ffff"}))
    assert pub.clone_source(repo, str(entry)) == SSH_URL
    # not JSON, or not an object
    (entry / ENTRY_MARKER).write_text("{nope")
    assert pub.clone_source(repo, str(entry)) == SSH_URL
    (entry / ENTRY_MARKER).write_text("[]")
    assert pub.clone_source(repo, str(entry)) == SSH_URL
    # a publisher without an installation never uses the local path
    (entry / ENTRY_MARKER).write_text(json.dumps({"installation": "a1b2"}))
    assert ReposPublisher().clone_source(repo, str(entry)) == SSH_URL


def test_git_env_forms(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("HOME", str(tmp_path / "my home"))
    key = ReposPublisher(ssh_key="~/.ssh/torca repos").git_env()
    assert shlex.split(key["GIT_SSH_COMMAND"]) == [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-i",
        str(tmp_path / "my home" / ".ssh" / "torca repos"),
    ]
    command = ReposPublisher(ssh_key="~/k", ssh_command="ssh -F /etc/torca/ssh_config").git_env()
    assert command == {"GIT_SSH_COMMAND": "ssh -F /etc/torca/ssh_config"}
    assert ReposPublisher().git_env() == {"GIT_SSH_COMMAND": "ssh -o BatchMode=yes"}


def test_ssh_failure_message_has_hint(tmp_path: Path, store: tuple[Path, Path]):
    bare, home = store
    stub = tmp_path / "bin"
    stub.mkdir()
    ssh = stub / "ssh"
    ssh.write_text(
        "#!/bin/sh\necho 'git@bridge.example.org: Permission denied (publickey).' >&2\nexit 255\n"
    )
    ssh.chmod(0o755)
    env = {**GIT_ENV, "PATH": f"{stub}{os.pathsep}{GIT_ENV['PATH']}"}
    w = make_workspace(tmp_path, bare, env)
    git(w.repo, "remote", "set-url", "origin", SSH_URL, home=home)
    with pytest.raises(PublisherError) as info:
        ReposPublisher().publish(request(bare), workspace=w)
    assert not isinstance(info.value, PublisherAuthError)
    text = str(info.value)
    assert "host.toml [repos] ssh_key" in text
    assert "known_hosts" in text
    assert "Permission denied (publickey)" in text


def test_healthcheck_reachable_and_not(tmp_path: Path, store: tuple[Path, Path]):
    bare, _ = store
    pub = ReposPublisher(timeout_s=30)
    assert pub.healthcheck().ok
    ok = pub.healthcheck(RepoRef(url=str(bare), base_branch="main"))
    assert ok.ok
    assert str(bare) in ok.detail
    missing = tmp_path / "nowhere.git"
    bad = pub.healthcheck(RepoRef(url=str(missing), base_branch="main"))
    assert not bad.ok
    assert str(missing) in bad.detail


def test_healthcheck_ssh_hint_never_shows_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    stub = tmp_path / "bin"
    stub.mkdir()
    ssh = stub / "ssh"
    ssh.write_text("#!/bin/sh\necho 'Host key verification failed.' >&2\nexit 255\n")
    ssh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{stub}{os.pathsep}{os.environ.get('PATH', '')}")
    key = tmp_path / "id_torca"
    key.write_text("PRIVATE-KEY-CONTENTS\n")
    result = ReposPublisher(ssh_key=str(key), timeout_s=30).healthcheck(
        RepoRef(url=SSH_URL, base_branch="main")
    )
    assert not result.ok
    assert SSH_URL in result.detail
    assert "known_hosts" in result.detail
    assert "PRIVATE-KEY-CONTENTS" not in result.detail


def test_registered_in_plugins():
    assert PUBLISHERS["repos"] == "torca.publishers.repos.ReposPublisher"
    assert load("publisher", "repos") is ReposPublisher
