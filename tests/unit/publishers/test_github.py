import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from torca.config.secrets import SecretResolver
from torca.contracts.jobspec import JobSpec, RepoRef
from torca.host.workspace import GitError, PushRefused, Workspace
from torca.plugins import (
    Publisher,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PublishRequest,
    RepoNotReachable,
    RepoReader,
    WorkflowPushRefused,
)
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.github import GithubPublisher

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and process groups"),
    pytest.mark.timeout(120),
]

TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
READ_TOKEN = "ghp_" + "FAKE" + "readonly0123456789abcdefghij"
GIT = shutil.which("git") or "git"
API = "https://api.github.com"
PULLS = f"{API}/repos/acme/web/pulls"
BRANCH = "torca/42-fix-login/r1"
REPO = RepoRef(url="https://github.com/acme/web.git", base_branch="main")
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


def secret_file(tmp_path: Path, name: str, value: str) -> str:
    p = tmp_path / name
    p.write_text(value + "\n")
    p.chmod(0o600)
    return f"file:{p}"


@pytest.fixture
def pub(tmp_path: Path) -> GithubPublisher:
    return GithubPublisher(
        token=secret_file(tmp_path, "token", TOKEN),
        read_token=secret_file(tmp_path, "read", READ_TOKEN),
    )


@pytest.fixture
def ws(tmp_path: Path) -> Workspace:
    """A workspace cloned from a local bare repo (the 'forge')."""
    home = tmp_path / "home"
    home.mkdir()
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main", home=home)
    (seed / "README.md").write_text("hi\n")
    git(seed, "add", "-A", home=home)
    git(seed, "commit", "-q", "-m", "init", home=home)
    git(seed, "branch", "feature/x", home=home)
    bare = tmp_path / "remote.git"
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare), home=home)
    spec = JobSpec.model_validate(
        {
            "schema": "torca.jobspec/1",
            "installation": "a1b2",
            "job_key": "torca:a1b2:tickets:42:r1",
            "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
            "run": 1,
            "project": "web",
            "route": "default",
            "repo": {"url": str(bare), "base_branch": "main"},
            "branch": BRANCH,
            "prompt": "Fix it",
            "runner": {
                "name": "c",
                "type": "claude_agent",
                "limits": {"timeout_s": 60, "max_turns": 5},
            },
            "publish": {"publisher": "github"},
            # The identity the test-side git commits with, as torca's would for an agent.
            "git": {"name": "test", "email": "test@example.org"},
        }
    )
    w = Workspace.create(tmp_path / "scratch", spec, base_env=GIT_ENV)
    w.clone(str(bare), TOKEN, "main")
    (w.repo / "fix.txt").write_text("fixed\n")
    env = {**GIT_ENV, "HOME": str(w.home)}
    for args in (("add", "-A"), ("commit", "-q", "-m", "fix")):
        subprocess.run([GIT, *args], cwd=w.repo, env=env, check=True)  # noqa: S603
    return w


def request(**over: Any) -> PublishRequest:
    data: dict[str, Any] = {
        "repo": REPO,
        "branch": BRANCH,
        "base": "main",
        "title": "Fix login",
        "body_md": "body",
    }
    data.update(over)
    return PublishRequest(**data)


def pr_json(number: int, *, state: str = "open", merged: bool = False, head: str = BRANCH) -> dict:
    return {
        "number": number,
        "state": state,
        "merged_at": "2026-01-01T00:00:00Z" if merged else None,
        "html_url": f"https://github.com/acme/web/pull/{number}",
        "updated_at": "2026-01-01T00:00:00Z",
        "head": {"ref": head},
    }


def test_is_a_publisher(pub: GithubPublisher):
    assert isinstance(pub, Publisher)
    assert pub.git_auth(REPO).get_secret_value() == TOKEN  # type: ignore[union-attr]


@respx.mock
def test_open_pr_idempotent(pub: GithubPublisher, ws: Workspace):
    listing = respx.get(PULLS).mock(
        side_effect=[
            httpx.Response(200, json=[]),
            httpx.Response(200, json=[pr_json(7)]),
        ]
    )
    create = respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(7)))
    first = pub.publish(request(), workspace=ws)
    second = pub.publish(request(), workspace=ws)
    assert first.pr_url == second.pr_url == "https://github.com/acme/web/pull/7"
    assert first.commit == second.commit == ws.head()
    assert create.call_count == 1
    assert listing.calls[0].request.url.params["head"] == f"acme:{BRANCH}"
    assert listing.calls[0].request.headers["authorization"] == f"Bearer {TOKEN}"


@respx.mock
def test_open_pull_request_reuses_open_pr(pub: GithubPublisher):
    listing = respx.get(PULLS).mock(return_value=httpx.Response(200, json=[pr_json(7)]))
    create = respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(8)))
    assert pub.open_pull_request(request()) == "https://github.com/acme/web/pull/7"
    assert create.call_count == 0
    assert listing.calls[0].request.headers["authorization"] == f"Bearer {TOKEN}"


@respx.mock
def test_open_pr_race_422_reuses_existing(pub: GithubPublisher, ws: Workspace):
    respx.get(PULLS).mock(
        side_effect=[httpx.Response(200, json=[]), httpx.Response(200, json=[pr_json(9)])]
    )
    respx.post(PULLS).mock(return_value=httpx.Response(422, json={"message": "Validation Failed"}))
    assert pub.publish(request(), workspace=ws).pr_url.endswith("/pull/9")  # type: ignore[union-attr]


@respx.mock
def test_open_pr_draft_and_labels(pub: GithubPublisher, ws: Workspace):
    respx.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
    create = respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(8)))
    labels = respx.post(f"{API}/repos/acme/web/issues/8/labels").mock(
        return_value=httpx.Response(200, json=[])
    )
    pub.publish(request(draft=True, labels=["torca", "bot"]), workspace=ws)
    body = json.loads(create.calls[0].request.content)
    assert body == {
        "title": "Fix login",
        "head": BRANCH,
        "base": "main",
        "body": "body",
        "draft": True,
    }
    assert json.loads(labels.calls[0].request.content) == {"labels": ["torca", "bot"]}


@respx.mock
def test_push_to_opens_no_pr(pub: GithubPublisher, ws: Workspace, tmp_path: Path):
    # push_to "feature/x" is an ancestor of HEAD: fast-forward.
    create = respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(1)))
    respx.get(PULLS).mock(return_value=httpx.Response(200, json=[pr_json(5, head="feature/x")]))
    result = pub.publish(request(branch="feature/x", push_to="feature/x"), workspace=ws)
    assert not create.called
    assert result.branch == "feature/x"
    assert result.pr_url == "https://github.com/acme/web/pull/5"
    bare = Path(ws.spec.repo.url)
    assert git(bare, "rev-parse", "refs/heads/feature/x", home=tmp_path / "home") == ws.head()


@respx.mock
def test_push_to_without_existing_pr(pub: GithubPublisher, ws: Workspace):
    respx.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
    assert (
        pub.publish(request(branch="feature/x", push_to="feature/x"), workspace=ws).pr_url is None
    )


@respx.mock
@pytest.mark.parametrize(
    ("kw", "ref"),
    [
        ({"branch": "main"}, "main"),
        ({"branch": "release", "base": "release"}, "release"),
        ({"branch": "main", "push_to": "main"}, "main"),
        ({"branch": "x", "base": "trunk", "push_to": "trunk"}, "trunk"),
        ({"branch": "other/branch"}, "other/branch"),
    ],
)
def test_refuses_protected_refs(pub: GithubPublisher, ws: Workspace, kw: dict, ref: str):
    with pytest.raises(PushRefused):
        pub.publish(request(**kw), workspace=ws)
    assert len(respx.calls) == 0
    bare = Path(ws.spec.repo.url)
    out = subprocess.run(  # noqa: S603
        [GIT, "rev-parse", "--verify", "--quiet", f"refs/heads/{ref}"],
        cwd=bare,
        env=GIT_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert out.stdout.strip() != ws.head()


@respx.mock
@pytest.mark.parametrize(
    ("pr_list", "expected"),
    [
        ([pr_json(1)], "open"),
        ([pr_json(2, state="closed", merged=True)], "merged"),
        ([pr_json(3, state="closed")], "closed"),
        ([], "none"),
    ],
)
def test_pr_state_table(pub: GithubPublisher, pr_list: list, expected: str):
    route = respx.get(PULLS).mock(return_value=httpx.Response(200, json=pr_list))
    assert pub.pr_state(REPO, BRANCH) == expected
    # The Bridge asks with the read token.
    assert route.calls[0].request.headers["authorization"] == f"Bearer {READ_TOKEN}"
    assert route.calls[0].request.url.params["state"] == "all"


@respx.mock
def test_find_pr_prefers_open_then_merged(pub: GithubPublisher):
    respx.get(PULLS).mock(
        return_value=httpx.Response(
            200, json=[pr_json(1, state="closed"), pr_json(2, state="closed", merged=True)]
        )
    )
    pr = pub.find_pr(REPO, BRANCH)
    assert pr is not None
    assert (pr.number, pr.state) == (2, "merged")


@respx.mock
@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures_carry_policy_prefix(pub: GithubPublisher, ws: Workspace, status: int):
    respx.get(PULLS).mock(return_value=httpx.Response(status, json={"message": "Bad credentials"}))
    with pytest.raises(PublisherAuthError) as e:
        pub.publish(request(), workspace=ws)
    assert str(e.value).startswith(PUBLISHER_AUTH_DETAIL)


@respx.mock
def test_rate_limit_and_5xx_are_not_auth(pub: GithubPublisher):
    respx.get(PULLS).mock(
        return_value=httpx.Response(
            403, headers={"x-ratelimit-remaining": "0"}, json={"message": "rate limit"}
        )
    )
    with pytest.raises(PublisherError) as e:
        pub.find_pr(REPO, BRANCH)
    assert not isinstance(e.value, PublisherAuthError)
    respx.get(PULLS).mock(return_value=httpx.Response(502))
    with pytest.raises(PublisherError):
        pub.find_pr(REPO, BRANCH)


@respx.mock
@pytest.mark.parametrize(
    ("perms", "ok", "needle"),
    [
        ({"admin": True, "push": True, "pull": True}, True, "warning"),
        ({"admin": False, "push": True, "pull": True}, True, "can push"),
        ({"admin": False, "push": False, "pull": True}, False, "cannot push"),
    ],
)
def test_healthcheck_reports_admin_warning(
    pub: GithubPublisher, perms: dict, ok: bool, needle: str
):
    respx.get(f"{API}/user").mock(return_value=httpx.Response(200, json={"login": "bot"}))
    respx.get(f"{API}/repos/acme/web").mock(
        return_value=httpx.Response(200, json={"permissions": perms})
    )
    respx.post(PULLS).mock(return_value=httpx.Response(422, json={}))
    result = pub.healthcheck(REPO)
    assert result.ok is ok
    assert needle in result.detail


@respx.mock
def test_a_403_names_the_permission(pub: GithubPublisher):
    respx.get(f"{API}/user").mock(
        return_value=httpx.Response(
            403, json={}, headers={"X-Accepted-GitHub-Permissions": "pull_requests=read"}
        )
    )
    assert "(the token needs the permission pull_requests=read)" in pub.healthcheck().detail


@respx.mock
def test_default_branch_needs_only_the_read_token(tmp_path: Path):
    """A Bridge holds a read token, often no push token (docs/configuration.md)."""
    ref = secret_file(tmp_path, "read-only", READ_TOKEN)
    reader = GithubPublisher(read_token=ref, resolver=SecretResolver())
    assert isinstance(reader, RepoReader)
    route = respx.get(f"{API}/repos/acme/web").mock(
        return_value=httpx.Response(
            200, json={"default_branch": "trunk", "permissions": {"pull": True, "push": False}}
        )
    )
    assert reader.default_branch(REPO) == "trunk"
    assert route.calls.last.request.headers["Authorization"] == f"Bearer {READ_TOKEN}"


@respx.mock
@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (httpx.Response(404, json={"message": "Not Found"}), RepoNotReachable),
        (httpx.Response(403, json={"message": "not accessible"}), RepoNotReachable),
        (httpx.Response(401, json={}), PublisherAuthError),
        (httpx.Response(502), PublisherUnavailable),
        (httpx.Response(429, headers={"Retry-After": "5"}), PublisherUnavailable),
    ],
)
def test_default_branch_tells_no_access_from_an_outage(
    pub: GithubPublisher, answer: httpx.Response, error: type[Exception]
):
    respx.get(f"{API}/repos/acme/web").mock(return_value=answer)
    with pytest.raises(error):
        pub.default_branch(REPO)


@respx.mock
def test_healthcheck_bad_token(pub: GithubPublisher):
    respx.get(f"{API}/user").mock(return_value=httpx.Response(401, json={}))
    result = pub.healthcheck()
    assert not result.ok
    assert result.detail.startswith(PUBLISHER_AUTH_DETAIL)


@respx.mock
def test_token_not_written_to_disk(pub: GithubPublisher, ws: Workspace, tmp_path: Path):
    respx.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
    respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(7)))
    pub.publish(request(), workspace=ws)
    needle = TOKEN.encode()
    hits = []
    for dirpath, _, files in os.walk(ws.root):
        for f in files:
            p = Path(dirpath) / f
            if not p.is_symlink() and needle in p.read_bytes():
                hits.append(p)
    assert hits == []
    assert needle not in (Path(ws.spec.repo.url) / "config").read_bytes()
    assert SecretResolver().resolve(secret_file(tmp_path, "x", TOKEN)).get_secret_value() == TOKEN


# ---------------------------------------------------------------------------- workflow files

CI = ".github/workflows/ci.yml"
# GitHub's wording, as the ref status line of `git push --porcelain`.
REFUSED = (
    "!\tabc123:refs/heads/torca/42-fix-login/r1\t[remote rejected] (refusing to allow a "
    "Personal Access Token to create or update workflow `.github/workflows/ci.yml` without "
    "`workflow` scope)"
)


def commit_file(ws: Workspace, name: str) -> None:
    path = ws.repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("on: push\n")
    env = {**GIT_ENV, "HOME": str(ws.home)}
    for args in (("add", "-A"), ("commit", "-q", "-m", "ci")):
        subprocess.run([GIT, *args], cwd=ws.repo, env=env, check=True)  # noqa: S603


def failing_push(monkeypatch: pytest.MonkeyPatch, ws: Workspace, status: str) -> None:
    def push(*args: Any, **kwargs: Any) -> str:
        error = GitError("git push failed (exit 1): error: failed to push some refs")
        error.remote_status = status
        raise error

    monkeypatch.setattr(ws, "push", push)


@pytest.mark.parametrize(
    "status",
    [
        REFUSED,
        REFUSED.replace("a Personal Access Token", "a GitHub App").replace(
            "`workflow` scope", "`workflows` permission"
        ),
    ],
)
def test_workflow_refusal_is_its_own_error(
    tmp_path: Path, ws: Workspace, monkeypatch: pytest.MonkeyPatch, status: str
):
    commit_file(ws, CI)
    failing_push(monkeypatch, ws, status)
    allowed = GithubPublisher(token=secret_file(tmp_path, "t", TOKEN), workflow_push=True)
    with pytest.raises(WorkflowPushRefused) as caught:
        allowed.publish(request(), workspace=ws)
    assert caught.value.paths == [CI]


@pytest.mark.parametrize(
    "status",
    [
        "!\ta:refs/heads/torca/1-workflow-scope/r1\t[remote rejected] (protected branch)",
        "!\ta:refs/heads/x\t[remote rejected] (pre-receive hook declined)",
    ],
)
def test_other_refusals_keep_their_error(
    pub: GithubPublisher, ws: Workspace, monkeypatch: pytest.MonkeyPatch, status: str
):
    failing_push(monkeypatch, ws, status)
    with pytest.raises(GitError, match="failed to push"):
        pub.publish(request(), workspace=ws)


def test_push_keeps_the_remote_reason(pub: GithubPublisher, ws: Workspace, tmp_path: Path):
    hook = tmp_path / "remote.git" / "hooks" / "pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)
    with pytest.raises((GitError, PushRefused)) as caught:
        pub.publish(request(), workspace=ws)
    assert "pre-receive hook declined" in caught.value.remote_status


@respx.mock
def test_workflow_change_is_not_pushed_without_the_right(
    pub: GithubPublisher, ws: Workspace, tmp_path: Path
):
    commit_file(ws, CI)
    with pytest.raises(WorkflowPushRefused) as caught:
        pub.publish(request(), workspace=ws)
    assert caught.value.paths == [CI]
    assert not respx.calls
    assert git(tmp_path / "remote.git", "branch", "--list", BRANCH, home=ws.home) == ""


@respx.mock
def test_workflow_change_is_pushed_with_the_right(tmp_path: Path, ws: Workspace):
    commit_file(ws, CI)
    respx.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
    allowed = GithubPublisher(token=secret_file(tmp_path, "t", TOKEN), workflow_push=True)
    result = allowed.publish(request(open_pr=False), workspace=ws)
    assert git(tmp_path / "remote.git", "rev-parse", BRANCH, home=ws.home) == result.commit


@respx.mock
def test_a_pull_request_without_a_label_is_found_by_its_branch(pub: GithubPublisher, ws: Workspace):
    listing = respx.get(PULLS).mock(
        side_effect=[httpx.Response(200, json=[]), httpx.Response(200, json=[pr_json(8)])]
    )
    respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(8)))
    labels = respx.post(f"{API}/repos/acme/web/issues/8/labels")
    result = pub.publish(request(labels=[]), workspace=ws)
    assert result.pr_url == "https://github.com/acme/web/pull/8"
    assert not labels.called
    assert pub.pr_state(REPO, BRANCH) == "open"
    assert listing.calls[-1].request.url.params["head"] == f"acme:{BRANCH}"
