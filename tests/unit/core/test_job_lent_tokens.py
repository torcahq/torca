"""GH-LEASE in the job core: lent tokens reach git only, per repository, and nowhere else."""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.unit.core.test_job import (
    Ports,
    _git,
    env,
    host,
    job_root,
    make_spec,
    remote,
    run,
    scratch,
    state,
)
from torca.contracts.jobspec import RepoRef
from torca.core.job import RunnerSetup
from torca.host.process import scrub_env
from torca.host.workspace import Workspace
from torca.model import Outcome
from torca.plugins import (
    CredentialPlan,
    PublishRequest,
    PublishResult,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
)
from torca.publishers.bridge_tokens import BridgeTokens

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and process groups"),
    pytest.mark.timeout(120),
]

__all__ = ["env", "remote", "scratch", "state"]  # the imported fixtures

LENT_PREFIX = "ghs_FAKE_lent_"


class Bridge:
    """A fake gateway: lends a new token per request."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        repo = json.loads(request.content)["repo"]
        self.asked.append(repo)
        expires = datetime(2099, 1, 1, tzinfo=UTC).isoformat()
        token = f"{LENT_PREFIX}{len(self.asked):04d}" + "C" * 24
        return httpx.Response(200, json={"token": token, "expires_at": expires})


class LendingPublisher:
    """The parts of the github publisher the core uses, borrowing every token."""

    def __init__(self, lease: BridgeTokens) -> None:
        self.lease = lease
        self.context_auth = lease.token

    def git_auth(self, repo: RepoRef) -> Any:
        return self.lease.token(repo.url)

    def publish(
        self,
        req: PublishRequest,
        *,
        workspace: Workspace,
        fence: Any,
        branch_prefix: str,
        deny_globs: Any,
    ) -> PublishResult:
        commit = workspace.push(
            req.branch,
            self.lease.token(req.repo.url),
            fence=fence,
            branch_prefix=branch_prefix,
            push_to=None,
            base_branch=req.base,
            deny_globs=deny_globs,
        )
        return PublishResult(branch=req.branch, commit=commit, pr_url=None)


class EnvAgent:
    """Records its agent process's environment, then changes a file."""

    def __init__(self, setup: RunnerSetup, out: Path) -> None:
        self.setup = setup
        self.out = out

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        agent_env = scrub_env(
            self.setup.environ,
            runner_env={},
            pass_env=self.setup.pass_env,
            job_dir=req.log_dir.parent,
            keep_home=False,
        )
        script = f"env > {self.out}; echo changed > CHANGED.md"
        done = ctx.process.run(
            ["/bin/sh", "-c", script],
            timeout_s=30,
            log_path=req.log_dir / "agent.log",
            env=agent_env,
            cwd=req.workspace,
        )
        assert done.exit_code == 0
        return RunnerResult(outcome=Outcome.SUCCESS, detail="done")


@pytest.fixture
def context_remote(tmp_path: Path) -> str:
    home = tmp_path / "git-home-ctx"
    home.mkdir()
    seed = tmp_path / "ctx-seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main", home=home)
    (seed / "NOTES.md").write_text("notes\n")
    _git(seed, "add", "--all", home=home)
    _git(seed, "commit", "-q", "-m", "notes", home=home)
    bare = tmp_path / "ctx.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare), home=home)
    return str(bare)


def test_lent_tokens_stay_out_of_spec_env_files_and_logs(
    remote: str,
    context_remote: str,
    state: Path,
    scratch: Path,
    env: dict[str, str],
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    bridge = Bridge()
    lease = BridgeTokens(
        "https://bridge.example.org",
        "torca_h_FAKE_" + "h" * 30,
        "torca:a1b2:tickets:42:r1",
        client=httpx.Client(transport=httpx.MockTransport(bridge)),
    )
    publisher = LendingPublisher(lease)
    agent_env = tmp_path / "agent-env.txt"
    verify_env = tmp_path / "verify-env.txt"
    spec = make_spec(
        remote,
        context_repos=[{"url": context_remote, "dest": "ctx/notes"}],
        publish={"publisher": "gh", "type": "github", "credentials": "bridge"},
        verify={"commands": [f"env > {verify_env}"], "on_fail": "fail"},
    )
    assert spec.publish.credentials == "bridge"

    result = run(
        spec,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(),
        publisher_factory=lambda _spec: publisher,
        runner_factory=lambda setup: EnvAgent(setup, agent_env),
    )

    assert result.outcome is Outcome.SUCCESS, result.detail
    # Asked for the clone and for the context repo; the push reused the clone's fresh token.
    assert bridge.asked == [remote, context_remote]
    lent = [f"{LENT_PREFIX}{n:04d}" for n in range(1, 3)]

    def clean(text: str, where: object) -> None:
        for token in lent:
            assert token not in text, where

    clean(spec.to_json(), "JobSpec")
    clean(result.to_json(), "JobResult")
    clean(agent_env.read_text(), "agent environment")
    clean(verify_env.read_text(), "verify environment")
    clean(caplog.text, "logs")
    for path in job_root(scratch, spec).rglob("*"):
        if path.is_file():
            clean(path.read_text(errors="replace"), path)


def test_each_context_clone_gets_the_token_for_its_own_url(
    remote: str, context_remote: str, scratch: Path, env: dict[str, str], tmp_path: Path
) -> None:
    spec = make_spec(
        remote,
        context_repos=[
            {"url": context_remote, "dest": "ctx/a"},
            {"url": context_remote + "/", "dest": "ctx/b"},
        ],
    )
    ws = Workspace.create(scratch, spec, base_env=env)
    ws.clone(remote, None, "main")
    seen: list[tuple[str, object]] = []
    real = ws._git

    def spy(*args: str, **kwargs: Any) -> Any:
        if args[:1] == ("clone",):
            seen.append((args[-2], kwargs.get("token")))
        return real(*args, **kwargs)

    ws._git = spy  # type: ignore[method-assign]
    ws.clone_context_repos(spec.context_repos, "job-token", token_for=lambda url: f"for:{url}")
    assert seen == [
        (context_remote, f"for:{context_remote}"),
        (context_remote + "/", f"for:{context_remote}/"),
    ]
