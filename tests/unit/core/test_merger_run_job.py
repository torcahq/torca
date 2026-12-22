"""The merger's test run on a real worker path: ``run_job`` → ``publish`` with ``publish.type =
"none"`` tests a commit of the base branch and pushes nothing; a worker that does not know the
type ends the job before it clones, and pushes nothing either."""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.unit.core.test_train_job_run import INSTALLATION, Ports, _entry, _git
from torca.config.schema import HostConfig, TorcaConfig
from torca.contracts.jobspec import PUBLISH_NONE, JobSpec
from torca.core.job import run_job
from torca.core.merger_runs import run_job as merger_run_job
from torca.flows.job import publisher_factory
from torca.merger_model import RunKind, RunState
from torca.merger_store import Run
from torca.model import Outcome

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and git hooks"),
    pytest.mark.timeout(120),
]


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "runners": {"merger": {"type": "merge"}},
            "publishers": {"repos": {"type": "repos"}, "gh": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": "https://github.com/example-org/app.git",
                    "publisher": "repos",
                    "promote_via": "gh",
                    "base_branch": "develop",
                    "verify": {"commands": ["test -f ok.txt"]},
                    "git": {"allowed_emails": ["torca@localhost"]},
                    "merger": {"enabled": True},
                },
            },
        }
    )


def _refs(bare: Path) -> str:
    return _git(bare, "for-each-ref", "--format=%(refname) %(objectname)")


def _run(tmp_path: Path, spec: JobSpec) -> Outcome:
    home = tmp_path / "home"
    home.mkdir()
    environ = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(home)}
    host = HostConfig.model_validate({"name": "test-host", "limit": 1})
    state = tmp_path / "state"
    result = run_job(
        spec,
        Ports(),
        host,
        state_dir=state,
        scratch=tmp_path / "scratch",
        environ=environ,
        publisher_factory=publisher_factory(host, state),
        sleep=lambda _s: None,
    )
    return result.outcome


def _spec(tmp_path: Path, passes: bool) -> tuple[Path, JobSpec]:
    bare, commit = _entry(tmp_path, passes=passes)
    _git(bare, "branch", "develop", commit)
    run = Run(
        project="app",
        kind=RunKind.HEAD,
        sha=commit,
        state=RunState.QUEUED,
        queued_at=datetime.now(UTC),
    )
    spec = merger_run_job(_config(), run, INSTALLATION)
    assert spec.publish.type == PUBLISH_NONE
    assert spec.publish.publisher == "gh"
    assert spec.publish.clone_type == "github"
    # Here the clone comes from a local torca repos entry instead of GitHub.
    spec = spec.model_copy(
        update={
            "repo": spec.repo.model_copy(update={"url": "", "local_path": str(bare)}),
            "publish": spec.publish.model_copy(
                update={"publisher": "repos", "clone_type": "repos"}
            ),
        }
    )
    return bare, spec


@pytest.mark.parametrize("passes", [True, False])
def test_a_run_tests_the_commit_and_pushes_nothing(tmp_path: Path, passes: bool) -> None:
    bare, spec = _spec(tmp_path, passes)
    before = _refs(bare)
    outcome = _run(tmp_path, spec)
    assert outcome is (Outcome.SUCCESS if passes else Outcome.TASK_FAILED)
    assert _refs(bare) == before


def test_a_worker_that_does_not_know_the_type_pushes_nothing(tmp_path: Path) -> None:
    """An older worker has no ``"none"`` type: to it, any unknown type is a publisher error, which
    this worker shows with a type it does not know either."""
    bare, spec = _spec(tmp_path, True)
    spec = spec.model_copy(
        update={"publish": spec.publish.model_copy(update={"type": "unknown-kind"})}
    )
    before = _refs(bare)
    assert _run(tmp_path, spec) is Outcome.INFRA_FAILURE
    assert _refs(bare) == before


def test_a_run_clones_with_the_projects_token_when_the_merger_has_its_own_app() -> None:
    """The workers can read the project's repo already: no token of the merger's app, so no
    gateway, is needed for a test run."""
    data = _config().model_dump(mode="json", exclude_unset=True)
    data["publishers"]["app"] = {
        "type": "github",
        "auth": "app",
        "app_id": 7,
        "private_key": "file:/k",
    }
    data["projects"]["app"]["merger"]["publisher"] = "app"
    config = TorcaConfig.model_validate(data)
    run = Run(
        project="app",
        kind=RunKind.HEAD,
        sha="a" * 40,
        state=RunState.QUEUED,
        queued_at=datetime.now(UTC),
        job_key="torca:merger:app:head:1",
    )
    publish = merger_run_job(config, run, INSTALLATION).publish
    assert (publish.publisher, publish.clone_type, publish.credentials) == ("gh", "github", None)
