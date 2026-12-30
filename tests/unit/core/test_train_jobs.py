"""The batch train's connection to torca: settings, project lists and the test job."""

from __future__ import annotations

import pytest

from tests.unit.support.legacy_repos import with_legacy_repos
from torca.config.schema import TorcaConfig
from torca.core.gate import gate_settings, gated_projects
from torca.core.train import Build, Candidate, Result
from torca.core.train_jobs import TrainError, batch_projects, candidate_job

REPO = "https://github.com/example-org/app.git"


def _config(gate: dict[str, object], runners: bool = True) -> TorcaConfig:
    return with_legacy_repos(
        TorcaConfig.model_validate(
            {
                "runners": {"claude": {"type": "claude_agent"}}
                | ({"merger": {"type": "merge"}} if runners else {}),
                "publishers": {"repos": {"type": "github"}, "gh": {"type": "github"}},
                "projects": {
                    "app": {
                        "repo": REPO,
                        "publisher": "repos",
                        "promote_via": "gh",
                        "verify": {"commands": ["make check"]},
                        "gate": {"enabled": True, **gate},
                    },
                    "web": {
                        "repo": "https://github.com/example-org/web.git",
                        "publisher": "repos",
                        "promote_via": "gh",
                        "gate": {"enabled": True},
                    },
                },
            }
        ),
        "repos",
    )


def test_settings_defaults_and_project_lists() -> None:
    config = _config({"mode": "batch"})
    settings = gate_settings(config, "web")
    assert (settings.mode, settings.max_batch, settings.test) == ("serial", 12, None)
    assert batch_projects(config) == ["app"]
    assert gated_projects(config) == ["web"]


def _cand() -> tuple[Candidate, Build]:
    results = (Result(1, "torca/1-a/r1", "h1"), Result(2, "torca/2-b/r1", "h2"))
    return Candidate("abc123", "b0", results), Build(
        ok=True, branch="torca/batch/train-abc123", commit="c1"
    )


@pytest.mark.parametrize(
    ("gate", "commands"),
    [
        ({"mode": "batch"}, ["make check"]),
        ({"mode": "batch", "test": ["make test"]}, ["make test"]),
    ],
)
def test_candidate_job(gate: dict[str, object], commands: list[str]) -> None:
    cand, build = _cand()
    spec = candidate_job(_config(gate), "app", cand, build, 2, "inst")
    assert spec.job_key == "torca:inst:train:app.abc123:r2"
    assert spec.runner.type == "merge"
    assert spec.runner.options == {"base": build.branch, "empty_commit": True}
    assert spec.repo.start_ref == build.branch
    assert spec.branch == f"{build.branch}-r2"
    assert spec.publish.push_to is None  # the repos publisher refuses push_to
    assert not spec.publish.open_pr
    assert spec.verify.commands == commands
    assert spec.verify.on_fail == "fail"


def test_candidate_job_needs_a_merge_runner() -> None:
    cand, build = _cand()
    with pytest.raises(TrainError, match="merge"):
        candidate_job(_config({"mode": "batch"}, runners=False), "app", cand, build, 1, "inst")
