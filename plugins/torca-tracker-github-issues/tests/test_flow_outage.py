"""The feeder flow records each pass for the outage counter (torca.core.outage)."""

from __future__ import annotations

from pathlib import Path

import pytest
from torca_tracker_github_issues import flow as flow_module
from torca_tracker_github_issues.api import GithubIssuesApi
from torca_tracker_github_issues.feeder import TrackerFeed

from tests.support.github_api import GithubEmulator, github_api
from torca.config.schema import TorcaConfig
from torca.testing.fake_notifier import FakeNotifier

__all__ = ["github_api"]  # keeps the imported fixture from looking unused


@pytest.mark.parametrize(("status", "notices"), [(502, ["feeder_down", "resumed"]), (401, [])])
def test_feeder_flow(
    status: int,
    notices: list[str],
    tmp_path: Path,
    github_api: GithubEmulator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = tmp_path / "token"
    token.write_text("ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv\n")
    token.chmod(0o600)
    github_api.add_repo("example-org/app")
    github_api.add_user("torca-bot", token.read_text().strip())
    github_api.grant("example-org/app", "torca-bot", "write")
    config = TorcaConfig.model_validate(
        {
            "bridge": {"data_dir": str(tmp_path)},
            "trackers": {
                "issues": {
                    "type": "github_issues",
                    "token": f"file:{token}",
                    "repos": ["example-org/app"],
                    "allowed_actors": ["alice"],
                }
            },
            "publishers": {"github": {"type": "github"}},
            "projects": {"app": {"repo": "example-org/app", "publisher": "github"}},
        }
    )
    notifier = FakeNotifier(tmp_path / "notices.json")
    monkeypatch.setattr(flow_module, "load_config", lambda: config)
    monkeypatch.setattr(
        flow_module,
        "feeds_for",
        lambda c: {"issues": TrackerFeed.build(GithubIssuesApi(token=f"file:{token}"), ["alice"])},
    )
    monkeypatch.setattr("torca.notify.build_notifiers", lambda cfg: {"fake": notifier})

    github_api.fail_next("/repos/*", status, times=4)
    for _ in range(6):
        flow_module.github_issues.fn()

    assert [n.kind for n in notifier.sent()] == notices
