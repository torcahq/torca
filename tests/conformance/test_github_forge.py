"""The forge conformance suite (SPEC §12.2) against ``GithubPublisher`` and the GitHub emulator."""

from __future__ import annotations

import pytest

from torca.forges import CheckState
from torca.publishers.github import GithubPublisher
from torca.publishers.github_snapshot import clear_shared
from torca.testing.conformance.merger import MergerForgeConformance

from ..support.github_api import GithubEmulator, github_api

__all__ = ["github_api"]

SLUG = "example-org/app"


class TestGithubForge(MergerForgeConformance):
    forge: GithubPublisher
    api: GithubEmulator

    @pytest.fixture(autouse=True)
    def _emulator(self, github_api: GithubEmulator, monkeypatch: pytest.MonkeyPatch) -> None:
        github_api.add_repo(SLUG, private=True)
        github_api.add_user("torca-bot", "test-token")
        github_api.grant(SLUG, "torca-bot", "write")
        monkeypatch.setenv("TORCA_TEST_GITHUB_TOKEN", "test-token")
        github_api.graphql = True
        clear_shared()
        self.api = github_api

    def make_forge(self) -> GithubPublisher:
        return GithubPublisher(token="env:TORCA_TEST_GITHUB_TOKEN", sleep=lambda _s: None)  # noqa: S106

    def seed_branch(self, head: str) -> None:
        pass  # the emulator has no git: any branch name exists

    def close_pr(self, pr_url: str) -> None:
        self.api.close_pr(SLUG, int(pr_url.rsplit("/", 1)[1]))

    def set_checks(self, head: str, state: CheckState) -> None:
        status = {"pending": "pending", "green": "success", "red": "failure"}[state]
        self.api.set_status(SLUG, head, "ci", status)

    def make_conflict(self, head: str) -> None:
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        assert pr.number is not None
        self.api.conflict_pr(SLUG, pr.number)

    def push(self, head: str) -> str:
        return self.api.push(SLUG, head)

    def add_branch_rule(self, base: str) -> None:
        self.api.protect_branch(SLUG, base, ["ci"])

    def protect(self, branch: str) -> None:
        self.api.protect_branch(SLUG, branch, [])

    def refuse_workflow_change(self, pr_url: str) -> None:
        self.api.pull(SLUG, int(pr_url.rsplit("/", 1)[1])).changes_workflow = True

    def deny_merges(self) -> None:
        self.api.grant(SLUG, "torca-bot", "read")
