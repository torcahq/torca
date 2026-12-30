"""The forge conformance suite (SPEC §12.2) against :class:`GitlabPublisher` on the emulator."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
import respx
from torca_forge_gitlab.publisher import GitlabPublisher
from torca_forge_gitlab.testing import GitlabEmulator
from torca_testing.conformance.forge import ForgeConformance

from torca.config.secrets import SecretResolver
from torca.contracts.jobspec import RepoRef
from torca.forges import CheckState

TOKEN = "glpat-" + "FAKE" + "0123456789abcdef"
_PIPELINE = {"pending": "running", "green": "success", "red": "failed"}


class TestGitlabForge(ForgeConformance):
    repo = RepoRef(url="https://gitlab.com/example-org/app.git", base_branch="main")
    forge: GitlabPublisher

    @pytest.fixture(autouse=True)
    def _emulator(self) -> Iterator[None]:
        # Runs after setup_method built the forge; the forge sends nothing until a test calls it.
        with respx.mock(assert_all_called=False) as router:
            self.gitlab = GitlabEmulator(router)
            self.gitlab.add_project("example-org/app")
            self.gitlab.add_token(TOKEN)
            yield

    def make_forge(self) -> GitlabPublisher:
        return GitlabPublisher(
            token="env:GITLAB_TOKEN",  # noqa: S106 - a reference
            resolver=SecretResolver(environ={"GITLAB_TOKEN": TOKEN}),
        )

    def seed_branch(self, head: str) -> None:
        pass  # the emulator has no git: every branch exists

    def close_pr(self, pr_url: str) -> None:
        self.gitlab.find(pr_url).state = "closed"

    def set_checks(self, head: str, state: CheckState) -> None:
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        failed = ("test",) if state == "red" else ()
        self.gitlab.set_pipeline(self.gitlab.find(pr.url), _PIPELINE[state], failed=failed)

    def make_conflict(self, head: str) -> None:
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        mr = self.gitlab.find(pr.url)
        mr.has_conflicts = True
        mr.detailed_merge_status = "conflict"
