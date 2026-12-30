"""The forge conformance suite (SPEC §12.2) against ``GiteaPublisher`` on the Gitea emulator."""

from __future__ import annotations

import respx
from torca_forge_gitea.publisher import GiteaPublisher
from torca_forge_gitea.testing import GiteaEmulator
from torca_testing.conformance.forge import ForgeConformance

from torca.contracts.jobspec import RepoRef
from torca.forges import CheckState
from torca.plugins import SecretResolver

TOKEN = "FAKE" + "0123456789abcdef0123456789abcdef"
SLUG = "example-org/app"
_STATES = {"pending": "pending", "green": "success", "red": "failure"}


class TestGiteaForge(ForgeConformance):
    repo = RepoRef(url=f"http://127.0.0.1:3000/{SLUG}.git", base_branch="main")

    def setup_method(self, method: object = None) -> None:
        self.router = respx.MockRouter(assert_all_called=False)
        self.server = GiteaEmulator(self.router, TOKEN)
        self.server.add_repo(SLUG)
        self.router.start()
        super().setup_method(method)

    def teardown_method(self, method: object = None) -> None:
        self.router.stop()

    def make_forge(self) -> GiteaPublisher:
        return GiteaPublisher(
            api_url=self.server.base_url,
            token="env:GITEA_TOKEN",  # noqa: S106 - a reference
            resolver=SecretResolver(environ={"GITEA_TOKEN": TOKEN}),
        )

    def seed_branch(self, head: str) -> None:
        self.server.add_branch(SLUG, head)

    def close_pr(self, pr_url: str) -> None:
        self.server.close_pr(SLUG, int(pr_url.rsplit("/", 1)[1]))

    def set_checks(self, head: str, state: CheckState) -> None:
        sha = self.server.repos[SLUG].branches[head]
        self.server.set_status(SLUG, sha, "ci", _STATES[state])

    def make_conflict(self, head: str) -> None:
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        assert pr.number is not None
        self.server.set_conflict(SLUG, pr.number)
