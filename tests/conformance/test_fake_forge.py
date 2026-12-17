"""The forge conformance suite (SPEC §12.2) against the scripted :class:`FakeForge`."""

from __future__ import annotations

from torca.forges import CheckState, MergeResult
from torca.testing.conformance.forge import ForgeConformance
from torca.testing.fake_forge import FakeForge


class TestFakeForge(ForgeConformance):
    forge: FakeForge

    def make_forge(self) -> FakeForge:
        return FakeForge()

    def seed_branch(self, head: str) -> None:
        self.forge.seed_branch(self.repo, head)

    def close_pr(self, pr_url: str) -> None:
        self.forge.close(pr_url)

    def set_checks(self, head: str, state: CheckState) -> None:
        self.forge.script_checks(head, [state])

    def make_conflict(self, head: str) -> None:
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        self.forge.script_merge(pr.url, MergeResult(merged=False, reason="conflict"))
