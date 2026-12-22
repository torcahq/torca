"""The forge conformance suite (SPEC §12.2) against the scripted :class:`FakeForge`."""

from __future__ import annotations

from torca.forges import CheckState, GuardedMerge, MergeResult
from torca.testing.conformance.merger import MergerForgeConformance
from torca.testing.fake_forge import FakeForge


class TestFakeForge(MergerForgeConformance):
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
        self.forge.script_guarded(pr.url, GuardedMerge(outcome="conflict"))

    def push(self, head: str) -> str:
        return self.forge.push(self.repo, head)

    def add_branch_rule(self, base: str) -> None:
        for pr in self.forge.prs:
            if pr.base == base:
                self.forge.script_guarded(pr.url, GuardedMerge(outcome="branch_rule"))

    def protect(self, branch: str) -> None:
        self.forge.protect(self.repo, branch)

    def refuse_workflow_change(self, pr_url: str) -> None:
        refused = GuardedMerge(outcome="workflow_refused", detail="it changes workflow files")
        self.forge.script_guarded(pr_url, refused)

    def deny_merges(self) -> None:
        self.forge.can_merge = False
