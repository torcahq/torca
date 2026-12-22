"""The conformance suite of the optional merger methods (:class:`~torca.forges.MergerForge`).

A forge that has them passes :class:`~torca.testing.conformance.forge.ForgeConformance` and this
one. Subclass :class:`MergerForgeConformance` (it is a ``ForgeConformance``, so its hooks are
needed too) and fill in the extra hooks::

    class TestMyForge(MergerForgeConformance):
        def push(self, head): ...            # a new commit on `head`; return its id
        def add_branch_rule(self, base): ...  # a rule of `base` that refuses every merge
        def protect(self, branch): ...        # `branch` may not be deleted
        def deny_merges(self): ...            # the credential may read but not write
        def refuse_workflow_change(self, pr_url): ...  # merging it needs a right on workflows

Pull requests are opened into :attr:`MergerForgeConformance.lane_base`, never into a branch
torca refuses to merge into.
"""

# ruff: noqa: S101 - a test suite: pytest reports failed asserts

from __future__ import annotations

from typing import ClassVar

from torca.forges import GuardedMerge, MergerForge, is_merger_forge, never_merge_into
from torca.plugins import OpenPulls, PublishRequest
from torca.testing.conformance.forge import ForgeConformance

__all__ = ["MergerForgeConformance"]


class MergerForgeConformance(ForgeConformance):
    """Tests every forge with the merger methods must pass, on top of the forge suite."""

    #: The integration branch the merger tests merge into.
    lane_base: ClassVar[str] = "torca-stage"
    #: The ``branch_prefix`` of the branches the tests may delete.
    branch_prefix: ClassVar[str] = "torca"

    # ---------------------------------------------------------------------------------- hooks

    def push(self, head: str) -> str:
        """Add a commit to ``head``; return the new head commit."""
        raise NotImplementedError("MergerForgeConformance.push")

    def add_branch_rule(self, base: str) -> None:
        """Make a rule of ``base`` (required review, required check, ruleset) refuse merges."""
        raise NotImplementedError("MergerForgeConformance.add_branch_rule")

    def protect(self, branch: str) -> None:
        """Make ``branch`` impossible to delete."""
        raise NotImplementedError("MergerForgeConformance.protect")

    def deny_merges(self) -> None:
        """From now on the forge's credential may read but not merge or delete."""
        raise NotImplementedError("MergerForgeConformance.deny_merges")

    def refuse_workflow_change(self, pr_url: str) -> None:
        """Make ``pr_url`` change a workflow file that the credential may not merge."""
        raise NotImplementedError("MergerForgeConformance.refuse_workflow_change")

    # -------------------------------------------------------------------------------- helpers

    @property
    def merger(self) -> MergerForge:
        forge = self.forge
        assert isinstance(forge, MergerForge), "the forge has the merger methods"
        return forge

    def lane_request(self, head: str, title: str = "") -> PublishRequest:
        return PublishRequest(
            repo=self.repo,
            branch=head,
            base=self.lane_base,
            title=title or f"torca conformance: {head}",
            body_md="Opened by the torca merger conformance suite.",
            labels=["agent"],
        )

    def open_lane(self, name: str, title: str = "") -> tuple[str, str, str]:
        """Seed a head, open its pull request into the lane; ``(head, pr_url, head_sha)``."""
        head = self.new_head(name)
        self.seed_branch(head)
        url = self.forge.open_pull_request(self.lane_request(head, title))
        snapshot = self.merger.open_pulls(self.repo)
        pull = snapshot.with_url(url)
        assert pull is not None, "an open pull request is in the snapshot"
        assert pull.head_sha, "the snapshot gives the head commit"
        return head, url, pull.head_sha

    def merge(self, url: str, sha: str, base: str | None = None) -> GuardedMerge:
        return self.merger.merge_at(
            self.repo,
            url,
            base=base or self.lane_base,
            expected_head=sha,
            method="merge",
            title="Merge into the lane",
            message="Tested by torca.",
        )

    # ---------------------------------------------------------------------------------- tests

    def test_is_merger_forge(self) -> None:
        assert is_merger_forge(self.forge)
        assert isinstance(self.forge, MergerForge)
        assert not never_merge_into(self.lane_base)

    def test_snapshot_has_what_the_merger_needs(self) -> None:
        head, url, sha = self.open_lane("snapshot", title="Add the thing")
        snapshot = self.merger.open_pulls(self.repo)
        assert isinstance(snapshot, OpenPulls)
        pull = snapshot.with_head(head, self.lane_base)
        assert pull is not None
        assert pull.url == url
        assert pull.head_sha == sha
        assert pull.title == "Add the thing"
        assert pull.author
        assert pull.labels == ["agent"]
        assert pull.base == self.lane_base
        if snapshot.mergeable_known:  # a full read (not a fallback list) gives the base head
            assert snapshot.base_heads.get(self.lane_base)

    def test_merge_at_the_checked_head(self) -> None:
        head, url, sha = self.open_lane("merge-at")
        result = self.merger.merge_at(
            self.repo,
            url,
            base=self.lane_base,
            expected_head=sha,
            method="squash",
            title="Merge into the lane",
            message="Tested by torca.",
        )
        assert result.outcome == "merged", result
        assert result.sha
        assert self.forge.pr_state(self.repo, head) == "merged"
        assert self.merger.open_pulls(self.repo).with_url(url) is None

    def test_merge_at_a_moved_head_merges_nothing(self) -> None:
        head, url, sha = self.open_lane("moved")
        moved = self.push(head)
        assert moved != sha
        result = self.merge(url, sha)
        assert result.outcome == "head_moved", result
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_twice_is_already_merged(self) -> None:
        _head, url, sha = self.open_lane("twice")
        first = self.merge(url, sha)
        assert first.outcome == "merged"
        again = self.merge(url, sha)
        assert again.outcome == "already_merged", again

    def test_merged_pull_reads_the_base_and_the_commit(self) -> None:
        head, url, sha = self.open_lane("merged-pull")
        assert self.merger.merged_pull(self.repo, url) is None
        assert self.forge.pr_state(self.repo, head) == "open"
        merged = self.merge(url, sha)
        found = self.merger.merged_pull(self.repo, url)
        assert found is not None
        assert (found.base, found.sha) == (self.lane_base, merged.sha)

    def test_merge_at_a_conflict(self) -> None:
        head, url, sha = self.open_lane("conflict")
        self.make_conflict(head)
        result = self.merge(url, sha)
        assert result.outcome in ("conflict", "not_mergeable"), result
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_refused_by_a_branch_rule(self) -> None:
        head, url, sha = self.open_lane("rule")
        self.add_branch_rule(self.lane_base)
        result = self.merge(url, sha)
        assert result.outcome == "branch_rule", result
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_without_the_right(self) -> None:
        _head, url, sha = self.open_lane("denied")
        self.deny_merges()
        result = self.merge(url, sha)
        assert result.outcome == "denied", result

    def test_merge_at_a_workflow_change_without_the_right(self) -> None:
        head, url, sha = self.open_lane("workflow")
        self.refuse_workflow_change(url)
        result = self.merge(url, sha)
        assert result.outcome == "workflow_refused", result
        assert "workflow" in result.detail
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_never_into_a_production_branch(self) -> None:
        head, url, sha = self.open_lane("production")
        for base in ("main", "master", "production", "release/2.0", "MAIN"):
            result = self.merge(url, sha, base=base)
            assert result.outcome == "refused", (base, result)
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_never_into_an_added_branch(self) -> None:
        head, url, sha = self.open_lane("added")
        result = self.merger.merge_at(
            self.repo,
            url,
            base=self.lane_base,
            expected_head=sha,
            method="merge",
            title="Merge it",
            never=[self.lane_base.upper()],
        )
        assert result.outcome == "refused", result
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_merge_at_refuses_another_base(self) -> None:
        head, url, sha = self.open_lane("other-base")
        result = self.merge(url, sha, base=f"{self.lane_base}-other")
        assert result.outcome == "refused", result
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_retarget(self) -> None:
        _head, url, _ = self.open_lane("retarget")
        other = f"{self.lane_base}-next"
        assert self.merger.retarget(self.repo, url, other).outcome == "retargeted"
        assert self.merger.retarget(self.repo, url, other).outcome == "unchanged"
        pull = self.merger.open_pulls(self.repo).with_url(url)
        assert pull is not None
        assert pull.base == other

    def test_retarget_a_closed_pull_request_does_nothing(self) -> None:
        _, url, _ = self.open_lane("retarget-closed")
        self.close_pr(url)
        assert self.merger.retarget(self.repo, url, "elsewhere").outcome == "not_open"

    def test_delete_branch(self) -> None:
        head = self.new_head("delete")
        assert head.startswith(f"{self.branch_prefix}/")
        self.seed_branch(head)
        sha = self.push(head)
        prefix = self.branch_prefix
        moved = self.merger.delete_branch(self.repo, head, "0" * 40, branch_prefix=prefix)
        assert moved.outcome == "moved"
        assert self.merger.delete_branch(self.repo, head, sha, branch_prefix=prefix).outcome == (
            "deleted"
        )
        assert self.merger.delete_branch(self.repo, head, sha, branch_prefix=prefix).outcome == (
            "gone"
        )

    def test_delete_branch_keeps_a_protected_one(self) -> None:
        head = self.new_head("protected")
        self.seed_branch(head)
        sha = self.push(head)
        self.protect(head)
        result = self.merger.delete_branch(self.repo, head, sha, branch_prefix=self.branch_prefix)
        assert result.outcome == "kept", result

    def test_delete_branch_keeps_the_base_of_an_open_pull_request(self) -> None:
        base, _, _ = self.open_lane("stack-base")
        top = self.new_head("stack-top")
        self.seed_branch(top)
        url = self.forge.open_pull_request(self.lane_request(top).model_copy(update={"base": base}))
        sha = self.push(base)
        prefix = self.branch_prefix
        kept = self.merger.delete_branch(self.repo, base, sha, branch_prefix=prefix)
        assert kept.outcome == "kept", kept
        assert self.forge.pr_state(self.repo, top) == "open"
        assert self.merger.retarget(self.repo, url, self.lane_base).outcome == "retargeted"
        gone = self.merger.delete_branch(self.repo, base, sha, branch_prefix=prefix)
        assert gone.outcome == "deleted", gone

    def test_delete_branch_never_outside_the_prefix(self) -> None:
        for name in ("main", self.lane_base, f"{self.branch_prefix}", f"x{self.branch_prefix}/a"):
            result = self.merger.delete_branch(
                self.repo, name, "0" * 40, branch_prefix=self.branch_prefix
            )
            assert result.outcome == "outside_prefix", (name, result)
