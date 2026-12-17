"""The conformance suite every :class:`~torca.forges.Forge` must pass (SPEC §12.2).

Subclass :class:`ForgeConformance` in a test module whose class name starts with ``Test`` and fill
in the hooks; pytest then runs every ``test_*`` method against your forge::

    from torca.testing.conformance.forge import ForgeConformance

    class TestMyForge(ForgeConformance):
        repo = RepoRef(url="https://forge.example.com/example-org/app.git", base_branch="main")

        def make_forge(self):
            return MyForge(token="env:MY_FORGE_TOKEN")

        def seed_branch(self, head):
            ...  # push a commit on `head` that the base branch does not have

        def close_pr(self, pr_url):
            ...

        def set_checks(self, head, state):
            ...  # e.g. post a commit status "pending", "success" or "failure"

        def make_conflict(self, head):
            ...  # e.g. commit a conflicting change to the base branch

The forge under test is :attr:`ForgeConformance.forge`, built by :meth:`make_forge` before each
test, so the other hooks can use it. Every test works on a fresh head branch from
:meth:`new_head`. The suite needs only the standard library and torca, not pytest fixtures, so it
runs from any package.
"""

# ruff: noqa: S101 - a test suite: pytest reports failed asserts

from __future__ import annotations

import uuid
from typing import ClassVar

from torca.contracts.jobspec import RepoRef
from torca.forges import CheckState, Forge, is_forge
from torca.plugins import CheckResult, PublishRequest

__all__ = ["ForgeConformance"]


class ForgeConformance:
    """Tests every forge must pass. Override the hooks; leave the ``test_*`` methods alone."""

    #: The repository the tests open pull requests in.
    repo: ClassVar[RepoRef] = RepoRef(
        url="https://forge.example.com/example-org/app.git", base_branch="main"
    )
    #: Prefix of the head branches the tests create.
    head_prefix: ClassVar[str] = "torca/conformance"

    forge: Forge

    # ---------------------------------------------------------------------------------- hooks

    def make_forge(self) -> Forge:
        """Build the forge under test."""
        raise NotImplementedError("ForgeConformance.make_forge")

    def seed_branch(self, head: str) -> None:
        """Make ``head`` exist on the forge, one commit ahead of the base branch."""
        raise NotImplementedError("ForgeConformance.seed_branch")

    def close_pr(self, pr_url: str) -> None:
        """Close the open pull request ``pr_url`` without merging it."""
        raise NotImplementedError("ForgeConformance.close_pr")

    def set_checks(self, head: str, state: CheckState) -> None:
        """Make the checks of ``head`` read ``state`` from now on (``red``: one failing check)."""
        raise NotImplementedError("ForgeConformance.set_checks")

    def make_conflict(self, head: str) -> None:
        """Make the pull request of ``head`` conflict with its base branch."""
        raise NotImplementedError("ForgeConformance.make_conflict")

    # -------------------------------------------------------------------------------- helpers

    def setup_method(self, method: object = None) -> None:
        self.forge = self.make_forge()

    def new_head(self, name: str) -> str:
        """A head branch no other test uses."""
        return f"{self.head_prefix}/{name}-{uuid.uuid4().hex[:8]}"

    def request(self, head: str, *, draft: bool = False) -> PublishRequest:
        return PublishRequest(
            repo=self.repo,
            branch=head,
            base=self.repo.base_branch,
            title=f"torca conformance: {head}",
            body_md="Opened by the torca forge conformance suite.",
            draft=draft,
        )

    def open_seeded(self, name: str) -> tuple[str, str]:
        """Seed a fresh head and open its pull request; return ``(head, pr_url)``."""
        head = self.new_head(name)
        self.seed_branch(head)
        return head, self.forge.open_pull_request(self.request(head))

    # ---------------------------------------------------------------------------------- tests

    def test_is_forge(self) -> None:
        assert is_forge(self.forge)
        assert isinstance(self.forge, Forge)

    def test_open_pull_request_is_idempotent(self) -> None:
        head, url = self.open_seeded("idempotent")
        assert isinstance(url, str)
        assert url
        assert self.forge.open_pull_request(self.request(head)) == url

    def test_find_pr_after_open(self) -> None:
        head = self.new_head("find")
        self.seed_branch(head)
        assert self.forge.find_pr(self.repo, head) is None
        url = self.forge.open_pull_request(self.request(head))
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        assert pr.url == url
        assert pr.head == head
        assert pr.state == "open"

    def test_pr_state_none_without_pr(self) -> None:
        assert self.forge.pr_state(self.repo, self.new_head("nothing")) == "none"

    def test_pr_state_open(self) -> None:
        head, _ = self.open_seeded("state-open")
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_pr_state_merged(self) -> None:
        head, url = self.open_seeded("state-merged")
        result = self.forge.merge(self.repo, url, "merge")
        assert result.merged, result
        assert self.forge.pr_state(self.repo, head) == "merged"
        pr = self.forge.find_pr(self.repo, head)
        assert pr is not None
        assert pr.state == "merged"

    def test_pr_state_closed(self) -> None:
        head, url = self.open_seeded("state-closed")
        self.close_pr(url)
        assert self.forge.pr_state(self.repo, head) == "closed"

    def test_check_status_pending_then_green(self) -> None:
        head, _ = self.open_seeded("checks-green")
        self.set_checks(head, "pending")
        pending = self.forge.check_status(self.repo, head)
        assert pending.state == "pending"
        assert pending.failing == []
        self.set_checks(head, "green")
        green = self.forge.check_status(self.repo, head)
        assert green.state == "green"
        assert green.failing == []

    def test_check_status_pending_then_red(self) -> None:
        head, _ = self.open_seeded("checks-red")
        self.set_checks(head, "pending")
        assert self.forge.check_status(self.repo, head).state == "pending"
        self.set_checks(head, "red")
        red = self.forge.check_status(self.repo, head)
        assert red.state == "red"
        assert red.failing, "a red status names its failing checks"
        assert all(isinstance(name, str) and name for name in red.failing)

    def test_merge_ok(self) -> None:
        _, url = self.open_seeded("merge-ok")
        result = self.forge.merge(self.repo, url, "squash")
        assert result.merged
        assert result.reason == "ok"
        assert result.sha

    def test_merge_conflict(self) -> None:
        head, url = self.open_seeded("merge-conflict")
        self.make_conflict(head)
        result = self.forge.merge(self.repo, url, "merge")
        assert not result.merged
        assert result.reason == "conflict"
        assert result.sha is None
        assert self.forge.pr_state(self.repo, head) == "open"

    def test_healthcheck_shape(self) -> None:
        result = self.forge.healthcheck()
        assert isinstance(result, CheckResult)
        assert isinstance(result.ok, bool)
        assert isinstance(result.detail, str)
