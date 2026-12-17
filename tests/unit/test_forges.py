"""The ``Forge`` protocol (M2-E4-S1a)."""

from __future__ import annotations

import pytest

from torca.forges import FORGE_METHODS, CheckStatus, Forge, MergeResult, is_forge
from torca.publishers.fake import FakePublisher
from torca.publishers.github import GithubPublisher
from torca.publishers.repos import ReposPublisher


def test_forge_methods_match_the_protocol() -> None:
    members = {n for n in vars(Forge) if not n.startswith("_")}
    assert members == set(FORGE_METHODS)


def test_is_forge_names_only_complete_objects() -> None:
    class Partial:
        def open_pull_request(self, req: object) -> str:
            return ""

    assert not is_forge(Partial)
    assert not is_forge(Partial())
    assert not is_forge(object())
    assert not is_forge(ReposPublisher)


def test_fake_publisher_is_no_forge(tmp_path) -> None:
    assert not is_forge(FakePublisher(tmp_path))


@pytest.mark.xfail(strict=False, reason="M2-E4-S1b adds check_status and merge to GitHub")
def test_github_publisher_is_forge_after_s1b() -> None:
    assert is_forge(GithubPublisher)
    assert isinstance(GithubPublisher(token="env:UNUSED"), Forge)  # noqa: S106


def test_value_types() -> None:
    assert CheckStatus(state="green") == CheckStatus(state="green", failing=[], url=None)
    assert MergeResult(merged=False, reason="denied").sha is None
