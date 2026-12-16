"""``allowed_repos`` matching by the URL that is used (SPEC §10.4 S6)."""

from __future__ import annotations

from pathlib import Path

import pytest

from torca.core.repo_allow import disallowed, entry_id, repo_id, url_allowed


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://github.com/Example-Org/Api.git", "github.com/example-org/api"),
        ("https://github.com/example-org/api/", "github.com/example-org/api"),
        ("http://GitHub.com:8443/example-org/api", "github.com/example-org/api"),
        ("ssh://git@github.com:22/example-org/api.git", "github.com/example-org/api"),
        ("git@github.com:example-org/api.git", "github.com/example-org/api"),
        ("https://example.com/group/sub/proj.git", "example.com/group/sub/proj"),
        ("file:///srv/repos/api.git", "file:/srv/repos/api"),
        ("/srv/repos/api.git", "file:/srv/repos/api"),
        ("https://github.com/", None),
        ("ftp://github.com/example-org/api", None),
        ("relative/path", None),
        ("", None),
    ],
)
def test_repo_id(url: str, expected: str | None) -> None:
    assert repo_id(url) == expected


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ("example-org/api", "github.com/example-org/api"),
        ("Example-Org/Api.git", "github.com/example-org/api"),
        ("example.com/group/proj", "example.com/group/proj"),
        ("https://example.com/example-org/api.git", "example.com/example-org/api"),
        ("git@example.com:example-org/api", "example.com/example-org/api"),
        ("/srv/repos/api.git", "file:/srv/repos/api"),
        ("not a repo", None),
    ],
)
def test_entry_id(entry: str, expected: str | None) -> None:
    assert entry_id(entry) == expected


def test_slug_entry_does_not_allow_other_hosts() -> None:
    """``owner/name`` means github.com: the same path on another host would get the token."""
    allowed = ["example-org/api"]
    assert url_allowed("https://github.com/example-org/api.git", allowed)
    assert url_allowed("git@github.com:example-org/api.git", allowed)
    assert not url_allowed("https://example.com/example-org/api.git", allowed)
    assert not url_allowed("https://github.com/example-org/api-other.git", allowed)
    assert not url_allowed("https://github.com/example-org/api/../../x/y.git", allowed)


def test_empty_list_allows_any() -> None:
    assert url_allowed("https://example.com/anything.git", [])
    assert disallowed("https://example.com/a/b", ["https://example.com/c/d"], "/nope", []) is None


def test_unknown_url_form_is_never_allowed() -> None:
    assert not url_allowed("relative/path", ["relative/path"])


def test_disallowed_checks_every_context_repo() -> None:
    allowed = ["example-org/api", "example-org/docs"]
    ok = disallowed(
        "https://github.com/example-org/api", ["https://github.com/example-org/docs"], None, allowed
    )
    assert ok is None
    secret = ["https://github.com/example-org/secret"]
    bad = disallowed("https://github.com/example-org/api", secret, None, allowed)
    assert bad is not None
    assert "example-org/secret" in bad


def test_missing_mirror_dir_is_not_checked(tmp_path: Path) -> None:
    """A mirror that does not exist is not used (plain clone), so it cannot leak the token."""
    url = "https://github.com/example-org/api"
    assert disallowed(url, [], str(tmp_path / "absent"), ["example-org/api"]) is None


def test_directory_that_is_not_a_repo_is_refused(tmp_path: Path) -> None:
    url = "https://github.com/example-org/api"
    reason = disallowed(url, [], str(tmp_path), ["example-org/api"])
    assert reason is not None
    assert "does not mirror" in reason
