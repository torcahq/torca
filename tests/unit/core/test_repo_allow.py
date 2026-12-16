"""``allowed_repos`` matching by the URL that is used (SPEC §10.4 S6)."""

from __future__ import annotations

from pathlib import Path

import pytest

from torca.core.repo_allow import disallowed, entry_ids, repo_id, same_repo, url_allowed


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://github.com/Example-Org/Api.git", "https:github.com/example-org/api"),
        ("https://github.com:443/example-org/api/", "https:github.com/example-org/api"),
        ("https://github.com:8443/example-org/api", "https:github.com:8443/example-org/api"),
        ("http://github.com/example-org/api", "http:github.com/example-org/api"),
        ("git://github.com/example-org/api", "git:github.com/example-org/api"),
        ("ssh://git@github.com:22/example-org/api.git", "ssh:github.com/example-org/api"),
        ("ssh://git@github.com:2222/example-org/api", "ssh:github.com:2222/example-org/api"),
        ("git@github.com:example-org/api.git", "ssh:github.com/example-org/api"),
        ("https://example.com/group/sub/proj.git", "https:example.com/group/sub/proj"),
        ("file:///srv/repos/api.git", "file:/srv/repos/api"),
        ("/srv/repos/api.git", "file:/srv/repos/api"),
        ("https://github.com/", None),
        ("https://github.com:notaport/x/y", None),
        ("ftp://github.com/example-org/api", None),
        ("file://otherhost/srv/api", None),
        ("a:b@github.com:example-org/api", None),
        ("git@evil@github.com:example-org/api", None),
        ("relative/path", None),
        ("", None),
    ],
)
def test_repo_id(url: str, expected: str | None) -> None:
    assert repo_id(url) == expected


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ("example-org/api", {"https:github.com/example-org/api", "ssh:github.com/example-org/api"}),
        (
            "Example-Org/Api.git",
            {"https:github.com/example-org/api", "ssh:github.com/example-org/api"},
        ),
        ("example.com/group/proj", {"https:example.com/group/proj", "ssh:example.com/group/proj"}),
        ("https://example.com/example-org/api.git", {"https:example.com/example-org/api"}),
        ("http://example.com/example-org/api", {"http:example.com/example-org/api"}),
        ("git@example.com:example-org/api", {"ssh:example.com/example-org/api"}),
        ("/srv/repos/api.git", {"file:/srv/repos/api"}),
        ("not a repo", set()),
        ("single", set()),
    ],
)
def test_entry_ids(entry: str, expected: set[str]) -> None:
    assert entry_ids(entry) == expected


def test_cleartext_and_other_ports_need_an_explicit_entry() -> None:
    """A slug never lets the token travel over http://, git:// or another port."""
    allowed = ["example-org/api"]
    assert not url_allowed("http://github.com/example-org/api.git", allowed)
    assert not url_allowed("git://github.com/example-org/api.git", allowed)
    assert not url_allowed("https://github.com:8443/example-org/api.git", allowed)
    assert url_allowed("http://example.com/x/y", ["http://example.com/x/y.git"])


def test_same_repo_ignores_transport_only() -> None:
    assert same_repo("git@github.com:example-org/api.git", "https://github.com/example-org/api")
    assert not same_repo(
        "https://github.com/example-org/api", "https://example.com/example-org/api"
    )
    assert not same_repo("/srv/api.git", "https://github.com/srv/api")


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


def test_mirror_with_two_origin_urls_is_refused(tmp_path: Path) -> None:
    import subprocess

    mirror = tmp_path / "m.git"
    subprocess.run(["git", "init", "-q", "--bare", str(mirror)], check=True)  # noqa: S603, S607
    for url in ("https://github.com/example-org/api", "https://example.com/x/y"):
        subprocess.run(  # noqa: S603
            ["git", "config", "--file", str(mirror / "config"), "--add", "remote.origin.url", url],  # noqa: S607
            check=True,
        )
    reason = disallowed("https://github.com/example-org/api", [], str(mirror), ["example-org/api"])
    assert reason is not None
    assert "does not mirror" in reason
