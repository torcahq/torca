"""The models of GitHub's answers: extra fields, nulls, and an answer that does not fit."""

from __future__ import annotations

import httpx
import pytest

from torca.plugins import PublisherError
from torca.publishers.github_models import (
    AppInfo,
    BranchProtection,
    ChangedFile,
    CheckRunsPage,
    CompareAnswer,
    Installation,
    InstallationToken,
    ManifestConversion,
    MergeAnswer,
    PullDetail,
    PullSummary,
    RefAnswer,
    RepoAnswer,
    StatusPage,
    read,
    read_list,
)

_USER = {"login": "octocat", "id": 1, "node_id": "MDQ6VXNlcjE=", "type": "User"}


def _resp(data: object, method: str = "GET", url: str = "https://api.github.com/repos/o/r/pulls/3"):
    return httpx.Response(200, json=data, request=httpx.Request(method, url))


def test_pull_request_with_extra_fields() -> None:
    data = {
        "url": "https://api.github.com/repos/o/r/pulls/3",
        "html_url": "https://github.com/o/r/pull/3",
        "number": 3,
        "state": "open",
        "title": "private title",
        "user": _USER,
        "merged": False,
        "merged_at": None,
        "merge_commit_sha": None,
        "mergeable": None,
        "mergeable_state": "unknown",
        "draft": False,
        "changed_files": 2,
        "head": {"ref": "torca/x", "sha": "abc", "repo": {"id": 1}},
        "base": {"ref": "main", "sha": "def", "repo": {"id": 1}},
    }
    pull = read(_resp(data), PullDetail)
    assert (pull.number, pull.state, pull.mergeable, pull.changed_files) == (3, "open", None, 2)
    assert pull.head
    assert pull.head.sha == "abc"
    assert pull.base
    assert pull.base.ref == "main"
    summary = read_list(_resp([data]), PullSummary)
    assert summary[0].html_url.endswith("/pull/3")
    assert summary[0].merged_at is None


def test_pull_request_nulls_in_optional_fields() -> None:
    pull = read(
        _resp({"state": None, "head": None, "base": None, "changed_files": None}), PullDetail
    )
    assert pull.state is None
    assert pull.head is None
    assert pull.changed_files is None


def test_check_run_and_status_pages() -> None:
    runs = read(
        _resp(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 9, "name": "ci", "status": "completed", "conclusion": None, "app": {}}
                ],
            }
        ),
        CheckRunsPage,
    )
    assert runs.check_runs
    assert runs.check_runs[0].name == "ci"
    assert runs.check_runs[0].conclusion is None
    assert runs.sha is None
    page = read(
        _resp(
            {
                "state": "success",
                "sha": "abc",
                "total_count": 1,
                "statuses": [{"context": "lint", "state": "success", "description": None}],
            }
        ),
        StatusPage,
    )
    assert page.sha == "abc"
    assert page.statuses
    assert page.statuses[0].context == "lint"
    assert read(_resp({"statuses": None}), StatusPage).statuses is None


def test_merge_ref_compare_repo_and_protection() -> None:
    assert read(_resp({"sha": "abc", "merged": True, "message": "ok"}), MergeAnswer).sha == "abc"
    ref = read(
        _resp({"ref": "refs/heads/m", "object": {"sha": "abc", "type": "commit"}}), RefAnswer
    )
    assert ref.object
    assert ref.object.sha == "abc"
    assert read(_resp({"object": None}), RefAnswer).object is None
    cmp = read(
        _resp(
            {"status": "behind", "ahead_by": 0, "merge_base_commit": {"sha": "b", "node_id": "x"}}
        ),
        CompareAnswer,
    )
    assert cmp.merge_base_commit
    assert cmp.merge_base_commit.sha == "b"
    repo = read(
        _resp({"full_name": "o/r", "permissions": {"push": True, "admin": False}}), RepoAnswer
    )
    assert repo.permissions == {"push": True, "admin": False}
    assert read(_resp({"permissions": None}), RepoAnswer).permissions is None
    prot = read(
        _resp({"strict": True, "contexts": ["a"], "checks": [{"context": "b", "app_id": None}]}),
        BranchProtection,
    )
    assert prot.contexts == ["a"]
    assert prot.checks
    assert prot.checks[0].context == "b"
    files = read_list(
        _resp([{"filename": "a.py", "status": "renamed", "previous_filename": "b.py", "sha": "s"}]),
        ChangedFile,
    )
    assert files[0].previous_filename == "b.py"


def test_app_answers() -> None:
    assert read(_resp({"id": 7, "account": _USER}), Installation).id == 7
    info = read(_resp({"html_url": "https://github.com/apps/x", "slug": None, "id": 1}), AppInfo)
    assert info.html_url
    assert info.slug is None
    token = read(
        _resp(
            {
                "token": "ghs_x",
                "expires_at": "2030-01-01T00:00:00Z",
                "permissions": None,
                "repository_selection": "selected",
            }
        ),
        InstallationToken,
    )
    assert token.permissions is None
    made = read(
        _resp(
            {
                "id": 5,
                "slug": "s",
                "html_url": "https://github.com/apps/s",
                "pem": "PEM",
                "client_secret": None,
                "owner": _USER,
            }
        ),
        ManifestConversion,
    )
    assert made.client_secret is None
    assert made.webhook_secret is None


def test_missing_field_names_request_and_field_not_body() -> None:
    body = {"token": "ghs_SECRET_TOKEN", "private": "do not show", "expires_at": 12}
    resp = _resp(body, "POST", "https://api.github.com/app/installations/1/access_tokens")
    with pytest.raises(PublisherError) as caught:
        read(resp, InstallationToken)
    text = str(caught.value)
    assert "POST /app/installations/1/access_tokens" in text
    assert "expires_at" in text
    for secret in ("ghs_SECRET_TOKEN", "do not show"):
        assert secret not in text

    with pytest.raises(PublisherError, match=r"GET /repos/o/r/pulls/3.*html_url") as caught:
        read_list(_resp([{"title": "private text"}]), PullSummary)
    assert "private text" not in str(caught.value)


def test_not_json_and_wrong_shape() -> None:
    bad = httpx.Response(
        200, text="secret words", request=httpx.Request("GET", "https://api.github.com/x")
    )
    with pytest.raises(PublisherError, match="GET /x is not JSON") as caught:
        read(bad, MergeAnswer)
    assert "secret words" not in str(caught.value)
    with pytest.raises(PublisherError, match="does not fit"):
        read(_resp(["not", "an", "object"]), MergeAnswer)
    with pytest.raises(PublisherError, match="does not fit"):
        read_list(_resp({"not": "a list"}), PullSummary)
