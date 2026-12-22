"""Typed errors and answers of the Gitea and GitLab publishers (FORGE-ERRORS)."""

from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest

from torca.contracts.jobspec import RepoRef
from torca.core import outage
from torca.plugins import (
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    SecretResolver,
)
from torca.publishers.gitea import GiteaPublisher
from torca.publishers.gitlab import GitlabPublisher

SECRET = "FAKE" + "0123456789abcdef0123456789abcdef"
ODD = "FAKE" + "value-that-must-not-show"
Handler = Callable[[httpx.Request], httpx.Response]
Forge = GiteaPublisher | GitlabPublisher


def gitea(handler: Handler) -> GiteaPublisher:
    return GiteaPublisher(
        api_url="http://gitea.test/api/v1",
        token="env:T",  # noqa: S106 - a reference, not a token
        resolver=SecretResolver(environ={"T": SECRET}),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        clock=lambda: 1000.0,
    )


def gitlab(handler: Handler) -> GitlabPublisher:
    return GitlabPublisher(
        api_url="http://gitlab.test/api/v4",
        token="env:T",  # noqa: S106 - a reference, not a token
        resolver=SecretResolver(environ={"T": SECRET}),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        clock=lambda: 1000.0,
    )


REPOS = {
    "Gitea": RepoRef(url="http://gitea.test/example-org/app.git", base_branch="main"),
    "GitLab": RepoRef(url="http://gitlab.test/example-org/app.git", base_branch="main"),
}
MAKERS: dict[str, Callable[[Handler], Forge]] = {"Gitea": gitea, "GitLab": gitlab}


def _refused(_: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused")


@pytest.mark.parametrize("name", ["Gitea", "GitLab"])
@pytest.mark.parametrize(
    "handler",
    [
        _refused,
        lambda _: httpx.Response(503, json={"message": "maintenance"}),
        lambda _: httpx.Response(502, text="<html>bad gateway</html>"),
        lambda _: httpx.Response(429, headers={"retry-after": "30"}, json={"message": "slow"}),
    ],
    ids=["no-connection", "503", "502-html", "429"],
)
def test_outage_is_unavailable(name: str, handler: Handler) -> None:
    forge = MAKERS[name](handler)
    with pytest.raises(PublisherUnavailable) as caught:
        forge.find_pr(REPOS[name], "torca/1-x/r1")
    assert str(caught.value).startswith(f"{name} ")
    assert outage.is_outage(caught.value)
    assert outage.forge_name(forge.type) == name
    if "429" in str(caught.value):
        assert caught.value.retry_after_s == 30.0


@pytest.mark.parametrize("name", ["Gitea", "GitLab"])
def test_refusal_is_no_outage(name: str) -> None:
    forge = MAKERS[name](lambda _: httpx.Response(404, json={"message": "not found"}))
    with pytest.raises(PublisherError) as caught:
        forge.find_pr(REPOS[name], "torca/1-x/r1")
    assert not isinstance(caught.value, PublisherUnavailable)
    assert not outage.is_outage(caught.value)


def test_auth_is_no_outage() -> None:
    forge = gitea(lambda _: httpx.Response(401, json={"message": "bad token"}))
    with pytest.raises(PublisherAuthError) as caught:
        forge.find_pr(REPOS["Gitea"], "torca/1-x/r1")
    assert not outage.is_outage(caught.value)


def test_gitea_odd_answer_names_request_and_field_not_value() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page")
        if page == "1":
            head = {"ref": "torca/1-x/r1", "sha": ODD}
            return httpx.Response(200, json=[{"number": ODD, "html_url": "u", "head": head}])
        return httpx.Response(200, json=[])

    with pytest.raises(PublisherError) as caught:
        gitea(handler).find_pr(REPOS["Gitea"], "torca/1-x/r1")
    message = str(caught.value)
    assert "Gitea GET /repos/example-org/app/pulls" in message
    assert "0.number" in message
    assert ODD not in message
    assert not isinstance(caught.value, PublisherUnavailable)


def test_gitlab_odd_answer_names_request_and_field_not_value() -> None:
    item = {"source_branch": "torca/1-x/r1", "web_url": {"secret": ODD}}
    forge = gitlab(lambda _: httpx.Response(200, json=[item]))
    with pytest.raises(PublisherError) as caught:
        forge.find_pr(REPOS["GitLab"], "torca/1-x/r1")
    message = str(caught.value)
    assert "GitLab GET /projects/example-org%2Fapp/merge_requests" in message
    assert "0.web_url" in message
    assert ODD not in message


def test_gitlab_answer_without_json_is_an_error() -> None:
    forge = gitlab(lambda _: httpx.Response(200, text="<html>login</html>"))
    with pytest.raises(PublisherError, match="without JSON"):
        forge.find_pr(REPOS["GitLab"], "torca/1-x/r1")


def test_gitea_merge_without_commit_id_is_an_error() -> None:
    url = "http://gitea.test/example-org/app/pulls/7"
    merged = {"value": False}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            merged["value"] = True
            return httpx.Response(200)
        state = "closed" if merged["value"] else "open"
        return httpx.Response(
            200, json={"number": 7, "html_url": url, "state": state, "merged": merged["value"]}
        )

    with pytest.raises(PublisherError, match="names no merge_commit_sha"):
        gitea(handler).merge(REPOS["Gitea"], url, "merge")


def test_gitlab_merge_without_commit_id_is_an_error() -> None:
    url = "http://gitlab.test/example-org/app/-/merge_requests/7"

    def handler(request: httpx.Request) -> httpx.Response:
        state = "merged" if request.method == "PUT" else "opened"
        return httpx.Response(200, json={"iid": 7, "web_url": url, "state": state})

    with pytest.raises(PublisherError, match="names no commit"):
        gitlab(handler).merge(REPOS["GitLab"], url, "merge")


def test_gitlab_merge_names_its_commit() -> None:
    url = "http://gitlab.test/example-org/app/-/merge_requests/7"
    sha = "a" * 40

    def handler(request: httpx.Request) -> httpx.Response:
        body = {"iid": 7, "web_url": url, "state": "opened", "sha": "b" * 40}
        if request.method == "PUT":
            body |= {"state": "merged", "merge_commit_sha": sha}
        return httpx.Response(200, json=body)

    result = gitlab(handler).merge(REPOS["GitLab"], url, "merge")
    assert (result.merged, result.sha, result.reason) == (True, sha, "ok")
