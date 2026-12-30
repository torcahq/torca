"""Typed errors and answers of the GitLab publisher (FORGE-ERRORS)."""

from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest
from torca_forge_gitlab.publisher import GitlabPublisher

from torca.contracts.jobspec import RepoRef
from torca.core import outage
from torca.plugins import (
    PublisherError,
    PublisherUnavailable,
    SecretResolver,
)

SECRET = "FAKE" + "0123456789abcdef0123456789abcdef"
ODD = "FAKE" + "value-that-must-not-show"
Handler = Callable[[httpx.Request], httpx.Response]
REPO = RepoRef(url="http://gitlab.test/example-org/app.git", base_branch="main")


def gitlab(handler: Handler) -> GitlabPublisher:
    return GitlabPublisher(
        api_url="http://gitlab.test/api/v4",
        token="env:T",  # noqa: S106 - a reference, not a token
        resolver=SecretResolver(environ={"T": SECRET}),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        clock=lambda: 1000.0,
    )


def _refused(_: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused")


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
def test_outage_is_unavailable(handler: Handler) -> None:
    forge = gitlab(handler)
    with pytest.raises(PublisherUnavailable) as caught:
        forge.find_pr(REPO, "torca/1-x/r1")
    assert str(caught.value).startswith("GitLab ")
    assert outage.is_outage(caught.value)
    assert outage.forge_name(forge.type) == "GitLab"
    if "429" in str(caught.value):
        assert caught.value.retry_after_s == 30.0


def test_refusal_is_no_outage() -> None:
    forge = gitlab(lambda _: httpx.Response(404, json={"message": "not found"}))
    with pytest.raises(PublisherError) as caught:
        forge.find_pr(REPO, "torca/1-x/r1")
    assert not isinstance(caught.value, PublisherUnavailable)
    assert not outage.is_outage(caught.value)


def test_gitlab_odd_answer_names_request_and_field_not_value() -> None:
    item = {"source_branch": "torca/1-x/r1", "web_url": {"secret": ODD}}
    forge = gitlab(lambda _: httpx.Response(200, json=[item]))
    with pytest.raises(PublisherError) as caught:
        forge.find_pr(REPO, "torca/1-x/r1")
    message = str(caught.value)
    assert "GitLab GET /projects/example-org%2Fapp/merge_requests" in message
    assert "0.web_url" in message
    assert ODD not in message


def test_gitlab_answer_without_json_is_an_error() -> None:
    forge = gitlab(lambda _: httpx.Response(200, text="<html>login</html>"))
    with pytest.raises(PublisherError, match="without JSON"):
        forge.find_pr(REPO, "torca/1-x/r1")


def test_gitlab_merge_without_commit_id_is_an_error() -> None:
    url = "http://gitlab.test/example-org/app/-/merge_requests/7"

    def handler(request: httpx.Request) -> httpx.Response:
        state = "merged" if request.method == "PUT" else "opened"
        return httpx.Response(200, json={"iid": 7, "web_url": url, "state": state})

    with pytest.raises(PublisherError, match="names no commit"):
        gitlab(handler).merge(REPO, url, "merge")


def test_gitlab_merge_names_its_commit() -> None:
    url = "http://gitlab.test/example-org/app/-/merge_requests/7"
    sha = "a" * 40

    def handler(request: httpx.Request) -> httpx.Response:
        body = {"iid": 7, "web_url": url, "state": "opened", "sha": "b" * 40}
        if request.method == "PUT":
            body |= {"state": "merged", "merge_commit_sha": sha}
        return httpx.Response(200, json=body)

    result = gitlab(handler).merge(REPO, url, "merge")
    assert (result.merged, result.sha, result.reason) == (True, sha, "ok")
