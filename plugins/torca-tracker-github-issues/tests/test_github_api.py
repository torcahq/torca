"""The GitHub issues client: pagination, parsing and the tracker error mapping."""

from __future__ import annotations

import json
import traceback
from typing import Any

import httpx
import pytest
import respx
from torca_tracker_github_issues.api import GithubIssuesApi

from torca.config.secrets import SecretResolver
from torca.plugins import TrackerError, TrackerNotFound, TrackerUnavailable

TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
API = "https://api.github.com"
REPO = "example-org/app"
BASE = f"{API}/repos/{REPO}"
WHEN = "2026-01-02T03:04:05Z"


def make_api(api_url: str = API, environ: dict[str, str] | None = None) -> GithubIssuesApi:
    resolver = SecretResolver(environ={"GH_TOKEN": TOKEN} if environ is None else environ)
    return GithubIssuesApi(token="env:GH_TOKEN", api_url=api_url, resolver=resolver)  # noqa: S106 - a reference


def issue(number: int, **extra: Any) -> dict[str, Any]:
    return {
        "number": number,
        "title": f"Issue {number}",
        "body": None,
        "labels": [{"name": "torca"}],
        "html_url": f"https://github.com/{REPO}/issues/{number}",
        "user": {"login": "octo-maintainer"},
        "state": "open",
        "updated_at": WHEN,
        **extra,
    }


def next_link(url: str) -> dict[str, str]:
    return {"Link": f'<{url}>; rel="next", <{url}>; rel="last"'}


@respx.mock
def test_list_issues_paginates_and_skips_prs() -> None:
    second = f"{API}/repositories/1/issues?labels=torca&state=open&per_page=100&page=2"
    route = respx.get(url__startswith=API).mock(
        side_effect=[
            httpx.Response(
                200, json=[issue(1), issue(2, pull_request={})], headers=next_link(second)
            ),
            httpx.Response(200, json=[issue(3)]),
        ]
    )
    api = make_api()
    found = api.list_issues(REPO, "torca")
    assert [i.number for i in found] == [1, 3]
    assert (found[0].body, found[0].labels, found[0].user) == ("", ["torca"], "octo-maintainer")
    first, then = (c.request for c in route.calls)
    assert first.url.path == f"/repos/{REPO}/issues"
    assert dict(first.url.params) == {"labels": "torca", "state": "open", "per_page": "100"}
    assert str(then.url) == second
    assert first.headers["Authorization"] == f"Bearer {TOKEN}"
    assert first.headers["X-GitHub-Api-Version"] == "2022-11-28"
    assert api.request_count == 2


@respx.mock
def test_next_link_to_another_server_is_not_followed() -> None:
    other = "https://example.org/issues?page=2"
    respx.get(f"{BASE}/issues").respond(200, json=[], headers=next_link(other))
    api = make_api()
    with pytest.raises(TrackerError, match="another server"):
        api.list_issues(REPO, "torca")
    assert api.request_count == 1


@respx.mock
def test_label_events_actor() -> None:
    url = f"{BASE}/issues/7/events"
    label = {"name": "torca"}
    respx.get(url).mock(
        side_effect=[
            httpx.Response(
                200,
                json=[
                    {
                        "event": "labeled",
                        "label": label,
                        "actor": {"login": "octo-maintainer"},
                        "created_at": WHEN,
                    },
                    {"event": "closed", "actor": None, "created_at": WHEN},
                ],
                headers=next_link(f"{url}?page=2"),
            ),
            httpx.Response(
                200,
                json=[{"event": "unlabeled", "label": label, "actor": None, "created_at": WHEN}],
            ),
        ]
    )
    events = make_api().label_events(REPO, 7)
    assert [(e.event, e.label, e.actor) for e in events] == [
        ("labeled", "torca", "octo-maintainer"),
        ("unlabeled", "torca", ""),
    ]


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        ({"permission": "admin", "role_name": "admin"}, "admin"),
        ({"permission": "write", "role_name": "maintain"}, "maintain"),
        ({"permission": "write", "role_name": "write"}, "write"),
        ({"permission": "read", "role_name": "triage"}, "triage"),
        ({"permission": "read", "role_name": "read"}, "read"),
        ({"permission": "none", "role_name": ""}, "none"),
        ({"permission": "write", "role_name": "custom-role"}, "write"),
        ({"permission": "read"}, "read"),
    ],
)
@respx.mock
def test_permission_values(reply: dict[str, str], expected: str) -> None:
    respx.get(f"{BASE}/collaborators/drive-by-user/permission").respond(200, json=reply)
    assert make_api().permission(REPO, "drive-by-user") == expected


@pytest.mark.parametrize(
    ("status", "headers", "message"),
    [
        (403, {"x-ratelimit-remaining": "0"}, "Forbidden"),
        (403, {"retry-after": "60"}, "Forbidden"),
        (403, {}, "You have exceeded a secondary rate limit."),
        (429, {}, "Too many requests"),
    ],
)
@respx.mock
def test_rate_limit_is_unavailable(status: int, headers: dict[str, str], message: str) -> None:
    respx.get(BASE).respond(status, headers=headers, json={"message": message})
    with pytest.raises(TrackerUnavailable):
        make_api().repo_private(REPO)


@respx.mock
def test_5xx_is_unavailable() -> None:
    respx.get(BASE).respond(502, text="<html>bad gateway</html>")
    with pytest.raises(TrackerUnavailable, match="502"):
        make_api().repo_private(REPO)


@pytest.mark.parametrize(
    "reply", [httpx.ConnectError("refused"), httpx.Response(200, text="<html></html>")]
)
@respx.mock
def test_no_answer_is_unavailable(reply: Exception | httpx.Response) -> None:
    respx.get(BASE).mock(side_effect=[reply])
    api = make_api()
    with pytest.raises(TrackerUnavailable):
        api.repo_private(REPO)
    assert api.request_count == 1


@pytest.mark.parametrize("status", [403, 404, 422])
@respx.mock
def test_404_is_tracker_error(status: int) -> None:
    respx.get(BASE).respond(status, json={"message": "Not Found"})
    with pytest.raises(TrackerError, match=f"{status}.*Not Found"):
        make_api().repo_private(REPO)


@respx.mock
def test_remove_missing_label_ok() -> None:
    route = respx.delete(url__startswith=f"{BASE}/issues/7/labels/").respond(404)
    make_api().remove_label(REPO, 7, "needs review/now")
    assert route.calls.last.request.url.raw_path.endswith(b"/labels/needs%20review%2Fnow")


@respx.mock
def test_writes() -> None:
    api_url = "http://127.0.0.1:4210/api/v3"
    base = f"{api_url}/repos/{REPO}"
    create = respx.post(f"{base}/issues/7/comments").respond(201, json={"id": 11})
    delete = respx.delete(f"{base}/issues/comments/11").respond(204)
    add = respx.post(f"{base}/issues/7/labels").respond(200, json=[])
    close = respx.patch(f"{base}/issues/7").respond(200, json={})
    respx.get(f"{base}/issues/7/comments").respond(
        200, json=[{"id": 11, "body": "hi", "user": {"login": "drive-by-user"}, "created_at": WHEN}]
    )
    respx.get(base).respond(200, json={"private": True})
    api = make_api(api_url + "/")
    assert api.create_comment(REPO, 7, "hi") == 11
    assert [(c.id, c.body, c.user) for c in api.list_comments(REPO, 7)] == [
        (11, "hi", "drive-by-user")
    ]
    api.delete_comment(REPO, 11)
    api.add_labels(REPO, 7, ["a", "b"])
    api.add_labels(REPO, 7, [])
    api.close_issue(REPO, 7)
    assert api.repo_private(REPO) is True
    assert json.loads(create.calls.last.request.content) == {"body": "hi"}
    assert json.loads(add.calls.last.request.content) == {"labels": ["a", "b"]}
    assert json.loads(close.calls.last.request.content) == {"state": "closed"}
    assert delete.called
    assert api.request_count == 6


@respx.mock
def test_names_that_change_the_address_are_refused() -> None:
    api = make_api()
    for repo in ("app", "example-org/..", "example-org/app/pulls", "example-org/app?x=1"):
        with pytest.raises(TrackerError):
            api.repo_private(repo)
    for label in ("", ".", ".."):
        with pytest.raises(TrackerError):
            api.remove_label(REPO, 7, label)
    for label in ("", "a,b"):
        with pytest.raises(TrackerError):
            api.list_issues(REPO, label)
    with pytest.raises(TrackerError):
        api.permission(REPO, "..")
    assert api.request_count == 0


@pytest.mark.parametrize(
    "reply",
    [
        httpx.Response(401, json={"message": f"Bad credentials {TOKEN}"}),
        httpx.Response(404, json={"message": f"echo {TOKEN}"}),
        httpx.Response(404, text="x" * 190 + TOKEN),
        httpx.Response(500, text=f"echo {TOKEN}"),
        httpx.LocalProtocolError(f"Illegal header value b'Bearer {TOKEN}'"),
    ],
)
@respx.mock
def test_token_not_in_errors(
    reply: Exception | httpx.Response, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG")
    respx.get(BASE).mock(side_effect=[reply])
    with pytest.raises((TrackerError, TrackerUnavailable)) as caught:
        make_api().repo_private(REPO)
    shown = "".join(traceback.format_exception(caught.value))
    assert TOKEN[:8] not in shown
    assert TOKEN[:8] not in caplog.text
    if isinstance(reply, httpx.Response) and reply.status_code == 401:
        assert "rejected" in str(caught.value)


def test_missing_token_is_tracker_error() -> None:
    api = make_api(environ={})
    with pytest.raises(TrackerError, match="GH_TOKEN"):
        api.repo_private(REPO)
    assert api.request_count == 0


@respx.mock
@pytest.mark.parametrize("status", [404, 410])
def test_404_and_410_are_not_found(status: int) -> None:
    respx.patch(f"{BASE}/issues/7").respond(status, json={"message": "whatever it says"})
    with pytest.raises(TrackerNotFound):
        make_api().close_issue(REPO, 7)


@respx.mock
def test_odd_issue_names_request_and_field_not_value() -> None:
    odd = "FAKE" + "value-that-must-not-show"
    respx.get(f"{BASE}/issues").respond(200, json=[issue(1), issue(2, labels=[{"x": odd}])])
    with pytest.raises(TrackerError) as caught:
        make_api().list_issues(REPO, "torca")
    message = str(caught.value)
    assert not isinstance(caught.value, TrackerNotFound)
    assert f"GitHub GET /repos/{REPO}/issues" in message
    assert "labels.0.name" in message
    assert odd not in message


@respx.mock
def test_odd_answers_are_tracker_errors() -> None:
    respx.get(f"{BASE}").respond(200, json={"name": "app"})
    respx.post(f"{BASE}/issues/1/comments").respond(201, json={"id": "not a number"})
    respx.get(f"{BASE}/issues/1/comments").respond(200, json={"not": "a list"})
    api = make_api()
    with pytest.raises(TrackerError, match="private"):
        api.repo_private(REPO)
    with pytest.raises(TrackerError, match=r"POST .*: id"):
        api.create_comment(REPO, 1, "hi")
    with pytest.raises(TrackerError, match="not a list"):
        api.list_comments(REPO, 1)


@respx.mock
def test_issue_state() -> None:
    respx.get(f"{BASE}/issues/3").respond(200, json=issue(3, state="closed"))
    respx.get(f"{BASE}/issues/4").respond(200, json={"number": 4})
    assert make_api().issue_state(REPO, 3) == "closed"
    with pytest.raises(TrackerError, match="state"):
        make_api().issue_state(REPO, 4)
