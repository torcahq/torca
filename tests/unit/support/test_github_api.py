from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
import respx

from tests.support.github_api import GithubEmulator, github_api
from torca.contracts.jobspec import RepoRef
from torca.plugins import PublisherAuthError, PublisherError
from torca.publishers.github import GithubPublisher

__all__ = ["github_api"]  # the imported fixture

API = "https://api.github.com"
SLUG = "example-org/app"
REPO_PATH = f"/repos/{SLUG}"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
OTHER_TOKEN = "ghp_" + "FAKE" + "other0123456789abcdefghijklm"
BRANCH = "torca/42-fix-login/r1"


@pytest.fixture
def gh(github_api: GithubEmulator) -> GithubEmulator:
    github_api.add_repo(SLUG)
    github_api.add_user("octo-maintainer", TOKEN)
    github_api.add_user("drive-by-user", OTHER_TOKEN)
    github_api.grant(SLUG, "octo-maintainer", "write")
    return github_api


def client_for(token: str, base_url: str = API) -> httpx.Client:
    return httpx.Client(base_url=base_url, headers={"Authorization": f"Bearer {token}"})


@pytest.fixture
def client(gh: GithubEmulator) -> Iterator[httpx.Client]:
    with client_for(TOKEN) as c:
        yield c


def open_pr(client: httpx.Client, head: str = BRANCH) -> httpx.Response:
    body = {"title": "Fix login", "head": head, "base": "main", "body": "b"}
    return client.post(f"{REPO_PATH}/pulls", json=body)


def test_pagination(gh: GithubEmulator, client: httpx.Client):
    for n in range(5):
        gh.add_issue(SLUG, f"issue {n}", labels=["torca"])
    gh.add_issue(SLUG, "unlabelled")
    params = {"labels": "torca", "per_page": "2"}
    first = client.get(f"{REPO_PATH}/issues", params=params)
    assert set(first.links) == {"next", "last"}
    assert first.links["last"]["url"].endswith("page=3")
    seen = [i["number"] for i in first.json()]
    page = first
    while "next" in page.links:
        page = client.get(page.links["next"]["url"])
        seen += [i["number"] for i in page.json()]
    assert seen == [5, 4, 3, 2, 1]
    assert set(page.links) == {"first", "prev"}
    assert gh.requests[-1].query == {**params, "page": "3"}
    assert "link" not in client.get(f"{REPO_PATH}/issues").headers


def test_comment_ids_monotonic(gh: GithubEmulator, client: httpx.Client):
    number = gh.add_issue(SLUG, "a")
    url = f"{REPO_PATH}/issues/{number}/comments"
    first, second = (client.post(url, json={"body": t}).json()["id"] for t in ("1", "2"))
    assert client.delete(f"{REPO_PATH}/issues/comments/{second}").status_code == 204
    third = client.post(url, json={"body": "3"}).json()["id"]
    assert first < second < third
    assert [c["id"] for c in client.get(url).json()] == [first, third]
    assert client.delete(f"{REPO_PATH}/issues/comments/{second}").status_code == 404
    assert gh.requests[0].body == {"body": "1"}


def test_label_event_actor_recorded(gh: GithubEmulator, client: httpx.Client):
    number = gh.add_issue(SLUG, "a", user="drive-by-user")
    gh.label(SLUG, number, "torca", actor="octo-maintainer")
    issue = f"{REPO_PATH}/issues/{number}"
    client.post(f"{issue}/labels", json={"labels": ["needs info/api", "torca"]})
    removed = client.delete(f"{issue}/labels/needs%20info%2Fapi")
    assert removed.json() == [{"name": "torca"}]
    events = client.get(f"{issue}/events").json()
    assert [(e["event"], e["label"]["name"], e["actor"]["login"]) for e in events] == [
        ("labeled", "torca", "octo-maintainer"),
        ("labeled", "needs info/api", "octo-maintainer"),
        ("unlabeled", "needs info/api", "octo-maintainer"),
    ]


def test_inject_5xx_and_429(gh: GithubEmulator, client: httpx.Client):
    gh.fail_next("/repos/*/issues", 502, times=2)
    gh.fail_next("/user", 429)
    assert [client.get(f"{REPO_PATH}/issues").status_code for _ in range(3)] == [502, 502, 200]
    limited = client.get("/user")
    assert limited.status_code == 429
    assert limited.headers["x-ratelimit-remaining"] == "0"
    assert client.get("/user").json()["login"] == "octo-maintainer"
    gh.fail_next(f"{REPO_PATH}/pulls", 503)
    assert open_pr(client).status_code == 503
    assert open_pr(client).status_code == 201  # the failed request created nothing


def test_pull_create_conflict_422(gh: GithubEmulator, client: httpx.Client):
    first = open_pr(client)
    assert first.status_code == 201
    again = open_pr(client, head=f"example-org:{BRANCH}")
    assert again.status_code == 422
    assert "already exists" in again.json()["errors"][0]["message"]
    gh.close_pr(SLUG, first.json()["number"])
    assert open_pr(client).status_code == 201
    listed = client.get(
        f"{REPO_PATH}/pulls", params={"head": f"example-org:{BRANCH}", "state": "all"}
    )
    assert [p["state"] for p in listed.json()] == ["open", "closed"]


def test_squash_merge_sets_merged_at(gh: GithubEmulator, client: httpx.Client):
    number = open_pr(client).json()["number"]
    url = f"{REPO_PATH}/pulls/{number}"
    assert client.get(url).json()["merged_at"] is None
    gh.merge_pr(SLUG, number, "squash")
    pr = client.get(url).json()
    assert (pr["state"], pr["merged"]) == ("closed", True)
    assert pr["merged_at"] == pr["closed_at"] is not None
    reopened = client.patch(f"{REPO_PATH}/issues/{number}", json={"state": "open"})
    assert reopened.status_code == 422
    with pytest.raises(ValueError, match="not an open pull request"):
        gh.close_pr(SLUG, number)


@pytest.mark.parametrize("header", [None, "Bearer wrong", f"token {TOKEN}"])
def test_bad_token_401(gh: GithubEmulator, header: str | None):
    headers = {"Authorization": header} if header else {}
    response = httpx.get(f"{API}/user", headers=headers)
    assert response.status_code == 401
    assert response.json() == {"message": "Bad credentials"}


def test_permissions(gh: GithubEmulator, client: httpx.Client):
    gh.grant(SLUG, "drive-by-user", "triage")
    mine = client.get(f"{REPO_PATH}/collaborators/drive-by-user/permission").json()
    assert (mine["permission"], mine["role_name"]) == ("read", "triage")
    with client_for(OTHER_TOKEN) as other:
        perms = other.get(REPO_PATH).json()["permissions"]
        assert (perms["triage"], perms["push"]) == (True, False)
        assert other.get(f"{REPO_PATH}/collaborators/drive-by-user/permission").status_code == 403
        gh.add_repo("example-org/secret", private=True)
        assert other.get("/repos/example-org/secret").status_code == 404


def test_other_base_url():
    base = "http://127.0.0.1:4210/api/v3"
    with respx.mock() as router:
        emulator = GithubEmulator(router, base)
        emulator.add_user("octo-maintainer", TOKEN)
        with client_for(TOKEN, base) as c:
            assert c.get("user").status_code == 200
    assert emulator.requests[0].path == "/user"


def test_publisher_pr_state_against_emulator(
    gh: GithubEmulator, client: httpx.Client, tmp_path: Path
):
    token_file = tmp_path / "token"
    token_file.write_text(TOKEN)
    token_file.chmod(0o600)
    publisher = GithubPublisher(token=f"file:{token_file}")
    repo = RepoRef(url=f"https://github.com/{SLUG}.git", base_branch="main")

    assert publisher.pr_state(repo, BRANCH) == "none"
    closed = open_pr(client).json()["number"]
    assert publisher.pr_state(repo, BRANCH) == "open"
    gh.close_pr(SLUG, closed)
    assert publisher.pr_state(repo, BRANCH) == "closed"
    gh.merge_pr(SLUG, open_pr(client).json()["number"], "rebase")
    assert publisher.pr_state(repo, BRANCH) == "merged"

    gh.fail_next("*/pulls", 429)
    with pytest.raises(PublisherError) as error:
        publisher.pr_state(repo, BRANCH)
    assert not isinstance(error.value, PublisherAuthError)
