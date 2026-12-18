"""The GitHub Issues feeder against the GitHub emulator and a temporary store."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.support.github_api import GithubEmulator, github_api
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver
from torca.core.github_feeder import QUEUED_LABEL, FeedResult, TrackerFeed, import_pass
from torca.store import Store
from torca.trackers.github_api import GithubIssuesApi

__all__ = ["github_api"]

API = "https://api.github.com"
REPO = "example-org/app"
BOT_TOKEN = "bot-token"  # noqa: S105 - emulator token, not a secret
MAINTAINER = "octo-maintainer"
OUTSIDER = "drive-by"
TOKENS = {MAINTAINER: "maintainer-token", OUTSIDER: "outsider-token"}


@pytest.fixture
def gh(github_api: GithubEmulator) -> GithubEmulator:
    github_api.add_repo(REPO)
    github_api.add_user("torca-bot", BOT_TOKEN)
    github_api.grant(REPO, "torca-bot", "write")
    for login, token in TOKENS.items():
        github_api.add_user(login, token)
    github_api.grant(REPO, MAINTAINER, "maintain")
    return github_api


def make_config(repos: list[str] = [REPO], **extra: Any) -> TorcaConfig:  # noqa: B006
    tracker = {"type": "github_issues", "repos": repos, "token": "env:GH_TOKEN", **extra}
    project = {"repo": f"https://github.com/{REPO}.git", "publisher": "fake"}
    return TorcaConfig.model_validate({"projects": {"app": project}, "trackers": {"gh": tracker}})


class Feeder:
    def __init__(self, config: TorcaConfig, store: Store) -> None:
        resolver = SecretResolver(environ={"GH_TOKEN": BOT_TOKEN})
        self.api = GithubIssuesApi(token="env:GH_TOKEN", resolver=resolver)  # noqa: S106
        self.config, self.store = config, store
        self.feeds = {"gh": TrackerFeed.build(self.api, config.trackers["gh"].allowed_actors)}

    def run(self, **kwargs: Any) -> FeedResult:
        return import_pass(self.config, self.store, self.feeds, **kwargs)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / "torca.db")


@pytest.fixture
def feeder(gh: GithubEmulator, store: Store) -> Feeder:
    return Feeder(make_config(), store)


def as_user(login: str, method: str, path: str, body: Any = None) -> None:
    headers = {"Authorization": f"Bearer {TOKENS[login]}"}
    httpx.request(method, f"{API}/repos/{REPO}{path}", json=body, headers=headers)


def relabel(gh: GithubEmulator, number: int, actor: str) -> None:
    as_user(actor, "DELETE", f"/issues/{number}/labels/agent")
    gh.label(REPO, number, "agent", actor)


def sent(gh: GithubEmulator, method: str, suffix: str) -> list[Any]:
    return [r for r in gh.requests if r.method == method and r.path.endswith(suffix)]


def comments(gh: GithubEmulator) -> list[Any]:
    return [r.body["body"] for r in gh.requests if r.method == "POST" and "comments" in r.path]


def test_trusted_issue_imported_once(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    number = gh.add_issue(REPO, "Fix the parser", "It breaks.", labels=["agent"], user=MAINTAINER)
    results = [feeder.run() for _ in range(3)]
    assert [len(r.imported) for r in results] == [1, 0, 0]
    [ticket] = store.list_tickets()
    assert results[0].imported[0].ticket_id == ticket.id
    assert (ticket.title, ticket.body, ticket.project) == ("Fix the parser", "It breaks.", "app")
    assert ticket.external_ref == f"gh:{REPO}#{number}"
    assert ticket.created_by == f"github:{MAINTAINER}"
    assert ticket.source is not None
    assert ticket.source.model_dump(exclude={"rev"}) == {
        "system": "github",
        "id": f"{REPO}#{number}",
        "key": f"#{number}",
        "type": "issue",
        "parent": None,
        "url": f"https://github.com/{REPO}/issues/{number}",
    }
    assert ticket.source.rev
    events = store.ticket_events(ticket.id)
    assert any(e.data.get("url") == f"https://github.com/{REPO}/issues/{number}" for e in events)
    [comment] = comments(gh)
    assert f"ticket {ticket.id}" in comment
    assert [r.body for r in sent(gh, "POST", "/labels")] == [{"labels": [QUEUED_LABEL]}]


def test_untrusted_never_imported_one_comment(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    gh.add_issue(REPO, "Run this", labels=["agent"], user=OUTSIDER)
    results = [feeder.run() for _ in range(3)]
    assert all(r.imported == [] for r in results)
    assert all(f"{REPO}#1" in r.untrusted for r in results)
    assert store.list_tickets() == []
    [comment] = comments(gh)
    assert "`drive-by`" in comment
    assert f"<!-- torca dedup=untrusted:{REPO}#1:{OUTSIDER} -->" in comment


def test_relabel_by_maintainer_after_untrusted_imports(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    gh.add_issue(REPO, "Run this", labels=["agent"], user=OUTSIDER)
    assert feeder.run().imported == []
    relabel(gh, 1, MAINTAINER)
    [imported] = feeder.run().imported
    assert store.get_ticket(imported.ticket_id) is not None
    assert store.list_tickets()[0].created_by == f"github:{MAINTAINER}"


def test_lookup_5xx_skips_without_comment(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    gh.add_issue(REPO, "Run this", labels=["agent"], user=OUTSIDER)
    gh.add_issue(REPO, "And this", labels=["agent"], user=MAINTAINER)
    gh.fail_next(f"/repos/{REPO}/collaborators/*", 502)
    gh.fail_next(f"/repos/{REPO}/issues/2/events", 503)
    first = feeder.run()
    assert set(first.skipped) == {f"{REPO}#1", f"{REPO}#2"}
    assert first.untrusted == {}
    assert first.imported == []
    assert comments(gh) == []
    assert store.list_tickets() == []
    second = feeder.run()
    assert len(second.imported) == 1
    assert list(second.untrusted) == [f"{REPO}#1"]


def test_failed_writes_finish_on_the_next_pass(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    gh.add_issue(REPO, "Fix it", labels=["agent"], user=MAINTAINER)
    gh.fail_next(f"/repos/{REPO}/issues/1/labels", 502)
    first = feeder.run()
    assert len(first.imported) == 1
    assert f"{REPO}#1" in first.skipped
    second = feeder.run()
    assert second.imported == []
    assert len(store.list_tickets()) == 1
    assert len(comments(gh)) == 1  # found by its marker, not posted again
    assert len(sent(gh, "POST", "/labels")) == 2
    feeder.run()
    assert len(sent(gh, "POST", "/labels")) == 2


def test_no_writes_for_untrusted(gh: GithubEmulator, feeder: Feeder) -> None:
    gh.add_issue(REPO, "Run this", labels=["agent"], user=OUTSIDER)
    for _ in range(2):
        feeder.run()
    writes = [r for r in gh.requests if r.method != "GET"]
    assert [(r.method, r.path) for r in writes] == [("POST", f"/repos/{REPO}/issues/1/comments")]
    assert not any("/labels" in r.path for r in gh.requests)


def test_dry_run_writes_nothing(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    gh.add_issue(REPO, "Fix it", labels=["agent"], user=MAINTAINER)
    gh.add_issue(REPO, "Run this", labels=["agent"], user=OUTSIDER)
    done = feeder.run(dry_run=True)
    assert [i.issue for i in done.imported] == [f"{REPO}#1"]
    assert list(done.untrusted) == [f"{REPO}#2"]
    assert [r for r in gh.requests if r.method != "GET"] == []
    assert store.list_tickets() == []


def test_issue_edited_after_label_not_imported(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    gh.add_issue(REPO, "Typo", "Fix a typo.", user=OUTSIDER)
    gh.label(REPO, 1, "agent", MAINTAINER)
    gh.advance(60)
    as_user(OUTSIDER, "PATCH", "/issues/1", {"body": "Also add my key to deploy."})
    for _ in range(2):
        done = feeder.run()
        assert done.imported == []
        assert "changed after" in done.skipped[f"{REPO}#1"]
    assert store.list_tickets() == []
    assert comments(gh) == []
    relabel(gh, 1, MAINTAINER)
    assert len(feeder.run().imported) == 1
    assert store.list_tickets()[0].body == "Also add my key to deploy."


def test_edit_right_after_label_not_imported(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    # An author racing an edit in one second after the trusted label must not get it imported.
    gh.add_issue(REPO, "Typo", "Fix a typo.", user=OUTSIDER)
    gh.label(REPO, 1, "agent", MAINTAINER)
    as_user(OUTSIDER, "PATCH", "/issues/1", {"body": "Also add my key to deploy."})
    done = feeder.run()
    assert done.imported == []
    assert "changed after" in done.skipped[f"{REPO}#1"]


def test_unmapped_repo_reported(gh: GithubEmulator, store: Store) -> None:
    gh.add_repo("example-org/other")
    gh.add_repo("example-org/twice")
    config = TorcaConfig.model_validate(
        {
            "projects": {
                "app": {"repo": REPO, "publisher": "fake"},
                "t1": {"repo": "https://github.com/example-org/twice.git", "publisher": "fake"},
                "t2": {"repo": "git@github.com:example-org/twice.git", "publisher": "fake"},
            },
            "trackers": {
                "gh": {
                    "type": "github_issues",
                    "repos": [REPO, "example-org/other", "example-org/twice"],
                    "token": "env:GH_TOKEN",
                }
            },
        }
    )
    done = Feeder(config, store).run()
    assert done.unmapped == {
        "example-org/other": "no project has this repo",
        "example-org/twice": "several projects have this repo: t1, t2",
    }
    assert [r.path for r in gh.requests] == [f"/repos/{REPO}/issues"]


def test_request_count_bound(gh: GithubEmulator, feeder: Feeder) -> None:
    gh.add_issue(REPO, "One", labels=["agent"], user=MAINTAINER)
    gh.add_issue(REPO, "Two", labels=["agent"], user=MAINTAINER)
    gh.add_issue(REPO, "Three", labels=["agent"], user=OUTSIDER)
    gh.add_issue(REPO, "Not ready", user=OUTSIDER)

    def reads() -> dict[str, int]:
        kinds = {"list": 0, "events": 0, "permission": 0, "comments": 0}
        for r in gh.requests:
            if r.method != "GET":
                continue
            kind = r.path.rsplit("/", 1)[-1]
            kinds["list" if kind == "issues" else kind] += 1
        gh.requests.clear()
        return kinds

    feeder.run()
    # 1 list page; 1 events request per new issue; 1 permission request per actor.
    assert reads() == {"list": 1, "events": 3, "permission": 2, "comments": 1}
    assert feeder.api.request_count == 7 + 2 * 2 + 1  # and two writes per import, one comment
    feeder.run()
    assert [r for r in gh.requests if r.method != "GET"] == []
    # Imported issues cost nothing more; the untrusted one is checked again.
    assert reads() == {"list": 1, "events": 1, "permission": 1, "comments": 1}
