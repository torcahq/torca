"""The GitHub Issues feeder against the GitHub emulator and a temporary store."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
from torca_tracker_github_issues.api import GithubIssuesApi
from torca_tracker_github_issues.feeder import (
    MAX_DEPENDENCIES,
    QUEUED_LABEL,
    FeedResult,
    TrackerFeed,
    github_trackers,
    import_pass,
)

from tests.support.github_api import GithubEmulator, github_api
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver
from torca.store import Store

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
        self.feeds = {
            "gh": TrackerFeed.build(self.api, github_trackers(config)["gh"].allowed_actors)
        }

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


# ---------------------------------------------------------------------- issue dependencies

OTHER = "example-org/lib"
ROOT = Path(__file__).parents[3]  # the repository


def ready(gh: GithubEmulator, body: str = "", repo: str = REPO) -> int:
    return gh.add_issue(repo, "Do it", body, labels=["agent"], user=MAINTAINER)


def reads(gh: GithubEmulator, number: int, repo: str = REPO) -> int:
    return len(sent(gh, "GET", f"/repos/{repo}/issues/{number}"))


def test_open_dependency_holds_import(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    gh.add_issue(REPO, "First", user=OUTSIDER)
    ready(gh, "Some text.\r\n\r\nDEPENDS ON #1\r\n")
    ready(gh, "- depends on: #1")
    for _ in range(2):
        done = feeder.run()
        assert done.imported == []
        assert done.skipped == {
            f"{REPO}#{n}": f"waits for open dependencies: {REPO}#1" for n in (2, 3)
        }
    assert reads(gh, 1) == 2  # once per pass, for both issues
    assert store.list_tickets() == []
    assert [r for r in gh.requests if r.method != "GET"] == []


def test_imported_dependency_becomes_after(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    ready(gh)
    ready(gh)
    feeder.run()
    ready(gh, "Depends on: #1, #2")
    [imported] = feeder.run().imported
    ids = {t.external_ref: t.id for t in store.list_tickets()}
    ticket = store.get_ticket(imported.ticket_id)
    assert ticket is not None
    assert ticket.after == (ids[f"gh:{REPO}#1"], ids[f"gh:{REPO}#2"])
    assert reads(gh, 1) == reads(gh, 2) == 0


def test_closed_dependency_ignored(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    gh.add_issue(REPO, "Old", user=MAINTAINER)
    as_user(MAINTAINER, "PATCH", "/issues/1", {"state": "closed"})
    ready(gh, "Depends on #1")
    assert len(feeder.run().imported) == 1
    assert store.list_tickets()[0].after == ()


def test_unreadable_dependency_counts_as_open(
    gh: GithubEmulator, feeder: Feeder, store: Store
) -> None:
    ready(gh, "Depends on #99")
    ready(gh, "Depends on example-org/hidden#1")
    done = feeder.run()
    assert set(done.skipped) == {f"{REPO}#1", f"{REPO}#2"}
    assert store.list_tickets() == []
    assert comments(gh) == []


def test_cross_repo_dependency(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    gh.add_repo(OTHER)
    gh.add_issue(OTHER, "Library change", user=OUTSIDER)
    ready(gh, "Depends on Example-Org/Lib#1")
    assert feeder.run().skipped == {f"{REPO}#1": f"waits for open dependencies: {OTHER}#1"}
    store.add_ticket(
        project="app", title="Library", created_by="cli:test", external_ref=f"gh:{OTHER}#1"
    )
    [imported] = feeder.run().imported
    ticket = store.get_ticket(imported.ticket_id)
    assert ticket is not None
    assert len(ticket.after) == 1


def test_cycle_commented_once(gh: GithubEmulator, feeder: Feeder, store: Store) -> None:
    ready(gh, "Depends on #2")
    ready(gh, "Depends on #3")
    ready(gh, "Depends on #1")
    ready(gh, "Depends on #1")  # waits for the cycle, is not part of it
    ready(gh, "Depends on #5")  # itself
    gh.fail_next(f"/repos/{REPO}/issues/2/comments", 502, times=2)
    for _ in range(4):
        done = feeder.run()
        assert done.imported == []
    assert "dependency cycle" in done.skipped[f"{REPO}#1"]
    assert "waits for" in done.skipped[f"{REPO}#4"]
    posted = sent(gh, "POST", "/comments")
    assert sorted(int(r.path.split("/")[-2]) for r in posted) == [1, 2, 3, 5]
    [first] = [r.body["body"] for r in posted if r.path.endswith("/issues/1/comments")]
    assert f"`{REPO}#1` → `{REPO}#2` → `{REPO}#3` → `{REPO}#1`" in first
    assert store.list_tickets() == []

    # Breaking the cycle and labelling again imports them in order.
    as_user(MAINTAINER, "PATCH", "/issues/3", {"body": "No dependency."})
    for number in (1, 2, 3):
        relabel(gh, number, MAINTAINER)
    for _ in range(3):
        feeder.run()
    assert len(store.list_tickets()) == 4  # all but the one that depends on itself


def test_cycle_across_repos(gh: GithubEmulator, store: Store) -> None:
    gh.add_repo(OTHER)
    gh.grant(OTHER, "torca-bot", "write")
    gh.grant(OTHER, MAINTAINER, "maintain")
    ready(gh, f"Depends on {OTHER}#1")
    ready(gh, f"Depends on {REPO}#1", repo=OTHER)
    config = make_config([REPO, OTHER])
    config.projects["lib"] = config.projects["app"].model_copy(update={"repo": OTHER})
    done = Feeder(config, store).run()
    assert all("dependency cycle" in why for why in done.skipped.values())
    assert len(comments(gh)) == 2


def test_no_cycle_comment_through_untrusted_issue(gh: GithubEmulator, feeder: Feeder) -> None:
    ready(gh, "Depends on #2")
    gh.add_issue(REPO, "Theirs", "Depends on #1", labels=["agent"], user=OUTSIDER)
    done = feeder.run()
    assert "waits for" in done.skipped[f"{REPO}#1"]
    [comment] = comments(gh)
    assert "cycle" not in comment


def test_dry_run_comments_nothing_on_a_cycle(gh: GithubEmulator, feeder: Feeder) -> None:
    ready(gh, "Depends on #1")
    assert "dependency cycle" in feeder.run(dry_run=True).skipped[f"{REPO}#1"]
    assert comments(gh) == []


@pytest.mark.parametrize(
    "body",
    [
        "This depends on #1 somehow.",
        "> Depends on #1",
        "Depends on the parser, see #1",
        "Depends on\n#1",
    ],
)
def test_other_mentions_are_no_dependency(gh: GithubEmulator, feeder: Feeder, body: str) -> None:
    gh.add_issue(REPO, "First", user=MAINTAINER)
    ready(gh, body)
    assert len(feeder.run().imported) == 1


def test_at_most_twenty_dependencies(gh: GithubEmulator, feeder: Feeder) -> None:
    refs = ", ".join(f"#{n}" for n in range(2, 30))
    ready(gh, f"Depends on #2 and #3\nDepends on {refs}")
    feeder.run()
    assert len([r for r in gh.requests if r.path.split("/")[-2] == "issues"]) == MAX_DEPENDENCIES


def test_no_dependency_logic_in_core() -> None:
    src = ROOT / "src"
    found = [
        path.relative_to(ROOT).as_posix()
        for path in src.rglob("*.py")
        if "Depends on" in path.read_text(encoding="utf-8")
    ]
    assert found == []
