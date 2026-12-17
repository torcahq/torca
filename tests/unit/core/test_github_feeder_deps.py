"""Issue dependencies in the GitHub Issues feeder, against the emulator and a temporary store."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.support.github_api import GithubEmulator, github_api
from tests.unit.core.test_github_feeder import (
    MAINTAINER,
    OUTSIDER,
    REPO,
    Feeder,
    as_user,
    comments,
    feeder,
    gh,
    make_config,
    relabel,
    sent,
    store,
)
from torca.core.github_feeder import MAX_DEPENDENCIES
from torca.store import Store

__all__ = ["feeder", "gh", "github_api", "store"]

OTHER = "example-org/lib"
ROOT = Path(__file__).parents[3]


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
    assert found == ["src/torca/core/github_feeder.py"]
