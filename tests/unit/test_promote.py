"""The promote core (M1-E6-S10a): push one result branch to GitHub and open its pull request."""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx

from torca import plugins
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control.promote import NotPromotable, promote_target
from torca.core.report import FINISHED_EVENT
from torca.forges import Forge
from torca.model import ItemState
from torca.promote import (
    PROMOTED_EVENT,
    PromoteError,
    PromoteTarget,
    candidates,
    last_finished,
    promote,
    verify_ok,
)
from torca.publishers.github import GithubPublisher
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_forge import FakeForge
from torca.trackers.tickets import TicketsTracker

TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
API = "https://api.github.com"
PULLS = f"{API}/repos/example-org/app/pulls"
BRANCH = "torca/1-fix-login/r1"
REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="main")
COMMIT = "0" * 40


@dataclass
class FakePusher:
    calls: list[tuple[str, str, str, str | None, str]] = field(default_factory=list)

    def push_branch(
        self, name: str, url: str, branch: str, token: SecretValue | None, *, branch_prefix: str
    ) -> str:
        value = None if token is None else token.get_secret_value()
        self.calls.append((name, url, branch, value, branch_prefix))
        return COMMIT


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    pusher: FakePusher
    target: PromoteTarget

    def ticket(self, ticket_id: int = 1) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    def promoted(self) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events() if e.type == PROMOTED_EVENT]


def _ticket(
    store: Store,
    *,
    project: str = "app",
    state: ItemState = ItemState.IN_REVIEW,
    branch: str | None = BRANCH,
    pr_url: str | None = None,
) -> int:
    ticket, _ = store.add_ticket(project=project, title="Fix login", created_by="cli:tester")
    with store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
            (state.value, branch, pr_url, ticket.id),
        )
    return ticket.id


def _finished(store: Store, ticket_id: int, *, passed: bool, branch: str = BRANCH) -> None:
    store.append_event(
        FINISHED_EVENT,
        dedup_key=f"report:{ticket_id}:{branch}:{passed}",
        ticket_id=ticket_id,
        data={
            "branch": branch,
            "verify_ran": True,
            "verify_passed": passed,
            "summary_md": "Did it.",
        },
    )


@pytest.fixture
def env(tmp_path: Path) -> Env:
    store = Store(tmp_path / DB_NAME)
    tracker = TicketsTracker(store=store)
    token = tmp_path / "token"
    token.write_text(TOKEN + "\n")
    token.chmod(0o600)
    # GithubPublisher is a full Forge once M2-E4-S1b adds check_status and merge.
    forge = cast(Forge, GithubPublisher(token=f"file:{token}"))
    pusher = FakePusher()
    target = PromoteTarget(
        project="app",
        entry="app",
        forge_repo=REPO,
        branch_prefix="torca",
        labels=("torca",),
        forge=forge,
        pusher=pusher,
        has_verify=True,
    )
    return Env(store, tracker, pusher, target)


def pr_json(number: int) -> dict[str, Any]:
    return {
        "number": number,
        "state": "open",
        "merged_at": None,
        "html_url": f"https://github.com/example-org/app/pull/{number}",
        "updated_at": "2026-01-01T00:00:00Z",
        "head": {"ref": BRANCH},
    }


def _mock_github() -> tuple[respx.Route, respx.Route]:
    listing = respx.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
    create = respx.post(PULLS).mock(return_value=httpx.Response(201, json=pr_json(7)))
    respx.post(f"{API}/repos/example-org/app/issues/7/labels").mock(
        return_value=httpx.Response(200, json=[])
    )
    return listing, create


def _run(env: Env, ticket_id: int = 1, **kw: Any) -> Any:
    kw.setdefault("source", "cli:tester")
    kw.setdefault("mode", "manual")
    return promote(env.ticket(ticket_id), env.target, store=env.store, tracker=env.tracker, **kw)


@respx.mock
def test_promote_pushes_only_result_branch(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=True)
    _, create = _mock_github()

    out = _run(env)

    assert env.pusher.calls == [("app", REPO.url, BRANCH, TOKEN, "torca")]
    assert out.pushed_commit == COMMIT
    assert out.pr_url == "https://github.com/example-org/app/pull/7"
    body = json.loads(create.calls[0].request.content)
    assert (body["head"], body["base"], body["title"], body["draft"]) == (
        BRANCH,
        "main",
        "Fix login",
        False,
    )
    assert "Did it." in body["body"]
    assert "Verify passed" in body["body"]
    assert "Ticket: tickets:1" in body["body"]
    ticket = env.ticket()
    assert (ticket.state, ticket.pr_url) == (ItemState.IN_REVIEW, out.pr_url)


@respx.mock
def test_promote_idempotent(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=True)
    listing, create = _mock_github()

    first = _run(env)
    second = _run(env)

    assert first.pr_url == second.pr_url
    assert second.pushed_commit is None
    assert second.skipped_reason == "already promoted"
    assert len(env.pusher.calls) == 1
    assert (listing.call_count, create.call_count) == (1, 1)
    assert len(env.promoted()) == 1


@respx.mock
def test_promotion_recorded(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=True)
    _mock_github()

    _run(env, source="reconcile", mode="on_pass")

    events = [e for e in env.store.list_events(1) if e.type == PROMOTED_EVENT]
    assert len(events) == 1
    assert events[0].dedup_key == f"{PROMOTED_EVENT}:1:{BRANCH}"
    assert events[0].data == {
        "branch": BRANCH,
        "pr_url": "https://github.com/example-org/app/pull/7",
        "mode": "on_pass",
        "source": "reconcile",
        "commit": COMMIT,
    }


@respx.mock
@pytest.mark.parametrize(
    ("fields", "match"),
    [
        ({"branch": "feature/x"}, "not under"),
        ({"branch": "main"}, "not under"),
        ({"branch": "torcax/1"}, "not under"),
        ({"branch": None}, "no result branch"),
        ({"state": ItemState.DONE}, "not in_review"),
    ],
)
def test_refuses_outside_prefix(env: Env, fields: dict[str, Any], match: str) -> None:
    _ticket(env.store, **fields)
    with pytest.raises(PromoteError, match=match):
        _run(env)
    assert env.pusher.calls == []
    assert len(respx.calls) == 0
    assert env.promoted() == []


@respx.mock
def test_failed_verify_opens_draft(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=True, branch="torca/1-fix-login/r0")
    _finished(env.store, 1, passed=False)
    _, create = _mock_github()

    _run(env)

    body = json.loads(create.calls[0].request.content)
    assert body["draft"] is True
    assert "Verify failed" in body["body"]


@respx.mock
def test_no_verify_counts_as_ok(env: Env) -> None:
    _ticket(env.store)
    _, create = _mock_github()
    env.target = replace(env.target, has_verify=False)

    _run(env)

    assert json.loads(create.calls[0].request.content)["draft"] is False
    assert verify_ok(None, has_verify=False)
    assert verify_ok({"verify_passed": False}, has_verify=False)
    assert not verify_ok(None, has_verify=True)
    assert not verify_ok({"verify_passed": False}, has_verify=True)
    assert verify_ok({"verify_passed": True}, has_verify=True)


def test_candidates_filter(env: Env) -> None:
    want = _ticket(env.store)
    _ticket(env.store, pr_url="https://github.com/example-org/app/pull/1")
    _ticket(env.store, branch=None)
    _ticket(env.store, state=ItemState.DONE)
    _ticket(env.store, project="other")

    assert [t.id for t in candidates(env.store, ["app"])] == [want]
    assert [t.id for t in candidates(env.store, ["app", "other"])] == [want, 5]
    assert candidates(env.store, []) == []


def test_last_finished_takes_newest_of_branch(env: Env) -> None:
    _ticket(env.store)
    assert last_finished(env.store, env.ticket()) is None
    _finished(env.store, 1, passed=False)
    _finished(env.store, 1, passed=True)
    _finished(env.store, 1, passed=False, branch="torca/1-fix-login/r2")
    data = last_finished(env.store, env.ticket())
    assert data is not None
    assert data["verify_passed"] is True


@respx.mock
def test_dry_run_writes_nothing(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=False)
    before = env.store.list_events()

    out = _run(env, dry_run=True)

    assert out.pr_url is None
    assert out.pushed_commit is None
    assert out.skipped_reason is not None
    assert "dry run" in out.skipped_reason
    assert BRANCH in out.skipped_reason
    assert "draft" in out.skipped_reason
    assert env.pusher.calls == []
    assert len(respx.calls) == 0
    assert env.store.list_events() == before
    assert env.ticket().pr_url is None


def test_promote_with_fake_forge(env: Env) -> None:
    _ticket(env.store)
    _finished(env.store, 1, passed=False)
    forge = FakeForge(token="fake-token")  # noqa: S106 - a fake
    forge.seed_branch(REPO, BRANCH)
    env.target = replace(env.target, forge=forge)

    out = _run(env)

    assert forge.names() == ["git_auth", "open_pull_request"]
    assert env.pusher.calls == [("app", REPO.url, BRANCH, "fake-token", "torca")]
    (pr,) = forge.prs
    assert out.pr_url == pr.url == "https://forge.example.com/example-org/app/pull/1"
    assert (pr.head, pr.base, pr.draft, pr.labels) == (BRANCH, "main", True, ["torca"])
    assert "Verify failed" in pr.body_md
    assert env.ticket().pr_url == pr.url
    assert len(env.promoted()) == 1
    assert forge.pr_state(REPO, BRANCH) == "open"


def _config(tmp_path: Path) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst", "data_dir": str(tmp_path)},
            "publishers": {
                "repos": {"type": "repos"},
                "via": {"type": "github", "token": f"file:{tmp_path / 'token'}"},
            },
            "projects": {
                "app": {"repo": REPO.url, "publisher": "repos", "promote_via": "via"},
            },
        }
    )


def test_promote_target_builds_the_forge_from_the_plugin_table(tmp_path: Path) -> None:
    target = promote_target(_config(tmp_path), "app")
    assert isinstance(target.forge, GithubPublisher)
    assert target.forge_repo == REPO


def test_promote_target_refuses_a_publisher_that_is_no_forge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The config only lets promote_via name a github publisher; stand in a plug-in that is no forge.
    monkeypatch.setitem(plugins.PUBLISHERS, "github", "torca.publishers.repos.ReposPublisher")
    with pytest.raises(NotPromotable, match='type "github", which is not a forge'):
        promote_target(_config(tmp_path), "app")
