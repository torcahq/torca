"""BRIDGE-GITHUB-READS: one GitHub read per repository per pass, not one per waiting ticket.

A real :class:`GithubPublisher` talks to a small fake GitHub through ``httpx.MockTransport``, so
every call is counted at the HTTP layer. The clock is a list the test moves; no test waits and
nothing goes to the network.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from torca_testing.fake_notifier import FakeNotifier
from torca_testing.fake_prefect_io import FakePrefectIO

from torca.config.schema import TorcaConfig
from torca.core import pull_snapshots
from torca.core.reconcile import ReconcileDeps, ReconcileOutcome, RepairKind, reconcile_pass
from torca.core.steps import landing_act, landing_detect
from torca.model import ItemState
from torca.plugins import ItemRef, Publisher
from torca.prefect_io import POOL
from torca.publishers.github import GithubPublisher
from torca.publishers.github_snapshot import LOW_REMAINING, SLOW_INTERVAL_S
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

INST = "ut01"
T0 = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
API = "https://api.github.com"
OWNER = "example-org"
BASE_SHA = "b" * 40


# ------------------------------------------------------------------------------- fake GitHub


@dataclass
class FakePull:
    number: int
    head: str
    base: str = "main"
    state: str = "open"  # open | closed
    merged: bool = False
    mergeable: str = "MERGEABLE"  # MERGEABLE | CONFLICTING | UNKNOWN


@dataclass
class FakeGithub:
    now: list[datetime]
    pulls: dict[str, list[FakePull]] = field(default_factory=dict)
    branches: dict[tuple[str, str], str] = field(default_factory=dict)
    requests: list[httpx.Request] = field(default_factory=list)
    left: dict[str, int] = field(default_factory=lambda: {"core": 4000, "graphql": 4000})
    reset_in: float = 1800.0
    graphql: str = "ok"  # ok | refused (403) | forbidden (200 with errors)
    fail_graphql_page: int | None = None
    not_modified: int = 0
    down: set[str] = field(default_factory=set)  # request paths GitHub answers 503 for
    gone: set[str] = field(default_factory=set)  # request paths GitHub answers 404 for

    def pull(self, slug: str, number: int) -> FakePull:
        return next(p for p in self.pulls[slug] if p.number == number)

    def add(self, slug: str, number: int, head: str, **kw: object) -> FakePull:
        pull = FakePull(number, head, **kw)  # type: ignore[arg-type]
        self.pulls.setdefault(slug, []).append(pull)
        return pull

    def calls(self, since: int = 0) -> list[str]:
        return [f"{r.method} {r.url.path}" for r in self.requests[since:]]

    # ------------------------------------------------------------------------------- answers

    def _answer(
        self, resource: str, status: int, body: object, headers: dict[str, str] | None = None
    ) -> httpx.Response:
        if status != 304 and self.left[resource] > 0:
            self.left[resource] -= 1
        reset = int(self.now[0].timestamp() + self.reset_in)
        if self.left[resource] <= 0 and status < 300:
            status, body = 403, {"message": "API rate limit exceeded"}
        sent = {
            "x-ratelimit-remaining": str(self.left[resource]),
            "x-ratelimit-reset": str(reset),
            "x-ratelimit-resource": resource,
            **(headers or {}),
        }
        if status == 304:
            return httpx.Response(304, headers=sent)
        return httpx.Response(status, json=body, headers=sent)

    def _url(self, slug: str, pull: FakePull) -> str:
        return f"https://github.com/{slug}/pull/{pull.number}"

    def _rest(self, slug: str, pull: FakePull) -> dict[str, object]:
        repo = {"full_name": slug}
        return {
            "number": pull.number,
            "html_url": self._url(slug, pull),
            "state": pull.state,
            "merged_at": "2026-12-21T09:00:00Z" if pull.merged else None,
            "merged": pull.merged,
            "merge_commit_sha": ("m" * 40) if pull.merged else None,
            "draft": False,
            "updated_at": "2026-12-21T09:00:00Z",
            "head": {"ref": pull.head, "sha": "h" * 40, "repo": repo},
            "base": {"ref": pull.base, "sha": BASE_SHA, "repo": repo},
            "mergeable": {"MERGEABLE": True, "CONFLICTING": False}.get(pull.mergeable),
            "changed_files": 0,
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path == "/graphql":
            return self._graphql(request)
        if path in self.down:
            return self._answer("core", 503, {"message": "Service Unavailable"})
        if path in self.gone:
            return self._answer("core", 404, {"message": "Not Found"})
        m = re.fullmatch(r"/repos/([^/]+/[^/]+)/(.*)", path)
        if m is None:
            return self._answer("core", 404, {"message": "Not Found"})
        slug, rest = m.group(1), m.group(2)
        pulls = self.pulls.get(slug, [])
        if rest == "pulls" and request.method == "GET":
            params = request.url.params
            if "head" in params:
                head = params["head"].split(":", 1)[1]
                found = [self._rest(slug, p) for p in pulls if p.head == head]
                return self._answer("core", 200, found)
            page, per = int(params.get("page", "1")), int(params.get("per_page", "30"))
            open_ = [self._rest(slug, p) for p in pulls if p.state == "open"]
            body = open_[(page - 1) * per : page * per]
            etag = '"' + hashlib.sha1(json.dumps(body).encode()).hexdigest() + '"'  # noqa: S324
            if request.headers.get("if-none-match") == etag:
                self.not_modified += 1
                return self._answer("core", 304, None, {"etag": etag})
            return self._answer("core", 200, body, {"etag": etag})
        m = re.fullmatch(r"pulls/(\d+)", rest)
        if m is not None:
            pull = self.pull(slug, int(m.group(1)))
            if request.method == "PATCH":
                pull.state = "closed"
            return self._answer("core", 200, self._rest(slug, pull))
        m = re.fullmatch(r"git/ref/heads/(.+)", rest)
        if m is not None:
            sha = self.branches.get((slug, m.group(1)), BASE_SHA)
            return self._answer("core", 200, {"object": {"sha": sha}})
        if rest.startswith("compare/"):
            return self._answer("core", 200, {"status": "diverged"})
        if re.fullmatch(r"commits/[^/]+/pulls", rest):
            return self._answer("core", 200, [])
        if request.method in ("POST", "PATCH"):
            return self._answer("core", 201, {})
        return self._answer("core", 404, {"message": "Not Found"})

    def _graphql(self, request: httpx.Request) -> httpx.Response:
        if self.graphql == "refused":
            return self._answer("graphql", 403, {"message": "Resource not accessible"})
        if self.graphql == "forbidden":
            errors = [{"type": "FORBIDDEN", "message": "Resource not accessible by integration"}]
            return self._answer("graphql", 200, {"data": None, "errors": errors})
        variables = json.loads(request.content)["variables"]
        slug = f"{variables['owner']}/{variables['name']}"
        start = int(variables["after"] or 0)
        page = start // 100 + 1
        if page == self.fail_graphql_page:
            return self._answer("graphql", 502, {"message": "Bad Gateway"})
        open_ = [p for p in self.pulls.get(slug, []) if p.state == "open"]
        nodes = [
            {
                "number": p.number,
                "url": self._url(slug, p),
                "headRefName": p.head,
                "headRefOid": "h" * 40,
                "baseRefName": p.base,
                "isDraft": False,
                "isCrossRepository": False,
                "mergeable": p.mergeable,
                "updatedAt": "2026-12-21T09:00:00Z",
                "baseRef": {"target": {"oid": self.branches.get((slug, p.base), BASE_SHA)}},
            }
            for p in open_[start : start + 100]
        ]
        more = start + 100 < len(open_)
        conn = {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 100)}, "nodes": nodes}
        return self._answer("graphql", 200, {"data": {"repository": {"pullRequests": conn}}})


# ------------------------------------------------------------------------------- the Bridge


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    gh: FakeGithub
    config: TorcaConfig
    now: list[datetime]
    io: FakePrefectIO
    notifier: FakeNotifier
    tokens: dict[str, str] = field(default_factory=lambda: {"github": "env:GH_A"})

    def build(self, name: str) -> Publisher | None:
        if name not in self.tokens:
            return None
        client = httpx.Client(transport=httpx.MockTransport(self.gh.handle))
        return GithubPublisher(
            token=self.tokens[name], client=client, clock=lambda: self.now[0].timestamp()
        )

    def reconcile(self) -> ReconcileOutcome:
        return reconcile_pass(
            ReconcileDeps(
                config=self.config,
                tracker=self.tracker,
                store=self.store,
                prefect=self.io,
                clock=lambda: self.now[0],
                notifiers={"fake": self.notifier},
                publisher=self.build,
            )
        )

    def advance(self, seconds: float) -> None:
        self.now[0] += timedelta(seconds=seconds)

    def in_review(self, project: str, number: int, slug: str | None = None) -> int:
        """A ticket in review whose result is pull request ``number`` (opened here, open)."""
        slug = slug or f"{OWNER}/{project}"
        ticket, _ = self.store.add_ticket(project=project, title=f"t{number}", created_by="cli:t")
        tid = ticket.id
        branch = f"torca/{tid}-t/r1"
        self.gh.add(slug, number, branch, base=self.config.projects[project].base_branch or "main")
        ref = ItemRef(tracker="tickets", id=str(tid))
        item = self.tracker.get(ref)
        assert item is not None
        assert self.tracker.claim(item, f"c{tid}", 1).ok
        self.tracker.set_state(ref, ItemState.RUNNING)
        self.tracker.set_state(ref, ItemState.IN_REVIEW)
        self.tracker.release(ref, f"c{tid}", "ready", "run r1: success", "attempt")
        self.store.set_result(tid, dedup_key=f"r1-{tid}", branch=branch, cost_usd=None)
        self.tracker.link_pr(ref, f"https://github.com/{slug}/pull/{number}")
        return tid

    def state(self, tid: int) -> ItemState:
        item = self.tracker.get(ItemRef(tracker="tickets", id=str(tid)))
        assert item is not None
        return item.state

    def events(self, kind: str) -> list[str]:
        return [str(e.ticket_id) for e in self.store.list_events() if e.type == kind]


def _config(projects: dict[str, dict[str, object]] | None = None) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "projects": projects
            or {
                "a": {"repo": f"https://github.com/{OWNER}/a.git", "publisher": "github"},
                "b": {"repo": f"https://github.com/{OWNER}/b.git", "publisher": "github"},
            },
            "publishers": {"github": {"type": "github"}, "other": {"type": "github"}},
            "reconcile": {"route_starved_after_s": 10**9},
        }
    )


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    monkeypatch.setenv("GH_A", "ghp_" + "FAKE" + "token-a")
    monkeypatch.setenv("GH_B", "ghp_" + "FAKE" + "token-b")
    now = [T0]
    store = Store(tmp_path / DB_NAME, clock=lambda: now[0])
    io = FakePrefectIO(installation=INST, clock=lambda: now[0])
    io.workers[POOL] = {}
    return Env(
        store=store,
        tracker=TicketsTracker(store=store),
        gh=FakeGithub(now),
        config=_config(),
        now=now,
        io=io,
        notifier=FakeNotifier(tmp_path / "notices.json"),
    )


def _pass_calls(env: Env) -> list[str]:
    before = len(env.gh.requests)
    out = env.reconcile()
    assert not [s for s in out.skipped if "landing" in s], out.skipped
    return env.gh.calls(before)


# ------------------------------------------------------------------------------- the tests


def test_forty_tickets_in_two_repositories_cost_at_most_four_calls_a_pass(env: Env) -> None:
    tickets = [env.in_review(p, n) for p in ("a", "b") for n in range(1, 21)]

    for _ in range(3):
        calls = _pass_calls(env)
        assert len(calls) <= 4, calls
        assert calls == ["POST /graphql", "POST /graphql"]
        env.advance(60)

    assert all(env.state(t) is ItemState.IN_REVIEW for t in tickets)
    # The snapshot said "mergeable" against the base it read: checked once per base.
    assert len(env.events(landing_detect.CHECKED)) == 40


def test_merged_and_closed_act_as_before_and_then_cost_nothing(env: Env) -> None:
    merged, closed, still = env.in_review("a", 1), env.in_review("a", 2), env.in_review("a", 3)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    env.gh.pull(f"{OWNER}/a", 1).merged = True
    env.gh.pull(f"{OWNER}/a", 2).state = "closed"

    out = env.reconcile()

    assert RepairKind.PR_MERGED in out.kinds()
    assert RepairKind.PR_CLOSED in out.kinds()
    assert env.state(merged) is ItemState.DONE
    assert env.state(closed) is ItemState.BLOCKED
    assert env.state(still) is ItemState.IN_REVIEW
    assert _pass_calls(env) == ["POST /graphql"]


def _supersede(env: Env, tid: int, number: int, *, rebuild: bool = True) -> str:
    """A rebuild replaced pull request ``number``; with ``rebuild`` it is queued, not claimed."""
    pr_url = f"https://github.com/{OWNER}/a/pull/{number}"
    env.store.append_event(
        landing_act.SUPERSEDED,
        dedup_key=f"{landing_act.SUPERSEDED}:{tid}:torca/{tid}-t/r1",
        ticket_id=tid,
        data={"branch": f"torca/{tid}-t/r1", "pr_url": pr_url},
    )
    if rebuild:
        env.store.append_event(
            landing_act.REBUILD,
            dedup_key=f"{landing_act.REBUILD}:{tid}:2",
            ticket_id=tid,
            data={"run": 2},
        )
    return pr_url


def test_superseded_and_closed_is_settled_until_reopened(env: Env) -> None:
    env.in_review("a", 9)  # keeps the base in the snapshot
    tid = env.in_review("a", 1)
    pr_url = _supersede(env, tid, 1)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"

    first = _pass_calls(env)
    assert first == ["POST /graphql", f"GET /repos/{OWNER}/a/pulls"]  # asked once
    assert env.state(tid) is ItemState.IN_REVIEW  # as before: not a rejection
    assert pull_snapshots.settled(env.store, pr_url)
    assert _pass_calls(env) == ["POST /graphql"]
    assert _pass_calls(env) == ["POST /graphql"]

    env.gh.pull(f"{OWNER}/a", 1).state = "open"  # reopened
    assert _pass_calls(env) == ["POST /graphql"]
    assert not pull_snapshots.settled(env.store, pr_url)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"  # and closed again: asked once more
    assert _pass_calls(env) == ["POST /graphql", f"GET /repos/{OWNER}/a/pulls"]
    assert _pass_calls(env) == ["POST /graphql"]
    assert env.state(tid) is ItemState.IN_REVIEW


def test_a_settled_pull_request_does_not_hide_a_ticket_without_a_rebuild(env: Env) -> None:
    """Tickets stuck before the upgrade: settled, nothing pending. One read moves them."""
    env.in_review("a", 9)
    tid = env.in_review("a", 1)
    pr_url = _supersede(env, tid, 1, rebuild=False)
    pull_snapshots.settle(env.store, pr_url, tid, "closed and superseded")
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"

    assert _pass_calls(env) == ["POST /graphql", f"GET /repos/{OWNER}/a/pulls"]
    assert env.state(tid) is ItemState.BLOCKED
    assert _pass_calls(env) == ["POST /graphql"]


def test_a_settled_pull_request_is_asked_about_once_a_day(env: Env) -> None:
    """Reopened and merged between two passes: it is never in the open list, so only this shows
    the merge."""
    env.in_review("a", 9)
    tid = env.in_review("a", 1)
    pr_url = _supersede(env, tid, 1)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    asked = ["POST /graphql", f"GET /repos/{OWNER}/a/pulls"]
    assert _pass_calls(env) == asked

    env.advance(pull_snapshots.SETTLED_FOR.total_seconds() - 60)
    assert _pass_calls(env) == ["POST /graphql"]
    env.advance(60)
    assert _pass_calls(env) == asked  # still closed: settled for another day
    assert pull_snapshots.settled(env.store, pr_url)
    assert _pass_calls(env) == ["POST /graphql"]

    env.gh.pull(f"{OWNER}/a", 1).merged = True
    env.reconcile()
    assert env.state(tid) is ItemState.IN_REVIEW
    env.advance(pull_snapshots.SETTLED_FOR.total_seconds())
    env.reconcile()
    assert env.state(tid) is ItemState.DONE


def test_a_new_pull_request_after_a_rebuild_is_open(env: Env) -> None:
    tid = env.in_review("a", 1)
    _supersede(env, tid, 1)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    env.reconcile()
    # The rebuild's run r2 opened pull request 2 and the report linked it.
    env.gh.add(f"{OWNER}/a", 2, f"torca/{tid}-t/r2")
    env.store.set_result(tid, dedup_key=f"r2-{tid}", branch=f"torca/{tid}-t/r2", cost_usd=None)
    env.tracker.link_pr(
        ItemRef(tracker="tickets", id=str(tid)), f"https://github.com/{OWNER}/a/pull/2"
    )

    # Once: landing_act closes the superseded pull request (as before this change).
    assert _pass_calls(env) == ["POST /graphql", f"GET /repos/{OWNER}/a/pulls/1"]
    assert _pass_calls(env) == ["POST /graphql"]
    assert env.state(tid) is ItemState.IN_REVIEW
    env.gh.pull(f"{OWNER}/a", 2).state = "closed"
    env.gh.pull(f"{OWNER}/a", 2).merged = True
    env.reconcile()
    assert env.state(tid) is ItemState.DONE


def test_more_than_a_hundred_open_pull_requests_reads_every_page(env: Env) -> None:
    for n in range(1, 151):
        env.gh.add(f"{OWNER}/a", 1000 + n, f"other/{n}")
    last = env.in_review("a", 151)  # on the second page

    assert _pass_calls(env) == ["POST /graphql", "POST /graphql"]
    assert env.state(last) is ItemState.IN_REVIEW
    assert env.events(landing_detect.CHECKED) == [str(last)]


def test_a_failed_second_page_changes_no_ticket(env: Env) -> None:
    for n in range(1, 151):
        env.gh.add(f"{OWNER}/a", 1000 + n, f"other/{n}")
    gone = env.in_review("a", 1)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"  # merged: not in the list
    env.gh.pull(f"{OWNER}/a", 1).merged = True
    env.gh.fail_graphql_page = 2

    out = env.reconcile()

    assert env.gh.calls() == ["POST /graphql", "POST /graphql"]
    assert env.state(gone) is ItemState.IN_REVIEW  # never read as "merged" or "closed"
    assert out.repairs == []
    env.gh.fail_graphql_page = None
    env.reconcile()
    assert env.state(gone) is ItemState.DONE


def test_base_moved_conflict_from_the_snapshot_unknown_then_known(env: Env) -> None:
    tid = env.in_review("a", 1)
    env.reconcile()
    assert len(env.events(landing_detect.CHECKED)) == 1

    env.gh.branches[(f"{OWNER}/a", "main")] = "c" * 40  # the base moved
    env.gh.pull(f"{OWNER}/a", 1).mergeable = "UNKNOWN"
    assert _pass_calls(env) == ["POST /graphql"]  # unknown: no call of its own
    assert env.events(landing_detect.CONFLICT) == []

    env.gh.pull(f"{OWNER}/a", 1).mergeable = "CONFLICTING"
    calls = _pass_calls(env)
    assert calls[0] == "POST /graphql"
    assert all("/compare/" in c or "/pulls" in c or "/commits/" in c for c in calls[1:])  # proof
    assert env.events(landing_detect.CONFLICT) == [str(tid)]
    assert _pass_calls(env) == ["POST /graphql"]  # this base is settled


@pytest.mark.parametrize("mode", ["refused", "forbidden"])
def test_graphql_refused_falls_back_to_rest_with_the_same_results(env: Env, mode: str) -> None:
    env.gh.graphql = mode
    merged, still = env.in_review("a", 1), env.in_review("a", 2)
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    env.gh.pull(f"{OWNER}/a", 1).merged = True

    env.reconcile()
    assert env.state(merged) is ItemState.DONE
    assert env.state(still) is ItemState.IN_REVIEW
    assert len(env.events(landing_detect.CHECKED)) == 1  # asked per ticket, as before

    core = env.gh.left["core"]
    calls = _pass_calls(env)
    # GraphQL is not tried again for an hour; the base head is read as before.
    assert calls == [f"GET /repos/{OWNER}/a/pulls", f"GET /repos/{OWNER}/a/git/ref/heads/main"]
    assert env.gh.not_modified == 1
    assert env.gh.left["core"] == core - 1  # the 304 cost nothing, the base head one call
    assert env.state(still) is ItemState.IN_REVIEW

    env.gh.pull(f"{OWNER}/a", 2).state = "closed"
    env.reconcile()
    assert env.state(still) is ItemState.BLOCKED


def test_projects_on_one_repository_with_other_bases_share_one_read(env: Env) -> None:
    repo = f"https://github.com/{OWNER}/a.git"
    env.config = _config(
        {
            "main": {"repo": repo, "publisher": "github"},
            "rel": {"repo": repo, "publisher": "github", "base_branch": "release"},
        }
    )
    env.gh.branches[(f"{OWNER}/a", "release")] = "r" * 40
    t_main = env.in_review("main", 1, slug=f"{OWNER}/a")
    t_rel = env.in_review("rel", 2, slug=f"{OWNER}/a")
    env.gh.pull(f"{OWNER}/a", 2).mergeable = "CONFLICTING"

    assert _pass_calls(env)[0] == "POST /graphql"
    assert env.gh.calls().count("POST /graphql") == 1
    assert env.events(landing_detect.CONFLICT) == [str(t_rel)]
    checked = {
        e.ticket_id: e.data["base"]
        for e in env.store.list_events()
        if e.type == landing_detect.CHECKED
    }
    assert checked == {t_main: BASE_SHA, t_rel: "r" * 40}


def test_projects_with_other_tokens_do_not_mix(env: Env) -> None:
    repo = f"https://github.com/{OWNER}/a.git"
    env.config = _config(
        {
            "one": {"repo": repo, "publisher": "github"},
            "two": {"repo": repo, "publisher": "other"},
        }
    )
    env.tokens = {"github": "env:GH_A", "other": "env:GH_B"}
    env.in_review("one", 1, slug=f"{OWNER}/a")
    env.in_review("two", 2, slug=f"{OWNER}/a")

    env.reconcile()

    reads = [r for r in env.gh.requests if r.url.path == "/graphql"]
    assert sorted(r.headers["authorization"][-7:] for r in reads) == ["token-a", "token-b"]


def test_few_calls_left_slows_snapshots_and_zero_waits_for_the_reset(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    tid = env.in_review("a", 1)
    env.gh.left["graphql"] = LOW_REMAINING  # the first answer leaves 499
    caplog.set_level(logging.WARNING, logger="torca.publishers.github_snapshot")

    assert _pass_calls(env) == ["POST /graphql"]
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    env.gh.pull(f"{OWNER}/a", 1).merged = True
    for _ in range(4):  # within five minutes: not read, nothing changes, nothing failed
        env.advance(60)
        out = env.reconcile()
        assert env.gh.calls()[1:] == []
        assert env.state(tid) is ItemState.IN_REVIEW
        assert out.repairs == []
        assert out.skipped == []
    env.advance(SLOW_INTERVAL_S - 240)
    env.reconcile()
    assert env.state(tid) is ItemState.DONE
    warned = [r for r in caplog.records if "calls left" in r.getMessage()]
    assert len(warned) == 1  # once per limit window

    # Used up: nothing is read until the reset.
    other = env.in_review("a", 2)
    env.gh.left["graphql"] = 1
    env.advance(SLOW_INTERVAL_S)
    env.reconcile()  # this answer leaves 0
    env.gh.pull(f"{OWNER}/a", 2).state = "closed"
    count = len(env.gh.requests)
    for _ in range(5):
        env.advance(SLOW_INTERVAL_S)
        env.reconcile()
    assert len(env.gh.requests) == count
    assert env.state(other) is ItemState.IN_REVIEW
    env.gh.left["graphql"] = 5000
    env.advance(env.gh.reset_in)  # past the reset
    env.reconcile()
    assert env.state(other) is ItemState.BLOCKED


def test_each_pass_logs_its_calls(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    env.in_review("a", 1)
    caplog.set_level(logging.DEBUG, logger="torca.core.pull_snapshots")
    env.reconcile()
    lines = [r.getMessage() for r in caplog.records if "forge calls this pass" in r.getMessage()]
    assert len(lines) == 1
    assert "github 1 (" in lines[0]
    assert "graphql 3999 left" in lines[0]


# ------------------------------------------- LANDED-OLDER-PR: an earlier pull request was merged


def _finished(env: Env, tid: int, run: int, number: int) -> None:
    key = f"{INST}:tickets:{tid}:{run}"
    env.store.append_event(
        "job.finished",
        dedup_key=f"finished:{key}",
        ticket_id=tid,
        job_key=key,
        data={
            "outcome": "success",
            "requeue": False,
            "branch": f"torca/{tid}-t/r{run}",
            "pr_url": f"https://github.com/{OWNER}/a/pull/{number}",
        },
    )


def _result(env: Env, tid: int, run: int, number: int, claim_id: str) -> None:
    """Run ``run`` of ticket ``tid`` is claimed and ends in review with pull request ``number``,
    which conflicts with the base."""
    ref = ItemRef(tracker="tickets", id=str(tid))
    item = env.tracker.get(ref)
    assert item is not None
    assert env.tracker.claim(item, claim_id, run).ok
    env.tracker.set_state(ref, ItemState.RUNNING)
    env.tracker.set_state(ref, ItemState.IN_REVIEW)
    env.tracker.release(ref, claim_id, "ready", f"run r{run}: success", "attempt")
    branch = f"torca/{tid}-t/r{run}"
    env.store.set_result(tid, dedup_key=f"r{run}-{tid}", branch=branch, cost_usd=None)
    env.gh.add(f"{OWNER}/a", number, branch, mergeable="CONFLICTING")
    _finished(env, tid, run, number)
    env.tracker.link_pr(ref, f"https://github.com/{OWNER}/a/pull/{number}")


def _rebuilds(env: Env, tid: int) -> list[int]:
    return [
        int(e.data["run"])
        for e in env.store.list_events(tid)
        if e.type in (landing_act.REBUILD, landing_act.MERGE_QUEUED)
    ]


def _rebuilt_once(env: Env) -> int:
    """Run 1 of a ticket (pull request 1) conflicts with the base: torca queues the rebuild run 2
    and the ticket waits ``ready``."""
    env.in_review("a", 9)  # another ticket: keeps the base in the snapshot
    tid = env.in_review("a", 1)
    _finished(env, tid, 1, 1)
    env.gh.pull(f"{OWNER}/a", 1).mergeable = "CONFLICTING"
    env.reconcile()  # landing_detect records the conflict
    env.reconcile()  # landing_act queues the rebuild
    assert _rebuilds(env, tid) == [2]
    assert env.state(tid) is ItemState.READY
    return tid


def _merged(env: Env, number: int, base: str = "main") -> None:
    pull = env.gh.pull(f"{OWNER}/a", number)
    pull.state, pull.merged, pull.base = "closed", True, base


def test_first_pull_request_merged_while_the_rebuild_ran_finishes_the_ticket(env: Env) -> None:
    """Ticket 3280: run 1 made pull request 1, the rebuild run 2 made pull request 2; a person
    repaired and merged pull request 1 meanwhile. Pull request 2 conflicts (the same change in
    another form): the ticket is done, and no run 3 is queued."""
    tid = _rebuilt_once(env)
    _merged(env, 1)
    _result(env, tid, 2, 2, "intake-2")

    for _ in range(3):
        env.reconcile()

    assert env.state(tid) is ItemState.DONE
    assert _rebuilds(env, tid) == [2]  # no run 3
    landed = [e.data for e in env.store.list_events(tid) if e.type == landing_detect.LANDED]
    pr1 = f"https://github.com/{OWNER}/a/pull/1"
    assert [(d["ref"], d["older"]["pr_url"], d["older"]["run"]) for d in landed] == [(pr1, pr1, 1)]
    assert env.events(landing_detect.CONFLICT) == [str(tid)]  # run 1's conflict only
    assert env.gh.pull(f"{OWNER}/a", 2).state == "closed"  # closed as superseded


@pytest.mark.parametrize("how", ["closed without a merge", "merged into another branch"])
def test_first_pull_request_not_merged_into_the_base_rebuilds_as_before(env: Env, how: str) -> None:
    tid = _rebuilt_once(env)
    if how == "closed without a merge":
        env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    else:
        _merged(env, 1, base="release")
    _result(env, tid, 2, 2, "intake-2")

    env.reconcile()
    env.reconcile()

    assert _rebuilds(env, tid) == [2, 3]
    assert env.state(tid) is ItemState.READY
    assert env.events(landing_detect.LANDED) == []


def test_forge_not_readable_decides_nothing_this_pass(env: Env) -> None:
    tid = _rebuilt_once(env)
    _merged(env, 1)
    _result(env, tid, 2, 2, "intake-2")
    env.gh.down = {f"/repos/{OWNER}/a/pulls/1"}

    out = env.reconcile()
    env.reconcile()

    assert any("landing_detect" in s for s in out.skipped), out.skipped
    assert env.state(tid) is ItemState.IN_REVIEW
    assert _rebuilds(env, tid) == [2]
    assert env.events(landing_detect.LANDED) == []
    assert env.events(landing_detect.CONFLICT) == [str(tid)]  # run 2's is not recorded

    env.gh.down = set()
    env.reconcile()
    assert env.state(tid) is ItemState.DONE
    assert _rebuilds(env, tid) == [2]


def test_requeued_by_a_person_after_the_merge_runs(env: Env) -> None:
    tid = _rebuilt_once(env)
    _merged(env, 1)
    ref = ItemRef(tracker="tickets", id=str(tid))
    env.tracker.cancel(ref, "not now")
    env.tracker.requeue(ref, note="run it again, with the merged change")
    env.reconcile()
    assert env.state(tid) is ItemState.READY  # the person's run is not cut short

    _result(env, tid, 2, 2, "intake-2")
    env.reconcile()
    env.reconcile()

    assert env.events(landing_detect.LANDED) == []
    assert _rebuilds(env, tid) == [2, 3]  # its result is handled as any conflict


def test_ready_rebuild_does_not_start_once_an_earlier_pull_request_is_merged(env: Env) -> None:
    """Run 2's pull request conflicts too: the rebuild run 3 waits ``ready``. A person reopens
    pull request 1 (torca closed it as superseded) and merges it."""
    tid = _rebuilt_once(env)
    _result(env, tid, 2, 2, "intake-2")
    env.reconcile()
    env.reconcile()
    assert _rebuilds(env, tid) == [2, 3]
    assert env.state(tid) is ItemState.READY
    assert env.gh.pull(f"{OWNER}/a", 1).state == "closed"  # superseded
    asked = _pass_calls(env)
    assert _pass_calls(env) == asked  # the closed pull request 1 is not asked about each pass

    env.gh.pull(f"{OWNER}/a", 1).state = "open"
    env.reconcile()
    assert env.state(tid) is ItemState.READY
    _merged(env, 1)
    env.reconcile()

    item = env.tracker.get(ItemRef(tracker="tickets", id=str(tid)))
    assert item is not None
    assert (item.state, item.runs) == (ItemState.DONE, 2)  # run 3 never started
    assert [
        e.data["older"]["run"] for e in env.store.list_events(tid) if e.type == "landing.landed"
    ] == [1]


def test_an_unreadable_earlier_pull_request_is_not_asked_about_every_pass(env: Env) -> None:
    """torca could not close pull request 1 (so nothing settled it), and it cannot read it now."""
    path = f"/repos/{OWNER}/a/pulls/1"
    env.gh.gone = {path}
    tid = _rebuilt_once(env)
    _result(env, tid, 2, 2, "intake-2")
    env.gh.pull(f"{OWNER}/a", 1).state = "closed"
    env.reconcile()
    env.reconcile()
    assert _rebuilds(env, tid) == [2, 3]  # an unreadable pull request proves nothing
    assert env.state(tid) is ItemState.READY

    calls = [_pass_calls(env) for _ in range(3)]
    assert not [c for one in calls for c in one if c.endswith("/pulls/1")], calls
