"""The reconcile step ``landing_act`` (R2-LAND-ACT): merge run, rebuilds, then ``blocked``."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import respx

from torca.config.resolve import resolve_job
from torca.config.schema import QuotaConfig, RetryConfig, TorcaConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec, RepoRef
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps import landing_act
from torca.core.steps.landing_detect import CONFLICT
from torca.model import Counted, ItemState, Outcome, WorkItem
from torca.plugins import ItemRef, Notification
from torca.policy import decide
from torca.publishers.github import GithubPublisher
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
REPO = "https://github.com/example-org/web"
BASE1 = "a" * 40
BASE2 = "b" * 40


def _config(**landing: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "runners": {"claude": {"type": "claude_agent"}, "merger": {"type": "merge"}},
            "publishers": {"gh": {"type": "github"}},
            "projects": {
                "web": {"repo": REPO, "publisher": "gh", "landing": {"max_rebuilds": 2, **landing}}
            },
        }
    )


class Closer:
    def __init__(self) -> None:
        self.closed: list[tuple[str, str]] = []

    def close_superseded(self, repo: RepoRef, pr_url: str, new_pr_url: str) -> None:
        self.closed.append((pr_url, new_pr_url))


class Env:
    """A real ticket store and tracker; runs are decided by the policy as the report does."""

    def __init__(self, tmp_path: Path, **landing: Any) -> None:
        self.store = Store(tmp_path / "torca.db")
        self.tracker = TicketsTracker(store=self.store)
        self.config = _config(**landing)
        ticket, _ = self.store.add_ticket(
            project="web", title="fix it", body="Fix the export.", created_by="test"
        )
        self.tid = ticket.id
        self.ref = ItemRef(tracker="tickets", id=str(ticket.id))
        self.notices: list[Notification] = []
        self.publisher = Closer()
        self.deps = SimpleNamespace(
            config=self.config,
            store=self.store,
            tracker=self.tracker,
            code_store=None,
            publisher=lambda name: self.publisher,
            installation_id=lambda: "test",
        )

    def item(self) -> WorkItem:
        item = self.tracker.get(self.ref)
        assert item is not None
        return item

    def step(self) -> None:
        ctx = StepContext(
            deps=cast("Any", self.deps), now=NOW, notice=self.notices.append, repair=print
        )
        landing_act.step(ctx)

    def next_spec(self) -> JobSpec:
        item = self.item()
        assert item.state is ItemState.READY
        return resolve_job(item, "web", self.config, item.runs + 1, "test")

    def run(self, outcome: str = "success", detail: str = "", pr_url: str | None = None) -> JobSpec:
        """Claim the next run, decide its result with the policy and apply it."""
        spec = self.next_spec()
        claim = f"claim-{spec.run}"
        assert self.tracker.claim(self.item(), claim, spec.run).ok
        self.tracker.set_state(self.ref, ItemState.RUNNING)
        branch = spec.publish.push_to or spec.branch
        result = JobResult(
            job_key=spec.job_key,
            outcome=Outcome(outcome),
            detail=detail,
            host="worker-1",
            branch=branch,
            pr_url=pr_url,
        )
        d = decide(result, self.item(), spec, RetryConfig(), QuotaConfig(), NOW)
        self.store.append_event(
            FINISHED_EVENT,
            dedup_key=f"report:{spec.job_key}",
            job_key=spec.job_key,
            ticket_id=self.tid,
            data={"outcome": outcome, "detail": detail, "counted": d.counted.value},
        )
        self.store.set_result(self.tid, dedup_key=spec.job_key, branch=branch)
        if pr_url:
            self.tracker.link_pr(self.ref, pr_url)
        counted = cast("Any", d.counted.value)
        if d.target in (ItemState.IN_REVIEW, ItemState.DONE):
            self.tracker.set_state(self.ref, cast("ItemState", d.target))
            self.tracker.release(self.ref, claim, "ready", "", counted)
        else:
            to = d.release_to or cast("ItemState", d.target).value
            self.tracker.release(self.ref, claim, cast("Any", to), "", counted)
        return spec

    def conflict(self, base: str, paths: list[str]) -> None:
        branch = self.item().extra["branch"]
        self.store.append_event(
            CONFLICT,
            dedup_key=f"{CONFLICT}:{self.tid}:{branch}:{base}",
            ticket_id=self.tid,
            data={"branch": branch, "base": base, "paths": paths},
        )

    def events(self, type: str) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events(self.tid) if e.type == type]


PR1 = "https://github.com/example-org/web/pull/1"
PR2 = "https://github.com/example-org/web/pull/2"
PR3 = "https://github.com/example-org/web/pull/3"


@pytest.fixture
def env(tmp_path: Path) -> Env:
    e = Env(tmp_path)
    e.run(pr_url=PR1)
    assert e.item().state is ItemState.IN_REVIEW
    return e


def test_conflict_queues_merge_run_once(env: Env) -> None:
    first = env.item()
    env.conflict(BASE1, ["src/app/export.py"])

    env.step()
    env.step()

    assert env.events(landing_act.MERGE_QUEUED) == [
        {"run": 2, "runner": "merger", "branch": first.extra["branch"], "base": BASE1}
    ]
    spec = env.next_spec()
    assert spec.run == 2
    assert spec.runner.name == "merger"
    assert spec.runner.type == "merge"
    assert spec.repo.start_ref == first.extra["branch"]
    assert spec.publish.push_to == first.extra["branch"]
    assert spec.publish.open_pr is False
    # The ticket's own overrides are unchanged.
    stored = env.store.get_ticket(env.tid)
    assert stored is not None
    assert stored.overrides.runner is None


def test_merge_success_no_rebuild(env: Env) -> None:
    branch = env.item().extra["branch"]
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()

    env.run(pr_url=PR1)
    env.step()
    env.step()

    item = env.item()
    assert item.state is ItemState.IN_REVIEW
    assert item.extra["branch"] == branch
    assert env.events(landing_act.REBUILD) == []
    assert env.notices == []


def test_merge_conflict_queues_rebuild_with_context(env: Env) -> None:
    branch = env.item().extra["branch"]
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()
    env.run("task_failed", "merge_conflict: src/app/export.py, docs/export.md", pr_url=PR1)
    assert env.item().state is ItemState.IN_REVIEW

    env.step()
    env.step()

    rebuilds = env.events(landing_act.REBUILD)
    assert len(rebuilds) == 1
    prev = {"branch": branch, "base": BASE1, "paths": ["src/app/export.py", "docs/export.md"]}
    assert rebuilds[0]["previous_attempt"] == prev
    assert env.events(landing_act.SUPERSEDED) == [{"branch": branch, "pr_url": PR1}]
    assert [n.kind for n in env.notices] == ["merge_rebuilt"]
    item = env.item()
    assert item.extra["previous_attempt"] == prev
    spec = env.next_spec()
    assert spec.run == 3
    assert spec.runner.name == "claude"
    assert spec.repo.start_ref is None
    assert spec.publish.push_to is None
    assert spec.branch != branch
    assert f"git diff {BASE1}...origin/{branch}" in spec.prompt
    assert "Do not push" in spec.prompt
    assert "`docs/export.md`" in spec.prompt


def test_rebuilds_capped_then_blocked(env: Env) -> None:
    prs = iter([PR2, PR3])
    for base in (BASE1, BASE2):
        env.conflict(base, ["src/app/export.py"])
        env.step()  # merge run
        conflict = "merge_conflict: src/app/export.py"
        env.run("task_failed", conflict, pr_url=env.item().extra["pr_url"])
        env.step()  # rebuild
        env.run(pr_url=next(prs))
        assert env.item().state is ItemState.IN_REVIEW
    env.conflict("c" * 40, ["src/app/export.py"])
    env.step()
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR3)

    env.step()

    assert len(env.events(landing_act.REBUILD)) == 2
    assert env.item().state is ItemState.BLOCKED
    notes = [e.body for e in env.store.ticket_events(env.tid) if e.kind == "state"]
    assert notes[-1] == "merge_conflict: src/app/export.py"
    assert [n.kind for n in env.notices] == ["merge_rebuilt", "merge_rebuilt", "blocked"]


def test_block_not_reapplied_after_operator_requeue(tmp_path: Path) -> None:
    env = Env(tmp_path, max_rebuilds=0)
    env.run(pr_url=PR1)
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()  # merge run
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR1)
    env.step()
    assert env.item().state is ItemState.BLOCKED

    env.tracker.requeue(env.ref, note="resolved by hand")
    env.run(pr_url=PR2)
    assert env.item().state is ItemState.IN_REVIEW
    env.step()
    env.step()

    assert env.item().state is ItemState.IN_REVIEW
    assert len(env.events(landing_act.BLOCKED)) == 1


def test_rebuilds_counted_again_after_operator_requeue(tmp_path: Path) -> None:
    env = Env(tmp_path, max_rebuilds=1)
    env.run(pr_url=PR1)
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()  # merge run
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR1)
    env.step()  # rebuild
    env.run(pr_url=PR2)
    env.conflict(BASE2, ["src/app/export.py"])
    env.step()  # merge run
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR2)
    env.step()
    assert env.item().state is ItemState.BLOCKED

    env.tracker.requeue(env.ref, note="resolved by hand")
    env.run(pr_url=PR3)
    env.conflict("c" * 40, ["src/app/export.py"])
    env.step()  # merge run
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR3)
    env.step()

    assert len(env.events(landing_act.REBUILD)) == 2
    assert env.item().state is ItemState.READY
    assert env.next_spec().runner.name == "claude"


def test_merge_run_not_an_attempt(env: Env) -> None:
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()
    attempts = env.item().attempts

    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR1)

    assert env.item().attempts == attempts
    assert env.events(FINISHED_EVENT)[-1]["counted"] == Counted.NONE.value
    assert env.item().state is ItemState.IN_REVIEW


def test_auto_resolve_off_only_detects(tmp_path: Path) -> None:
    env = Env(tmp_path, auto_resolve=False)
    env.run(pr_url=PR1)
    env.conflict(BASE1, ["src/app/export.py"])

    env.step()

    assert env.events(landing_act.MERGE_QUEUED) == []
    assert env.item().state is ItemState.IN_REVIEW


def test_without_merge_runner_rebuilds_at_once(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.config = env.deps.config = TorcaConfig.model_validate(
        {
            "publishers": {"gh": {"type": "github"}},
            "projects": {"web": {"repo": REPO, "publisher": "gh"}},
        }
    )
    env.run(pr_url=PR1)
    env.conflict(BASE1, ["src/app/export.py"])

    env.step()

    assert env.events(landing_act.MERGE_QUEUED) == []
    assert len(env.events(landing_act.REBUILD)) == 1


def test_superseded_pr_closed_when_new_pr_linked(env: Env) -> None:
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()
    env.run("task_failed", "merge_conflict: src/app/export.py", pr_url=PR1)
    env.step()
    env.run(pr_url=PR2)

    env.step()
    env.step()

    assert env.publisher.closed == [(PR1, PR2)]
    assert landing_act.superseded(env.store, PR1)
    assert not landing_act.superseded(env.store, PR2)


def test_crash_after_event_requeues_again(env: Env) -> None:
    env.conflict(BASE1, ["src/app/export.py"])
    env.store.append_event(
        landing_act.MERGE_QUEUED,
        dedup_key=f"{landing_act.MERGE_QUEUED}:{env.tid}:2",
        ticket_id=env.tid,
        data={"run": 2, "runner": "merger", "branch": env.item().extra["branch"], "base": BASE1},
    )

    env.step()

    assert env.item().state is ItemState.READY
    assert env.next_spec().runner.name == "merger"


@respx.mock
def test_github_close_superseded(tmp_path: Path) -> None:
    api = "https://api.github.com/repos/example-org/web"
    respx.get(f"{api}/pulls/1").mock(return_value=httpx.Response(200, json={"state": "open"}))
    comment = respx.post(f"{api}/issues/1/comments").mock(return_value=httpx.Response(201))
    close = respx.patch(f"{api}/pulls/1").mock(return_value=httpx.Response(200, json={}))
    secret = tmp_path / "token"
    secret.write_text("ghp_" + "FAKE" + "write0123456789abcdefghij")
    secret.chmod(0o600)
    publisher = GithubPublisher(token=f"file:{secret}")

    publisher.close_superseded(RepoRef(url=REPO + ".git", base_branch="main"), PR1, PR2)

    assert comment.calls.last.request.content == b'{"body":"Superseded by ' + PR2.encode() + b'."}'
    assert close.calls.last.request.content == b'{"state":"closed"}'


def test_merger_draft_rebuild_skips_the_merge_run_even_without_auto_resolve(
    tmp_path: Path,
) -> None:
    env = Env(tmp_path, auto_resolve=False)
    env.run(pr_url=PR1)
    branch = env.item().extra["branch"]
    env.store.append_event(
        landing_act.REBUILD_WANTED,
        dedup_key=f"{landing_act.REBUILD_WANTED}:{env.tid}:{branch}:{'a' * 40}",
        ticket_id=env.tid,
        data={"branch": branch, "base": BASE1, "pr_url": PR1},
    )

    env.step()
    env.step()

    assert env.events(landing_act.MERGE_QUEUED) == []
    rebuilds = env.events(landing_act.REBUILD)
    assert len(rebuilds) == 1
    assert rebuilds[0]["previous_attempt"]["why"] == "verify_failed"
    assert "verify commands failed" in env.item().body


# ----------------------------------------------------------------------- EVENT-TYPES


@pytest.mark.parametrize(
    ("kind", "data", "field"),
    [
        (CONFLICT, {"base": BASE1, "paths": ["x.py"]}, "branch"),
        (CONFLICT, {"branch": "torca/1-fix-it/r1", "paths": ["x.py"]}, "base"),
        (CONFLICT, {"branch": "torca/1-fix-it/r1", "base": "", "paths": ["x.py"]}, "base"),
        (landing_act.REBUILD_WANTED, {"branch": "torca/1-fix-it/r1"}, "base"),
    ],
    ids=["conflict-no-branch", "conflict-no-base", "conflict-empty-base", "rebuild-no-base"],
)
def test_missing_branch_or_base_stops_with_a_clear_error(
    env: Env, kind: str, data: dict[str, Any], field: str
) -> None:
    env.store.append_event(kind, dedup_key=f"{kind}:x", ticket_id=env.tid, data=data)
    (event,) = [e for e in env.store.list_events(env.tid) if e.type == kind]

    with pytest.raises(RuntimeError, match=f"field {field} is missing") as raised:
        env.step()

    assert f"event {event.id} ({kind})" in str(raised.value)
    assert "None" not in str(raised.value)
    assert env.events(landing_act.MERGE_QUEUED) == []
    assert env.events(landing_act.REBUILD) == []
    assert env.item().state is ItemState.IN_REVIEW


def test_a_rebuild_wanted_without_a_known_base_is_still_rebuilt(env: Env) -> None:
    # The merger writes an empty base while it does not know the base branch's head, and asks once.
    env.store.append_event(
        landing_act.REBUILD_WANTED,
        dedup_key="rebuild-wanted:x",
        ticket_id=env.tid,
        data={"branch": "torca/1-fix-it/r1", "base": "", "pr_url": None},
    )
    env.step()
    (rebuild,) = env.events(landing_act.REBUILD)
    assert rebuild["previous_attempt"]["base"] == ""
    assert rebuild["previous_attempt"]["why"] == "verify_failed"


def test_rows_of_the_present_version_lead_to_the_same_actions(env: Env) -> None:
    # The merge run of a conflict ends in a conflict: a rebuild, read back from the stored rows.
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()
    env.run(outcome="task_failed", detail="merge_conflict: src/app/export.py")
    env.step()
    (rebuild,) = env.events(landing_act.REBUILD)
    assert rebuild["run"] == 3
    assert rebuild["previous_attempt"]["paths"] == ["src/app/export.py"]
    assert env.item().extra["previous_attempt"] == rebuild["previous_attempt"]
    env.step()  # nothing new
    assert len(env.events(landing_act.REBUILD)) == 1


def test_a_broken_action_row_stops_that_ticket(env: Env) -> None:
    env.conflict(BASE1, ["x.py"])
    env.store.append_event(
        landing_act.MERGE_QUEUED, ticket_id=env.tid, data={"run": "two", "branch": "b"}
    )
    with pytest.raises(RuntimeError, match=r"landing\.merge_queued"):
        env.step()
    assert env.item().state is ItemState.IN_REVIEW


def test_merge_run_with_nothing_to_merge_keeps_the_pull_request(env: Env) -> None:
    branch = env.item().extra["branch"]
    env.conflict(BASE1, ["src/app/export.py"])
    env.step()
    env.run("no_changes", "the agent finished without changes", pr_url=PR1)
    assert env.item().state is ItemState.IN_REVIEW

    env.step()
    env.step()

    item = env.item()
    assert item.state is ItemState.IN_REVIEW
    assert item.extra["branch"] == branch
    assert item.extra["pr_url"] == PR1
    assert env.events(landing_act.REBUILD) == []
    assert len(env.events(landing_act.MERGE_QUEUED)) == 1
    assert env.events(landing_act.MERGE_NOTHING) == [{"run": 2, "branch": branch, "base": BASE1}]
    assert env.notices == []

    # A new conflict against a newer base starts the usual steps again.
    env.conflict(BASE2, ["src/app/export.py"])
    env.step()
    queued = env.events(landing_act.MERGE_QUEUED)
    assert [q["base"] for q in queued] == [BASE1, BASE2]
    assert env.next_spec().run == 3


def test_merge_run_task_failed_still_rebuilds(env: Env) -> None:
    env.conflict(BASE1, ["a.py"])
    env.step()
    env.run("task_failed", "merge_conflict: a.py", pr_url=PR1)
    env.step()
    assert len(env.events(landing_act.REBUILD)) == 1
    assert env.events(landing_act.MERGE_NOTHING) == []


def test_normal_job_no_changes_is_not_affected(tmp_path: Path) -> None:
    e = Env(tmp_path)
    e.run("no_changes")
    assert e.item().state is ItemState.BLOCKED
    e.step()
    assert e.events(landing_act.MERGE_NOTHING) == []
