"""The reconcile step ``merger`` (MERGER-CORE): merge the ready pull requests of a lane."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from torca import merger_store
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.control import merger as control
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps import merger
from torca.core.steps.landing_act import REBUILD_WANTED
from torca.core.steps.landing_detect import CONFLICT
from torca.forges import GuardedMerge, PullCommits
from torca.merger_model import EntryState, LaneState, MergerEventType
from torca.model import ItemState
from torca.plugins import OpenPulls, PublishRequest
from torca.store import DB_NAME, Store
from torca.testing.fake_forge import FakeForge

T0 = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="develop")
GH_REF = "env:GH_TOKEN"
WRITES = ("merge_at", "retarget", "delete_branch", "merge")


class Forge(FakeForge):
    """A fake forge whose snapshot can say ``conflict``."""

    def __init__(self) -> None:
        super().__init__()
        self.conflicts: set[int] = set()

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        snap = super().open_pulls(repo)
        pulls = [
            p.model_copy(update={"mergeable": "conflict"}) if p.number in self.conflicts else p
            for p in snap.pulls
        ]
        return snap.model_copy(update={"pulls": pulls})

    def merged(self) -> list[int]:
        return [p.number for p in self.prs if p.state == "merged"]


def make_config(merger_keys: dict[str, Any] | None = None, **project: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": REPO.url,
                    "publisher": "github",
                    "base_branch": "develop",
                    "verify": {"commands": ["make test", "make lint"]},
                    "merger": {"enabled": True, **(merger_keys or {})},
                    **project,
                }
            },
        }
    )


class Env:
    def __init__(self, tmp_path: Path, config: TorcaConfig | None = None) -> None:
        self.clock = [T0]
        self.store = Store(tmp_path / DB_NAME, clock=lambda: self.clock[0])
        self.forge = Forge()
        self.forge.seed_branch(REPO, "develop")
        self.config = config or make_config()

    def pr(self, n: int, *, ticket: bool = True, passed: bool = True, base: str = "develop") -> int:
        """Pull request of ``torca/<n>-fix/r1`` with an ``in_review`` ticket and a proof."""
        branch = f"torca/{n}-fix/r1"
        self.forge.seed_branch(REPO, branch)
        url = self.forge.open_pull_request(
            PublishRequest(repo=REPO, branch=branch, base=base, title=f"Fix {n}")
        )
        number = self.forge._by_url(url).number
        if ticket:
            t, _ = self.store.add_ticket(project="app", title=f"Fix {n}", created_by="cli:t")
            with self.store.transaction() as db:
                db.execute(
                    "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
                    (ItemState.IN_REVIEW.value, branch, url, t.id),
                )
            self.finished(t.id, branch, self.forge.head_of(REPO, branch), passed=passed)
        return number

    def finished(self, tid: int, branch: str, commit: str, *, passed: bool = True) -> None:
        self.store.append_event(
            FINISHED_EVENT,
            job_key=f"job-{tid}:r1",
            ticket_id=tid,
            data={
                "branch": branch,
                "commit": commit,
                "verify_ran": True,
                "verify_passed": passed,
                "host": "host-a",
            },
        )

    def run(self) -> None:
        deps = SimpleNamespace(config=self.config, store=self.store, code_store=None)
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=self.clock[0],
            notice=lambda n: None,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: cast("Any", self.forge)),
        )
        merger.step(ctx)
        self.clock[0] += timedelta(minutes=1)

    def entry(self, number: int) -> merger_store.Entry:
        found = merger_store.entry_by_pr(self.store, "app", number)
        assert found is not None
        return found

    def writes(self) -> list[str]:
        return [n for n in self.forge.names() if n in WRITES]

    def event_count(self) -> int:
        return len(self.store.list_events())


# ------------------------------------------------------------------------------------ rounds


def test_17_ready_with_batch_12_take_two_passes_and_a_third_changes_nothing(
    tmp_path: Path,
) -> None:
    env = Env(tmp_path)
    numbers = [env.pr(n) for n in range(1, 18)]
    env.run()
    assert sorted(env.forge.merged()) == numbers[:12]
    env.run()
    assert sorted(env.forge.merged()) == numbers
    assert all(env.entry(n).state is EntryState.MERGED for n in numbers)
    events, calls = env.event_count(), len(env.forge.calls)
    env.run()
    env.run()
    assert env.event_count() == events
    assert [n for n in env.forge.names()[calls:] if n in WRITES] == []


def test_merge_carries_the_checked_head_and_the_proof(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1)
    head = env.forge.head_of(REPO, "torca/1-fix/r1")
    env.run()
    call = next(args for name, args in env.forge.calls if name == "merge_at")
    assert call[3] == head
    pr = env.forge.prs[number - 1]
    assert pr.merge_message is not None
    assert pr.merge_message.startswith(f"Verified by torca: 2 commands passed at {head[:7]}")
    assert "job-" in pr.merge_message
    assert "2026-12-21 14:00 UTC" in pr.merge_message
    entry = env.entry(number)
    assert entry.merge_sha
    assert entry.proof is not None
    assert entry.proof.commit == head
    lane = merger_store.get_lane(env.store, "app")
    assert lane is not None
    assert lane.head_sha == entry.merge_sha
    # The head branch is deleted once.
    assert env.forge.names().count("delete_branch") == 1
    env.run()
    assert env.forge.names().count("delete_branch") == 1


def test_untested_after_the_head_moves(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.run()
    lane = merger_store.get_lane(env.store, "app")
    assert lane is not None
    green = replace_lane(env, lane, state=LaneState.GREEN)
    env.pr(1)
    env.run()
    lane = merger_store.get_lane(env.store, "app")
    assert lane is not None
    assert lane.state is LaneState.UNTESTED
    assert lane.head_sha != green.head_sha


def replace_lane(env: Env, lane: merger_store.Lane, **changes: Any) -> merger_store.Lane:
    from dataclasses import replace

    event = merger_store.MergerEvent(MergerEventType.GREEN, "t", subject="lane")
    return merger_store.save_lane(env.store, replace(lane, **changes), event).row


def test_interval_holds_the_next_round(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"interval": "30m"}))
    first = env.pr(1)
    env.run()
    assert env.forge.merged() == [first]
    second = env.pr(2)
    env.run()
    assert env.entry(second).reason == "waits for the next round"
    env.clock[0] += timedelta(minutes=30)
    env.run()
    assert env.forge.merged() == [first, second]


# --------------------------------------------------------------------------------- requirements


def test_requirements(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["proof", "ticket", "approved"]}))
    no_ticket = env.pr(1, ticket=False)
    failed = env.pr(2, passed=False)
    unapproved = env.pr(3)
    approved = env.pr(4)
    env.forge.prs[approved - 1].labels.append("approved")
    env.run()
    assert env.entry(no_ticket).reason == "no ticket"
    assert env.entry(failed).reason == "verify failed for this head"
    assert env.entry(unapproved).reason == "not approved"
    assert env.forge.merged() == [approved]


def test_a_failed_proof_is_never_merged_even_when_proof_is_not_required(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": []}))
    failed = env.pr(1, passed=False)
    foreign = env.pr(2, ticket=False)
    env.run()
    assert env.entry(failed).state is EntryState.WAITING
    assert env.forge.merged() == [foreign]
    assert env.entry(foreign).kind.value == "foreign"


def test_a_head_without_proof_waits(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1)
    env.forge.push(REPO, "torca/1-fix/r1")  # a new commit after the verified one
    env.run()
    assert env.entry(number).reason == "no test proof for this head"
    assert env.forge.merged() == []


def test_identity_guard_waits_when_authors_cannot_be_read(tmp_path: Path) -> None:
    config = make_config(git={"allowed_emails": ["*@example.org"]})
    env = Env(tmp_path, config)
    number = env.pr(1)
    env.run()
    assert env.entry(number).reason == "commit authors not known"
    assert env.forge.merged() == []


class CommitsForge(Forge):
    """A forge that lists the commit e-mails of each pull request (``pull_commits``)."""

    def __init__(self) -> None:
        super().__init__()
        self.emails: dict[int, tuple[str, ...] | None] = {}
        self.moved: set[int] = set()
        """Pull requests whose read gives another head (it moved after the snapshot)."""

    def pull_commits(self, repo: RepoRef, pr_url: str) -> PullCommits:
        self.calls.append(("pull_commits", (repo, pr_url)))
        pr = self._by_url(pr_url)
        head = self.head_of(repo, pr.head)
        if pr.number in self.moved:
            head = "f" * 40
        return PullCommits(head_sha=head, base=pr.base, emails=self.emails.get(pr.number))


GUARDED = {"allowed_emails": ["*@example.org"]}
OTHER_MAIL = "someone@elsewhere.test"


def commits_env(tmp_path: Path, **project: Any) -> tuple[Env, CommitsForge]:
    env = Env(tmp_path, make_config(**project))
    forge = CommitsForge()
    forge.seed_branch(REPO, "develop")
    env.forge = forge
    return env, forge


def reads(forge: FakeForge) -> int:
    return forge.names().count("pull_commits")


@pytest.mark.parametrize(
    ("emails", "reason"),
    [
        pytest.param(("a@example.org", "torca@example.org"), None, id="all-allowed"),
        pytest.param((OTHER_MAIL, "a@example.org"), "commit by an unknown author", id="author"),
        pytest.param(("a@example.org", OTHER_MAIL), "commit by an unknown author", id="committer"),
        pytest.param(None, "commit authors not known", id="not-known"),
    ],
)
def test_identity_guard_reads_the_commits_from_github(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, emails: tuple[str, ...] | None, reason: str
) -> None:
    env, forge = commits_env(tmp_path, git=GUARDED)
    number = env.pr(1)
    forge.emails[number] = emails
    caplog.set_level("DEBUG")
    env.run()
    env.run()
    if reason is None:
        assert forge.merged() == [number]
    else:
        assert env.entry(number).reason == reason
        assert forge.merged() == []
    assert reads(forge) == 1  # once per head
    entry = env.entry(number)
    shown = [repr(e.data) + e.type for e in env.store.list_events()]
    shown += [caplog.text, entry.reason, entry.detail or "", repr(entry)]
    assert not [t for t in shown if "@" in t]


@pytest.mark.parametrize("named", [False, True])
def test_a_commit_made_on_github_waits_unless_its_committer_is_allowed(
    tmp_path: Path, named: bool
) -> None:
    web = "noreply@github.com"  # the committer of "Update branch" and of edits in the browser
    allowed = ["*@example.org", web] if named else ["*@example.org"]
    env, forge = commits_env(tmp_path, git={"allowed_emails": allowed})
    number = env.pr(1)
    forge.emails[number] = ("a@example.org", web)
    env.run()
    assert forge.merged() == ([number] if named else [])
    assert env.entry(number).reason == ("" if named else "commit by an unknown author")


def test_a_head_that_moves_is_read_again(tmp_path: Path) -> None:
    env, forge = commits_env(tmp_path, git=GUARDED)
    number = env.pr(1)
    forge.emails[number] = (OTHER_MAIL, OTHER_MAIL)
    env.run()
    assert env.entry(number).reason == "commit by an unknown author"
    head = forge.push(REPO, "torca/1-fix/r1")
    t = env.entry(number).ticket_id
    assert t is not None
    env.finished(t, "torca/1-fix/r1", head)
    forge.emails[number] = ("a@example.org", "a@example.org")
    env.run()
    assert reads(forge) == 2
    assert forge.merged() == [number]


def test_a_read_of_another_head_is_not_used(tmp_path: Path) -> None:
    env, forge = commits_env(tmp_path, git=GUARDED)
    number = env.pr(1)
    forge.emails[number] = ("a@example.org", "a@example.org")
    forge.moved.add(number)
    env.run()
    assert env.entry(number).reason == "commit authors not known"
    forge.moved.clear()
    env.run()
    assert forge.merged() == [number]


def test_without_allowed_emails_no_commits_are_read(tmp_path: Path) -> None:
    env, forge = commits_env(tmp_path)
    number = env.pr(1)
    env.run()
    assert forge.merged() == [number]
    assert reads(forge) == 0


def test_only_pull_requests_that_pass_the_earlier_requirements_are_read(tmp_path: Path) -> None:
    env, forge = commits_env(tmp_path, git=GUARDED)
    env.pr(1, passed=False)
    env.pr(2, ticket=False)
    env.run()
    assert reads(forge) == 0


# ------------------------------------------------------------------------------ what can happen


def test_head_moved_between_check_and_merge(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1)
    original = env.forge.merge_at

    def moving(*args: Any, **kwargs: Any) -> GuardedMerge:
        env.forge.push(REPO, "torca/1-fix/r1")
        return original(*args, **kwargs)

    env.forge.merge_at = moving  # type: ignore[method-assign]
    env.run()
    entry = env.entry(number)
    assert entry.state is EntryState.WAITING
    assert entry.proof is None
    assert entry.reason.startswith("head moved")
    assert env.forge.merged() == []


def test_closed_by_a_person(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["proof", "ticket", "approved"]}))
    number = env.pr(1)
    env.run()
    env.forge.close(env.forge.prs[number - 1].url)
    env.run()
    assert env.entry(number).state is EntryState.CLOSED
    calls = env.forge.names().count("pr_state")
    env.run()
    assert env.forge.names().count("pr_state") == calls


def test_merged_by_a_person(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["proof", "ticket", "approved"]}))
    number = env.pr(1)
    env.run()
    pr = env.forge.prs[number - 1]
    pr.state, pr.merge_sha = "merged", "f" * 40
    env.run()
    entry = env.entry(number)
    assert (entry.state, entry.merge_sha) == (EntryState.MERGED, "f" * 40)
    assert "merge_at" not in env.forge.names()


def test_merged_by_a_person_into_another_branch_is_closed(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["approved"]}))
    number = env.pr(1)
    env.run()
    pr = env.forge.prs[number - 1]
    pr.base, pr.state, pr.merge_sha = "other", "merged", "f" * 40
    env.run()
    assert env.entry(number).state is EntryState.CLOSED


def test_reading_a_merge_never_merges_a_pull_request_that_was_reopened(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["approved"]}))
    number = env.pr(1)
    env.run()
    pr = env.forge.prs[number - 1]
    real = env.forge.pr_state

    def merged_then_open(repo: RepoRef, head: str) -> Any:
        state = real(repo, head)
        pr.state = "open"
        return state

    pr.state = "merged"
    env.forge.pr_state = merged_then_open  # type: ignore[method-assign]
    env.run()
    assert env.entry(number).state is EntryState.WAITING
    assert "merge_at" not in env.forge.names()


@pytest.mark.parametrize("require", [["proof"], ["ticket"]])
@pytest.mark.parametrize("passed", [True, False])
def test_a_verify_that_names_no_commit(tmp_path: Path, passed: bool, require: list[str]) -> None:
    """A result stored before torca kept the commit: a failed one is never merged, a passed one
    proves nothing."""
    env = Env(tmp_path, make_config({"require": require}))
    number = env.pr(1, ticket=False)
    branch = "torca/1-fix/r1"
    t, _ = env.store.add_ticket(project="app", title="Fix 1", created_by="cli:t")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ? WHERE id = ?",
            (ItemState.IN_REVIEW.value, branch, t.id),
        )
    data = {"branch": branch, "verify_ran": True, "verify_passed": passed}
    env.store.append_event(FINISHED_EVENT, job_key="job:r1", ticket_id=t.id, data=data)
    env.run()
    if passed and require == ["ticket"]:
        assert env.entry(number).state is EntryState.MERGED
        return
    assert env.forge.merged() == []
    assert "run the ticket again" in env.entry(number).reason


def test_a_draft_whose_failed_verify_names_no_commit_is_not_rebuilt(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1, passed=False)
    env.forge.prs[number - 1].draft = True
    tid = next(t.id for t in env.store.list_tickets([ItemState.IN_REVIEW]))
    env.finished(tid, "torca/1-fix/r1", "", passed=False)
    for _ in range(3):
        env.run()
    assert env.entry(number).reason == "draft"
    assert not [e for e in env.store.list_events() if e.type == REBUILD_WANTED]


def test_a_refused_merge_is_asked_again_only_after_a_while(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1)
    refuse = GuardedMerge(outcome="branch_rule", detail="a review is required")
    asked: list[str] = []

    def merge_at(*args: Any, **kwargs: Any) -> GuardedMerge:
        asked.append(str(args[1]))
        return refuse

    env.forge.merge_at = merge_at  # type: ignore[method-assign]
    env.run()
    events = env.event_count()
    for _ in range(10):
        env.run()
    assert (len(asked), env.event_count()) == (1, events)
    assert env.entry(number).reason == "merge refused: branch_rule"
    env.clock[0] += timedelta(minutes=15)
    env.run()
    assert len(asked) == 2


def test_conflict_goes_to_the_landing_actions_once(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1)
    env.forge.conflicts.add(number)
    env.run()
    env.run()
    assert env.entry(number).state is EntryState.CONFLICT
    conflicts = [e for e in env.store.list_events() if e.type == CONFLICT]
    assert len(conflicts) == 1
    assert conflicts[0].data["branch"] == "torca/1-fix/r1"
    assert env.forge.merged() == []


def test_a_draft_whose_verify_failed_is_rebuilt_after_one_pass(tmp_path: Path) -> None:
    env = Env(tmp_path)
    number = env.pr(1, passed=False)
    env.forge.prs[number - 1].draft = True
    env.run()
    assert env.entry(number).reason == "draft: verify failed"
    assert not [e for e in env.store.list_events() if e.type == REBUILD_WANTED]
    env.run()
    env.run()
    assert len([e for e in env.store.list_events() if e.type == REBUILD_WANTED]) == 1


def test_wrong_base_is_retargeted_once_or_ignored(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"retarget_from": ["stage"]}))
    env.forge.seed_branch(REPO, "stage")
    aimed = env.pr(1, base="stage")
    other = env.pr(2, base="feature/x")
    env.run()
    assert env.forge.prs[aimed - 1].base == "develop"
    assert merger_store.entry_by_pr(env.store, "app", other) is None
    env.run()
    assert env.forge.names().count("retarget") == 1
    assert env.forge.merged() == [aimed]


def test_held_and_paused(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"require": ["proof", "ticket", "approved"]}))
    held = env.pr(1)
    other = env.pr(2)
    env.run()
    control.hold(env.store, "app", held, by="cli:t")
    control.pause(env.store, "app", by="cli:t", reason="looking")
    for n in (held, other):
        env.forge.prs[n - 1].labels.append("approved")
    env.run()
    assert env.entry(other).reason == "paused"
    assert env.entry(held).state is EntryState.HELD
    assert env.writes() == []
    control.resume(env.store, "app", by="cli:t")
    env.run()
    assert env.forge.merged() == [other]
    control.release(env.store, "app", held, by="cli:t")
    env.run()
    assert sorted(env.forge.merged()) == sorted([other, held])


# ------------------------------------------------------------------------------------- crashes


def test_a_pause_during_the_pass_stops_the_merges_not_started(tmp_path: Path) -> None:
    env = Env(tmp_path)
    numbers = [env.pr(n) for n in (1, 2, 3)]
    real = env.forge.merge_at

    def merge_then_pause(*args: Any, **kwargs: Any) -> GuardedMerge:
        answer = real(*args, **kwargs)
        control.pause(env.store, "app", by="cli:t")
        return answer

    env.forge.merge_at = merge_then_pause  # type: ignore[method-assign]
    env.run()
    assert env.forge.merged() == numbers[:1]


def test_a_ready_pull_request_that_left_the_base_is_not_ready_any_more(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"dry_run": True}))
    moved, merged = env.pr(1), env.pr(2)
    env.run()
    assert env.entry(moved).state is env.entry(merged).state is EntryState.READY
    env.forge.prs[moved - 1].base = "other"
    env.forge.prs[merged - 1].state = "merged"
    env.run()
    events = env.event_count()
    env.run()
    assert env.event_count() == events
    left = env.entry(moved)
    assert (left.state, left.reason) == (EntryState.WAITING, "no longer open")
    assert env.entry(merged).state is EntryState.MERGED
    assert env.writes() == []


class Killed(Exception):
    pass


@pytest.mark.parametrize("kill_at", range(1, 7))
def test_killed_after_each_write_of_a_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kill_at: int
) -> None:
    env = Env(tmp_path)
    numbers = [env.pr(1), env.pr(2)]
    seen = [0]
    real_save = merger_store.save_entry
    real_merge = env.forge.merge_at

    def tick() -> None:
        seen[0] += 1
        if seen[0] == kill_at:
            raise Killed

    def save(*args: Any, **kwargs: Any) -> Any:
        out = real_save(*args, **kwargs)
        tick()
        return out

    def merge(*args: Any, **kwargs: Any) -> GuardedMerge:
        out = real_merge(*args, **kwargs)
        tick()
        return out

    monkeypatch.setattr(merger_store, "save_entry", save)
    env.forge.merge_at = merge  # type: ignore[method-assign]
    with pytest.raises(Killed):
        env.run()
    monkeypatch.setattr(merger_store, "save_entry", real_save)
    env.forge.merge_at = real_merge  # type: ignore[method-assign]
    env.run()
    env.run()
    assert sorted(env.forge.merged()) == numbers
    assert all(env.entry(n).state is EntryState.MERGED for n in numbers)
    merges = [e for e in env.store.list_events() if e.type == "merger.merged" and e.ticket_id]
    assert len(merges) == 2


# ------------------------------------------------------------------------------------ guards


@pytest.mark.parametrize("base", ["main", "release/1.5"])
def test_protected_base_is_refused_by_validate(base: str) -> None:
    with pytest.raises(ValueError, match="never merges into"):
        make_config(base_branch=base)


@pytest.mark.parametrize("base", ["main", "release/1.5"])
def test_protected_base_is_refused_by_the_merge_with_validation_bypassed(
    tmp_path: Path, base: str
) -> None:
    config = make_config()
    config.projects["app"].base_branch = base  # validation bypassed
    env = Env(tmp_path, config)
    env.forge.seed_branch(REPO, base)
    number = env.pr(1, base=base)
    env.run()
    assert env.forge.merged() == []
    assert "never merges into" in env.entry(number).reason


def test_no_merger_project_changes_nothing(tmp_path: Path) -> None:
    config = TorcaConfig.model_validate(
        {
            "publishers": {"github": {"type": "github"}},
            "projects": {"app": {"repo": REPO.url, "publisher": "github"}},
        }
    )
    env = Env(tmp_path, config)
    env.pr(1)
    events, calls = env.event_count(), len(env.forge.calls)
    env.run()
    assert (env.event_count(), len(env.forge.calls)) == (events, calls)


def test_dry_run_writes_rows_and_calls_no_write(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"dry_run": True, "batch_size": 2}))
    numbers = [env.pr(n) for n in range(1, 4)]
    conflict = env.pr(4)
    env.forge.conflicts.add(conflict)
    env.run()
    assert would(env) == numbers[:2]
    env.run()
    env.run()
    assert env.writes() == []
    assert env.forge.merged() == []
    assert would(env) == numbers
    assert all(env.entry(n).state is EntryState.READY for n in numbers)
    assert not [e for e in env.store.list_events() if e.type == CONFLICT]


def test_a_dry_run_does_not_stop_at_max_untested(tmp_path: Path) -> None:
    """It tests nothing, so what people merge meanwhile could never clear the limit."""
    keys = {"max_untested": 1, "batch_size": 1}
    env = Env(tmp_path, make_config({"dry_run": True, **keys}))
    for n in range(1, 4):
        number = env.pr(n)
        env.run()
        pr = env.forge.prs[number - 1]
        pr.state, pr.merge_sha = "merged", f"{n}" * 40  # a person merged it
    last = env.pr(4)
    env.run()
    assert env.entry(last).state is EntryState.READY
    assert last in would(env)
    # A live lane does stop there (how it goes on: test_merger_head.py).
    env.config = make_config(keys)
    env.run()
    assert env.entry(last).reason == "max_untested reached"
    assert env.forge.merged() == [1, 2, 3]  # by the people, none by the merger
    assert "merge_at" not in env.forge.names()


def would(env: Env) -> list[int]:
    found = [e for e in env.store.list_events() if e.data.get("would") == "merge"]
    return sorted(int(e.data["pr_number"]) for e in found)


def test_dry_run_keeps_the_interval_and_then_stays_quiet(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"dry_run": True, "batch_size": 2, "interval": "10m"}))
    numbers = [env.pr(n) for n in range(1, 4)]
    env.run()
    env.run()
    assert would(env) == numbers[:2]
    assert env.entry(numbers[2]).reason == "waits for the next round"
    env.clock[0] += timedelta(minutes=10)
    env.run()
    assert would(env) == numbers
    events = env.event_count()
    for _ in range(12):
        env.run()
    assert env.event_count() == events


def test_after_a_dry_run_the_live_pass_merges_and_hands_over_the_conflict(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config({"dry_run": True}))
    good, conflict = env.pr(1), env.pr(2)
    env.forge.conflicts.add(conflict)
    env.run()
    assert (env.entry(conflict).state, env.entry(conflict).reason) == (
        EntryState.WAITING,
        "conflict",
    )
    env.config = make_config()
    env.run()
    assert env.forge.merged() == [good]
    assert env.entry(conflict).state is EntryState.CONFLICT
    assert len([e for e in env.store.list_events() if e.type == CONFLICT]) == 1


def test_dry_run_sends_no_writing_request_to_github(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    import httpx

    from torca.publishers.github import GithubPublisher

    monkeypatch.setenv("GH_TOKEN", "ghp_" + "FAKE" + "x")
    head = "a" * 40
    branch = "torca/1-fix/r1"
    seen: list[tuple[str, str]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        if request.url.path == "/graphql":
            node = {
                "number": 1,
                "url": "https://github.com/example-org/app/pull/1",
                "title": "Fix 1",
                "headRefName": branch,
                "headRefOid": head,
                "baseRefName": "develop",
                "isDraft": False,
                "isCrossRepository": False,
                "mergeable": "MERGEABLE",
                "updatedAt": "2026-12-01T00:00:00Z",
                "reviewDecision": None,
                "author": {"login": "torca-bot"},
                "labels": {"nodes": []},
                "statusCheckRollup": {"state": "SUCCESS"},
                "baseRef": {"target": {"oid": "b" * 40}},
            }
            conn = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": [node]}
            assert "query" in json.loads(request.content)
            return httpx.Response(200, json={"data": {"repository": {"pullRequests": conn}}})
        return httpx.Response(404, json={"message": "Not Found"})

    publisher = GithubPublisher(
        token=GH_REF,
        read_token=GH_REF,
        client=httpx.Client(transport=httpx.MockTransport(handle)),
    )
    env = Env(tmp_path, make_config({"dry_run": True}))
    t, _ = env.store.add_ticket(project="app", title="Fix 1", created_by="cli:t")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
            (ItemState.IN_REVIEW.value, branch, "https://github.com/example-org/app/pull/1", t.id),
        )
    env.finished(t.id, branch, head)
    deps = SimpleNamespace(config=env.config, store=env.store, code_store=None)
    for _ in range(2):
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=env.clock[0],
            notice=lambda n: None,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: publisher),
        )
        merger.step(ctx)
    assert seen
    assert all(method == "GET" or (method, path) == ("POST", "/graphql") for method, path in seen)
    assert env.entry(1).state is EntryState.READY
    assert [e for e in env.store.list_events() if e.data.get("dry_run")]


@pytest.mark.parametrize("guarded", [False, True])
def test_github_queries_with_and_without_allowed_emails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    guarded: bool,
) -> None:
    """Without ``allowed_emails`` the snapshot query is all that is sent; with it, one query of
    the commits of the one pull request, whose e-mails show nowhere."""
    import json

    import httpx

    from torca.publishers.github import GithubPublisher
    from torca.publishers.github_snapshot import COMMITS_QUERY, QUERY

    monkeypatch.setenv("GH_TOKEN", "ghp_" + "FAKE" + "x")
    head = "a" * 40
    branch = "torca/1-fix/r1"
    queries: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/graphql":
            return httpx.Response(404, json={"message": "Not Found"})
        sent = json.loads(request.content)
        queries.append(sent["query"])
        if sent["query"] == COMMITS_QUERY:
            commit = {"author": {"email": "a@example.org"}, "committer": {"email": "b@example.org"}}
            commits = {"totalCount": 1, "nodes": [{"commit": commit}]}
            pull = {"headRefOid": head, "baseRefName": "develop", "commits": commits}
            return httpx.Response(200, json={"data": {"repository": {"pullRequest": pull}}})
        node = {
            "number": 1,
            "url": "https://github.com/example-org/app/pull/1",
            "title": "Fix 1",
            "headRefName": branch,
            "headRefOid": head,
            "baseRefName": "develop",
            "isDraft": False,
            "isCrossRepository": False,
            "mergeable": "MERGEABLE",
            "updatedAt": "2026-12-01T00:00:00Z",
            "reviewDecision": None,
            "author": {"login": "torca-bot"},
            "labels": {"nodes": []},
            "statusCheckRollup": {"state": "SUCCESS"},
            "baseRef": {"target": {"oid": "b" * 40}},
        }
        conn = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": [node]}
        return httpx.Response(200, json={"data": {"repository": {"pullRequests": conn}}})

    publisher = GithubPublisher(
        token=GH_REF,
        read_token=GH_REF,
        client=httpx.Client(transport=httpx.MockTransport(handle)),
    )
    project = {"git": GUARDED} if guarded else {}
    env = Env(tmp_path, make_config({"dry_run": True}, **project))
    t, _ = env.store.add_ticket(project="app", title="Fix 1", created_by="cli:t")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
            (ItemState.IN_REVIEW.value, branch, "https://github.com/example-org/app/pull/1", t.id),
        )
    env.finished(t.id, branch, head)
    deps = SimpleNamespace(config=env.config, store=env.store, code_store=None)
    caplog.set_level("DEBUG")
    for _ in range(2):
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=env.clock[0],
            notice=lambda n: None,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: publisher),
        )
        merger.step(ctx)
        env.clock[0] += timedelta(minutes=1)
    assert env.entry(1).state is EntryState.READY
    assert queries.count(QUERY) == 2
    assert queries.count(COMMITS_QUERY) == (1 if guarded else 0)
    assert len(queries) == 2 + (1 if guarded else 0)
    shown = [repr(e.data) for e in env.store.list_events()] + [caplog.text, repr(env.entry(1))]
    assert not [text for text in shown if "example.org" in text]
