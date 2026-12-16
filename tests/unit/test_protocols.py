"""Dummy implementations assigned to each Protocol type, so that mypy checks conformance."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from torca.config.schema import HostConfig
from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.contracts.parts import ItemRef, Limits
from torca.host.guards import Guard, GuardContext, GuardResult
from torca.host.process import ProcessHost
from torca.model import ClaimResult, ItemState, Outcome, WorkItem
from torca.plugins import (
    CheckResult,
    CredentialPlan,
    Notification,
    Notifier,
    Publisher,
    PublishRequest,
    PublishResult,
    PullRequest,
    PullRequestState,
    RunContext,
    Runner,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    TrackerAdapter,
)
from torca.plugins import Outcome as PluginsOutcome

REPO = RepoRef(url="https://example.invalid/acme/app.git", base_branch="main")


class DummyTracker:
    name = "dummy"

    def __init__(self, name: str, config: dict[str, object], secrets: SecretResolver) -> None:
        self.name = name

    def list_ready(self, limit: int) -> list[WorkItem]:
        return []

    def list_claimed(self) -> list[WorkItem]:
        return []

    def get(self, ref: ItemRef) -> WorkItem | None:
        return None

    def claim(self, item: WorkItem, claim_id: str, run: int) -> ClaimResult:
        return ClaimResult(ok=True)

    def confirm_claim(self, ref: ItemRef, claim_id: str) -> bool:
        return True

    def set_state(self, ref: ItemRef, state: ItemState, note: str = "") -> None:
        return None

    def comment(self, ref: ItemRef, body_md: str, dedup_key: str) -> None:
        return None

    def link_pr(self, ref: ItemRef, pr_url: str) -> None:
        return None

    def release(
        self,
        ref: ItemRef,
        claim_id: str,
        to: Literal["ready", "blocked", "retry"],
        reason_md: str,
        counted: Literal["attempt", "infra", "none"],
    ) -> None:
        return None

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


class DummyRunner:
    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True, version="1", authenticated=None)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan(keep_home=True)

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        return RunnerResult(outcome=Outcome.SUCCESS, detail="ok")


class DummyPublisher:
    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        return SecretValue("FAKE-token", "env:FAKE")

    def publish(self, req: PublishRequest) -> PublishResult:
        return PublishResult(branch=req.branch, commit="0" * 40)

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        return None

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        return "none"

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


class DummyNotifier:
    def send(self, n: Notification) -> bool:
        return True

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


class DummyGuard:
    name = "dummy"

    def check(self, ctx: GuardContext) -> GuardResult:
        return GuardResult(name=self.name, ok=True)


def test_protocols(tmp_path: Path) -> None:
    # The annotations are the test: mypy checks each dummy against its Protocol.
    tracker: TrackerAdapter = DummyTracker("t", {}, SecretResolver())
    runner: Runner = DummyRunner()
    publisher: Publisher = DummyPublisher()
    notifier: Notifier = DummyNotifier()
    guard: Guard = DummyGuard()

    assert tracker.list_ready(1) == []

    req = RunnerRequest(
        job_key="k",
        workspace=tmp_path,
        prompt="p",
        limits=Limits(timeout_s=1),
        log_dir=tmp_path,
    )
    ctx = RunContext(
        process=ProcessHost(),
        emit=lambda _type, _data: None,
        cancel_requested=lambda: False,
        log_dir=tmp_path,
    )
    result = runner.run(req, ctx)
    assert result.outcome is Outcome.SUCCESS
    assert result.error_kind is None
    assert result.raw is None
    assert runner.probe().available
    assert runner.credentials().keep_home

    assert publisher.pr_state(REPO, "b") == "none"
    assert publisher.find_pr(REPO, "b") is None
    token = publisher.git_auth(REPO)
    assert token is not None
    assert "FAKE-token" not in repr(token)
    assert notifier.send(Notification(kind="blocked", severity="info", title="t", dedup_key="k"))

    guard_result = guard.check(
        GuardContext(host=HostConfig(), scratch_path=tmp_path, running_jobs=0, job=None, pauses=[])
    )
    assert guard_result.ok
    assert guard_result.hard


def test_outcome_is_reexported() -> None:
    # Plug-ins may import only torca.contracts and torca.plugins.
    assert PluginsOutcome is Outcome


def test_workitem_reexport_is_usable() -> None:
    now = datetime.now(UTC)
    item = WorkItem(
        ref=ItemRef(tracker="t", id="1"), project="p", title="x", created_at=now, updated_at=now
    )
    assert item.ref.id == "1"
