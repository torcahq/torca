"""The batch train on torca repos projects (``docs/gate.md``): queue, git, test job and pass.

:mod:`torca.core.train` holds the logic; this module connects it to the rest of torca:

- the **queue** (:func:`train_queue`): the project's ``in_review`` tickets with a result branch
  that are approved: labelled :data:`APPROVED_LABEL`, or with a pull request the forge reports
  approved (the optional :class:`ReviewApproval` method of the ``promote_via`` forge);
- the **git side** (:class:`RepoTrainGit`): the base is fetched into the project's torca repos
  entry, candidates are built there with :func:`~torca.codestore_batch.build_batch` (branch
  ``<prefix>/batch/train-<key>``), a result's commits are checked against the project's
  ``allowed_emails``, and a tested candidate is pushed to the forge's base branch as a
  fast-forward (:func:`~torca.codestore_batch.push_base`, never forced);
- the **test** (:class:`JobTester`): one job on a worker per candidate, submitted like any job.
  It has no agent: the project's ``merge`` runner with ``empty_commit`` (so the job verifies and
  publishes), the gate's ``test`` commands (default: the project's verify) as its verify with
  ``on_fail = "fail"``. It pushes its own branch ``<candidate branch>-r<run>`` (under the
  result prefix, no ``push_to``: the ``repos`` publisher refuses one), so the candidate branch the
  train lands from is never touched by a worker. Its job key is
  ``torca:<installation>:train:<project>.<key>:r<n>``; the report flow hands the result to
  :func:`~torca.core.train.record_report` instead of a ticket. The Bridge never runs project code.

A green candidate is pushed to the base; reconcile's (f2) check then marks each result ``done``
(its branch is merged into the base), or (f) does from its merged pull request.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, runtime_checkable

from torca import paths
from torca.codestore import CodeStore, CodeStoreError
from torca.codestore_batch import build_batch, commit_emails, push_base
from torca.config.resolve import ResolveError, resolve_git, resolve_job
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.jobspec import JobSpec, RepoRef, VerifySpec
from torca.core.code_refresh import BaseRefresher
from torca.core.gate import gate_settings
from torca.core.reconcile_steps import StepContext
from torca.core.steps.landing_detect import CONFLICT, EVENT_PATHS
from torca.core.train import (
    TRAIN_TRACKER,
    Build,
    Candidate,
    Result,
    Train,
    TrainOutcome,
)
from torca.forges import Forge
from torca.host.workspace import email_allowed
from torca.model import ItemState, TicketOverrides, WorkItem
from torca.plugins import (
    ItemRef,
    Notification,
    PublisherError,
    TrackerError,
    TrackerUnavailable,
)
from torca.policy import MERGE_RUNNER_TYPE
from torca.publishers.github import origin_auth
from torca.redact import redact
from torca.store import Store, StoreError

__all__ = [
    "APPROVED_LABEL",
    "TRAIN_TRACKER",
    "JobTester",
    "RepoTrainGit",
    "ReviewApproval",
    "TrainError",
    "batch_projects",
    "candidate_job",
    "train_queue",
    "train_step",
]

_log = logging.getLogger(__name__)

APPROVED_LABEL = "approved"
"""The ticket label that approves a result for the batch train."""


class TrainError(Exception):
    """The train of one or more projects could not run in this pass."""


@runtime_checkable
class ReviewApproval(Protocol):
    """The optional forge method that says whether a pull request is approved."""

    def review_approved(self, repo: RepoRef, head: str) -> bool: ...


def batch_projects(config: TorcaConfig) -> list[str]:
    """The projects with the gate on in ``mode = "batch"`` and a ``promote_via``, by name."""
    return sorted(
        name
        for name, proj in config.projects.items()
        if proj.gate.enabled and proj.gate.mode == "batch" and proj.promote_via is not None
    )


def train_queue(
    store: Store,
    code_store: CodeStore,
    project: str,
    approved: Callable[[str, str], bool] | None = None,
) -> list[Result]:
    """The approved ``in_review`` results of ``project`` whose branch is in its entry.

    ``approved(branch, pr_url)`` asks the forge about a ticket without the label.
    """
    out = []
    for ticket in store.list_tickets([ItemState.IN_REVIEW]):
        if ticket.project != project or not ticket.branch:
            continue
        ok = APPROVED_LABEL in ticket.labels
        if not ok and approved is not None and ticket.pr_url:
            ok = approved(ticket.branch, ticket.pr_url)
        if not ok:
            continue
        head = code_store.commit(project, ticket.branch)
        if head is None:
            continue
        since = ticket.created_at
        since = since if since.tzinfo is not None else since.replace(tzinfo=UTC)
        out.append(Result(ticket.id, ticket.branch, head, ticket.priority, since))
    return out


# --------------------------------------------------------------------------------------- git


@dataclass
class RepoTrainGit:
    """:class:`~torca.core.train.TrainGit` for a project's torca repos entry."""

    config: TorcaConfig
    code_store: CodeStore
    project: str
    resolver: SecretResolver = field(default_factory=SecretResolver)
    _refused: dict[tuple[str, str], int] = field(default_factory=dict)

    @property
    def entry(self) -> Path:
        return self.code_store.entry_path(self.project)

    def _token(self) -> SecretValue | None:
        proj = self.config.projects[self.project]
        via = self.config.publishers.get(proj.promote_via) if proj.promote_via else None
        return origin_auth(via, RepoRef(url=proj.repo, base_branch=proj.base_branch), self.resolver)

    def base_head(self) -> str:
        refreshed = BaseRefresher(self.config, self.code_store, resolver=self.resolver)
        result = refreshed.refresh(self.project)
        if not result.ok or result.commit is None:
            raise CodeStoreError(result.reason or "the base branch was not fetched")
        return result.commit

    def build(self, name: str, base: str, results: Sequence[Result]) -> Build:
        proj = self.config.projects[self.project]
        built = build_batch(
            self.entry, proj.base_branch, name, [(r.ticket, r.branch) for r in results]
        )
        return Build(
            ok=built.ok,
            branch=built.branch,
            commit=built.commit,
            conflict_ticket=built.conflict_ticket,
            files=tuple(built.files),
        )

    def refused_commits(self, base: str, result: Result) -> int:
        key = (base, result.head)
        if key not in self._refused:
            git = resolve_git(self.project, self.config)
            self._refused[key] = sum(
                1
                for _sha, author, committer in commit_emails(self.entry, result.head, base)
                if not (email_allowed(author, git) and email_allowed(committer, git))
            )
        return self._refused[key]

    def push(self, base: str, commit: str) -> bool:
        proj = self.config.projects[self.project]
        return push_base(self.entry, proj.repo, proj.base_branch, commit, self._token())


# -------------------------------------------------------------------------------------- test


def _merge_runner(config: TorcaConfig) -> str | None:
    names = sorted(n for n, r in config.runners.items() if r.type == MERGE_RUNNER_TYPE)
    return names[0] if names else None


def candidate_job(
    config: TorcaConfig,
    project: str,
    candidate: Candidate,
    build: Build,
    run: int,
    installation: str,
) -> JobSpec:
    """The job that tests ``build`` on a worker; see the module docstring."""
    runner = _merge_runner(config)
    if runner is None:
        raise TrainError('the batch train needs a [runners.<name>] with type = "merge"')
    if build.branch is None:
        raise TrainError("the candidate has no branch")
    proj = config.projects[project]
    test = gate_settings(config, project).test
    commands = list(test) if test is not None else list(proj.verify.commands)
    if not commands:
        raise TrainError(f"project {project!r} has no test commands (gate test or verify)")
    tickets = ", ".join(str(t) for t in candidate.tickets)
    stamp = datetime.now(UTC)
    item = WorkItem(
        ref=ItemRef(tracker=TRAIN_TRACKER, id=f"{project}.{candidate.key}"),
        project=project,
        title=f"batch test of tickets {tickets}",
        body=f"Test the batch candidate {build.branch} ({build.commit}).",
        created_at=stamp,
        updated_at=stamp,
        overrides=TicketOverrides(runner=runner),
    )
    spec = resolve_job(item, project, config, run, installation)
    return spec.model_copy(
        update={
            "repo": spec.repo.model_copy(update={"start_ref": build.branch}),
            "branch": f"{build.branch}-r{run}",
            "runner": spec.runner.model_copy(
                update={"options": {"base": build.branch, "empty_commit": True}}
            ),
            "verify": VerifySpec(
                commands=list(commands), timeout_s=proj.verify.timeout_s, on_fail="fail"
            ),
            "publish": spec.publish.model_copy(
                update={"open_pr": False, "draft": False, "push_to": None}
            ),
        }
    )


@dataclass
class JobTester:
    """:class:`~torca.core.train.Tester` that submits a test job to the workers."""

    ctx: StepContext
    project: str

    def submit(self, candidate: Candidate, build: Build, run: int) -> None:
        deps = self.ctx.deps
        spec = candidate_job(
            deps.config, self.project, candidate, build, run, deps.installation_id()
        )
        deps.prefect.submit_job(spec)
        _log.info("train %s: test job %s submitted", self.project, spec.job_key)


# -------------------------------------------------------------------------------------- pass


@dataclass
class _Project:
    ctx: StepContext
    name: str
    forge: Forge | None

    def comment(self, result: Result, body: str, key: str) -> None:
        tracker = self.ctx.deps.tracker
        tracker.comment(ItemRef(tracker=tracker.name, id=str(result.ticket)), body, key)

    def on_red(self, result: Result, reason: str) -> None:
        body = (
            f"The batch train did not land `{result.branch}` at {result.head[:12]}: {reason}. "
            "The result stays in review; a new push to it is tried again in the next pass."
        )
        self.comment(result, body, f"gate.batch_red:{result.head}")
        self.ctx.notice(
            Notification(
                kind="gate_failed",
                severity="warning",
                title=f"batch train: ticket {result.ticket} failed",
                body_md=body,
                dedup_key=f"gate_failed:{result.ticket}:{result.head}:batch",
                facts={"ticket": str(result.ticket), "project": self.name, "reason": reason},
            )
        )

    def on_conflict(self, result: Result, base: str, files: Sequence[str]) -> None:
        """Hand a left-out result to the landing actions (R2-LAND-ACT), as R2-LAND-DETECT
        records a conflict."""
        self.ctx.deps.store.append_event(
            CONFLICT,
            dedup_key=f"{CONFLICT}:{result.ticket}:{result.branch}:{base}",
            ticket_id=result.ticket,
            data={"branch": result.branch, "base": base, "paths": list(files)[:EVENT_PATHS]},
        )

    def approved(self, branch: str, pr_url: str) -> bool:
        if not isinstance(self.forge, ReviewApproval):
            return False
        proj = self.ctx.deps.config.projects[self.name]
        return self.forge.review_approved(
            RepoRef(url=proj.repo, base_branch=proj.base_branch), branch
        )

    def run(self, code_store: CodeStore) -> TrainOutcome:
        deps = self.ctx.deps
        queue = train_queue(deps.store, code_store, self.name, self.approved)
        if not queue:
            return TrainOutcome()
        train = Train(
            self.name,
            RepoTrainGit(deps.config, code_store, self.name),
            JobTester(self.ctx, self.name),
            deps.store,
            max_batch=gate_settings(deps.config, self.name).max_batch,
            on_red=self.on_red,
            on_conflict=self.on_conflict,
        )
        return train.run(queue)


def default_code_store(config: TorcaConfig) -> CodeStore:
    bridge = config.bridge
    installation = bridge.installation or paths.installation_id(paths.data_dir(bridge.data_dir))
    return CodeStore(paths.repos_dir(bridge.data_dir, config.repos.path), installation=installation)


def train_step(ctx: StepContext, forge_for: Callable[[str], Forge | None]) -> None:
    """One train pass over every batch project; raises :class:`TrainError` naming the projects
    that failed (the others still ran)."""
    config = ctx.deps.config
    code_store = ctx.deps.code_store or default_code_store(config)
    failed: list[str] = []
    for name in batch_projects(config):
        try:
            if not code_store.exists(name):
                continue  # no result has reached torca repos yet
            outcome = _Project(ctx, name, forge_for(name)).run(code_store)
            if outcome.state != "idle":
                _log.info("train %s: %s %s", name, outcome.state, outcome.landed)
        except (
            CodeStoreError,
            PublisherError,
            ResolveError,
            TrackerError,
            TrackerUnavailable,
            TrainError,
            StoreError,
            sqlite3.Error,
        ) as exc:
            failed.append(f"{name}: {redact(str(exc)) or type(exc).__name__}")
    if failed:
        raise TrainError("; ".join(failed))
