"""The merger's test runs (``docs/merger.md``): the job that tests a commit of the base branch, its
key, what its report says, and the pure decisions the step makes from the run rows.

A run tests one commit that is already on the base branch: a job without an agent, like the batch
train's test job (:func:`torca.core.train_jobs.candidate_job`): the ``merge`` runner with
``empty_commit``, ``start_ref`` the commit, the ``test`` commands as verify with
``on_fail = "fail"``, no pull request. Unlike the train's job it **pushes nothing**:
``publish.type`` is ``"none"`` (:data:`~torca.contracts.jobspec.PUBLISH_NONE`), so the job ends
after its verify. A worker too old to know that type ends the job ``infra_failure`` before it
clones, which is a run without a verdict (``lost``).

The job key is ``torca:<installation>:merger:<project>.<kind>.<sha12>:r<tries>``: submitting the
same run twice is one job. :func:`record_report` writes what the job's report says onto the run
row; the step (:mod:`torca.core.steps.merger`) decides everything else in its next pass.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from torca import merger_store
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import PUBLISH_NONE, JobSpec, VerifySpec
from torca.contracts.parts import ItemRef
from torca.core.train import _verdict
from torca.core.verify_pause import signature
from torca.merger_model import EntryState, MergerEventType, RunKind, RunState
from torca.merger_store import Lane, MergerEvent, Run, Saved
from torca.model import TicketOverrides, WorkItem, job_key
from torca.policy import MERGE_RUNNER_TYPE
from torca.redact import redact
from torca.store import Store

__all__ = [
    "ACTIVE",
    "MAX_LOST",
    "MERGER_TRACKER",
    "TESTS",
    "MergerRunError",
    "check_testable",
    "failed_signature",
    "item_id",
    "lost_streak",
    "next_tries",
    "queue_run",
    "record_report",
    "run_job",
    "run_job_key",
    "test_commands",
    "verdicts",
]

_log = logging.getLogger(__name__)

MERGER_TRACKER = "merger"
"""The tracker part of a run's job key; :mod:`torca.core.report` routes its reports here."""
MAX_LOST = 3
"""Runs of one commit that may end without a verdict in a row before the lane needs a person."""
TESTS = frozenset({RunKind.HEAD, RunKind.RETEST, RunKind.CONFIRM})
"""The kinds of run that test the head of the lane. ``confirm``: once more after a fix ticket that
changed nothing (:mod:`torca.core.merger_causes`)."""
ACTIVE = frozenset({RunState.QUEUED, RunState.RUNNING})
_FINAL = frozenset(
    {RunState.PASSED, RunState.FAILED, RunState.FLAKY, RunState.LOST, RunState.CANCELLED}
)


class MergerRunError(Exception):
    """A test run cannot be made for this project (no ``merge`` runner, no test commands)."""


def item_id(project: str, kind: RunKind, sha: str) -> str:
    """``<project>.<kind>.<sha12>``: the item part of a run's job key."""
    return f"{project}.{kind.value}.{sha[:12]}"


def run_job_key(installation: str, project: str, kind: RunKind, sha: str, tries: int) -> str:
    """The deterministic job key of a run."""
    return job_key(installation, MERGER_TRACKER, item_id(project, kind, sha), tries)


def test_commands(config: TorcaConfig, project: str) -> list[str]:
    """The ``test`` commands of the project's merger, else its ``verify`` commands."""
    test = config.merger_of(project).test
    return list(test) if test is not None else list(config.projects[project].verify.commands)


def check_testable(config: TorcaConfig, project: str) -> None:
    """Raise :class:`MergerRunError` unless runs of ``project`` can be made."""
    if _merge_runner(config) is None:
        raise MergerRunError('the merger\'s test runs need a [runners.<name>] with type = "merge"')
    if not test_commands(config, project):
        raise MergerRunError(f"project {project!r} has no test commands (merger test or verify)")


def _merge_runner(config: TorcaConfig) -> str | None:
    return next((n for n, r in sorted(config.runners.items()) if r.type == MERGE_RUNNER_TYPE), None)


def run_job(config: TorcaConfig, run: Run, installation: str) -> JobSpec:
    """The job of ``run`` (see the module docstring). Raises :class:`MergerRunError`."""
    project = run.project
    check_testable(config, project)
    runner = _merge_runner(config)
    proj = config.projects[project]
    settings = config.merger_of(project)
    commands = test_commands(config, project)
    stamp = datetime.now(UTC)
    item = WorkItem(
        ref=ItemRef(tracker=MERGER_TRACKER, id=item_id(project, run.kind, run.sha)),
        project=project,
        title=f"merger {run.kind.value} test of {proj.base_branch} at {run.sha[:12]}",
        body=f"Test {proj.base_branch} at {run.sha}. Nothing is pushed.",
        created_at=stamp,
        updated_at=stamp,
        overrides=TicketOverrides(runner=runner),
    )
    spec = resolve_job(item, project, config, run.tries, installation)
    publisher_name = config.merger_test_publisher(proj)
    publisher = config.publishers.get(publisher_name)
    kind = publisher.type if publisher is not None else None
    app = kind == "github" and getattr(publisher, "auth", None) == "app"
    timeout = settings.test_timeout or proj.verify.timeout_s
    return spec.model_copy(
        update={
            # The commit is on the forge the merger merges on, not in a torca repos entry.
            "repo": spec.repo.model_copy(
                update={
                    "url": proj.repo,
                    "start_ref": run.sha,
                    "local_path": None,
                    "http_path": None,
                }
            ),
            "branch": f"{proj.branch_prefix}/merger-{run.kind.value}-{run.sha[:12]}/r{run.tries}",
            "runner": spec.runner.model_copy(
                update={"options": {"base": proj.base_branch, "empty_commit": True}}
            ),
            "verify": VerifySpec(commands=commands, timeout_s=timeout, on_fail="fail"),
            "publish": spec.publish.model_copy(
                update={
                    "publisher": publisher_name,
                    "type": PUBLISH_NONE,
                    "clone_type": kind,
                    "open_pr": False,
                    "draft": False,
                    "push_to": None,
                    "credentials": "bridge" if app else None,
                }
            ),
        }
    )


# ------------------------------------------------------------------------------------ rows


def next_tries(runs: Iterable[Run], kind: RunKind, sha: str) -> int:
    """``tries`` of the next row of ``kind`` for ``sha``: one more than the last."""
    return 1 + max((r.tries for r in runs if r.kind is kind and r.sha == sha), default=0)


def lost_streak(runs: Iterable[Run], sha: str) -> int:
    """How many runs of ``sha`` (head and retest) ended ``lost`` since its last verdict."""
    mine = sorted((r for r in runs if r.sha == sha and r.kind in TESTS), key=_order)
    count = 0
    for run in reversed(mine):
        if run.state is not RunState.LOST:
            break
        count += 1
    return count


def _order(run: Run) -> tuple[datetime, int]:
    return (run.queued_at, run.id or 0)


def verdicts(runs: Iterable[Run], sha: str) -> list[Run]:
    """The runs of ``sha`` that ended with a verdict, oldest first."""
    found = (
        r
        for r in runs
        if r.sha == sha
        and r.kind in TESTS
        and r.state in (RunState.PASSED, RunState.FAILED, RunState.FLAKY)
    )
    return sorted(found, key=_order)


# ---------------------------------------------------------------------------------- report


def queue_run(
    store: Store, db: sqlite3.Connection, lane: Lane, run: Run, event: MergerEvent
) -> Saved[Run]:
    """Write the new ``run`` of ``lane``'s head with the merged entries it covers, inside the
    transaction. Every merge is written together with the head that contains it, so the merged
    entries of this moment are in ``lane.head_sha``; ``lane`` must be the stored row."""
    current = merger_store.find_lane(db, run.project)
    if current is None or current.event_id != lane.event_id or current.head_sha != run.sha:
        raise merger_store.StaleRowError(f"the lane of {run.project!r} changed meanwhile")
    merged = merger_store.entries_in(db, run.project, [EntryState.MERGED])
    ids = tuple(e.id for e in merged if e.id is not None and not e.reason)
    return merger_store.write_run(store, db, replace(run, entry_ids=ids, covers=len(ids)), event)


def record_report(store: Store, item: str, tries: int, result: JobResult) -> None:
    """Write the report of a run's job onto its row; safe to call again.

    ``success`` is ``passed``, a failed test (or a timeout) ``failed``, anything else ``lost``
    (the batch train's rule, :func:`torca.core.train.record_report`). A passed retest of a
    commit that failed before is ``flaky``, and so is each failed run of that commit, in one
    transaction. A report of a run that has a final state already changes nothing.
    """
    run = merger_store.run_by_job_key(store, result.job_key)
    if run is None:
        _log.warning("merger: report %s matches no run (%s r%d)", result.job_key, item, tries)
        return
    if run.state in _FINAL:
        return
    verdict = _verdict(result)
    sig = signature(result.verify) if verdict is False else None
    if verdict is True:
        state = RunState.PASSED
    elif verdict is False:
        state = RunState.FAILED
    else:
        state = RunState.LOST
    output = result.verify.tail if result.verify.ran else result.detail
    with store.transaction() as db:
        failed = [
            r
            for r in merger_store.runs_in(db, run.project, [RunState.FAILED])
            if r.sha == run.sha and r.kind in TESTS and r.id != run.id
        ]
        if state is RunState.PASSED and run.kind is RunKind.RETEST and failed:
            state = RunState.FLAKY
        done = replace(
            run,
            state=state,
            host=result.host or None,
            signature=sig,
            output_tail=redact(output) or None,
            finished_at=result.ended_at or store.clock(),
        )
        event = MergerEvent(
            MergerEventType.RUN_FINISHED,
            f"{run.job_key}:{state.value}",
            {"outcome": result.outcome.value},
        )
        merger_store.write_run(store, db, done, event)
        if state is RunState.FLAKY:
            for old in failed:
                flaky = replace(old, state=RunState.FLAKY)
                mark = MergerEvent(
                    MergerEventType.RUN_FINISHED, f"flaky:{run.id}", {"retest_run_id": run.id}
                )
                merger_store.write_run(store, db, flaky, mark)


def failed_signature(runs: Sequence[Run]) -> str | None:
    """The signature of the first failed (or flaky) run among ``runs`` that has one."""
    for run in runs:
        if run.state in (RunState.FAILED, RunState.FLAKY) and run.signature:
            return run.signature
    return None
