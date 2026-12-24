"""``JobResult`` (``torca.jobresult/1``): the payload of the report run (SPEC §4.3)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, ClassVar

from pydantic import AfterValidator, Field, model_validator

from torca.contracts.base import (
    Contract,
    Detail,
    SummaryMd,
    WireModel,
    truncate_utf8_tail,
)
from torca.contracts.cause import DECLINE_PAUSED as DECLINE_PAUSED
from torca.contracts.cause import Cause, cause_of
from torca.contracts.event import JobEvent
from torca.contracts.parts import QuotaSignal, QuotaWindow, Usage
from torca.model import Outcome

VERIFY_TAIL_MAX_BYTES = 4 * 1024
"""``VerifyResult.tail`` keeps at most this many UTF-8 bytes of the end of the output."""

MAX_RESULT_EVENTS = 50
"""A result carries at most this many host-side events; older ones are dropped."""

MAX_CAUSE_PATHS = 100
"""``JobResult.cause_paths`` keeps at most this many paths; a cut list ends with ``"…"``."""

DECLINE_SCOPE_HOST = "host"
"""``decline_scope`` of a :data:`DECLINE_PAUSED` run that only a pause of its host covered. Intake
does not skip host pauses, so such a run is submitted again after ``decline_delay_s`` (another host
of the route may take it) instead of waiting in ``ready`` for the next intake poll."""


def _tail(text: str) -> str:
    return truncate_utf8_tail(text, VERIFY_TAIL_MAX_BYTES)


class VerifyResult(WireModel):
    """What the verify step did (SPEC §4.3 ``verify``).

    ``failed_command`` and ``failed_status`` were added within major 1: the command that failed
    (redacted) and how it ended, ``exit <N>``, ``signal <N>`` or ``timed out``. A result of an
    older worker has neither (the verify-failure pause then reads them from ``tail``), and an
    older Bridge ignores them.
    """

    ran: bool = False
    passed: bool = False
    tail: Annotated[str, AfterValidator(_tail)] = ""
    failed_command: str | None = None
    failed_status: str | None = None


def _cut_paths(paths: list[str]) -> list[str]:
    return paths if len(paths) <= MAX_CAUSE_PATHS else [*paths[: MAX_CAUSE_PATHS - 1], "…"]


def _last_events(events: list[JobEvent]) -> list[JobEvent]:
    return events[-MAX_RESULT_EVENTS:]


class JobResult(Contract):
    """How one job run ended (``torca.jobresult/1``; same major as the JobSpec).

    An unknown ``outcome`` reads as ``infra_failure`` and keeps the raw value in ``detail``.
    ``detail`` (2 kB) and ``summary_md`` (8 kB) are truncated with a marker. ``windows``,
    ``base_commit``, ``decline_reason``, ``decline_scope``, ``changed_files``, ``cause`` and
    ``cause_paths`` were added within major 1: an older Bridge ignores them, and a result without
    them reads as empty. An unknown ``cause`` (a newer worker's) reads as ``None``. Decide on
    :meth:`why`, never on ``detail``.
    """

    contract_name: ClassVar[str] = "jobresult"

    schema_: str = Field(default="torca.jobresult/1", alias="schema")
    job_key: str = Field(min_length=1)
    run_ref: str = ""
    outcome: Outcome
    detail: Detail = ""
    decline_reason: str | None = None
    """Why a run was declined, where that changes the counting: :data:`DECLINE_PAUSED`."""
    decline_scope: str | None = None
    """With :data:`DECLINE_PAUSED`: :data:`DECLINE_SCOPE_HOST` when only a pause of the host
    covered the run, else ``None``."""
    cause: Cause | None = None
    """Why the run ended, where code decides on it; ``None`` from older workers (:meth:`why`)."""
    cause_paths: Annotated[list[str], AfterValidator(_cut_paths)] = Field(default_factory=list)
    """With :attr:`Cause.MERGE_CONFLICT` and :attr:`Cause.WORKFLOW_PUSH_REFUSED`: the files."""
    summary_md: SummaryMd = ""
    host: str = ""
    worker_version: str = ""
    started_at: datetime | None = None
    ended_at: datetime | None = None
    branch: str | None = None
    commit: str | None = None
    base_commit: str | None = None
    """The commit the job's clone started from; ``None`` from older workers or before the clone."""
    changed_files: list[str] = Field(default_factory=list)
    """Files ``commit`` changed since it left ``base_commit``, sorted; empty without a commit. A
    list cut by the worker ends with ``"…"``."""
    pr_url: str | None = None
    verify: VerifyResult = Field(default_factory=VerifyResult)
    usage: Usage = Field(default_factory=Usage)
    quota: QuotaSignal | None = None
    windows: list[QuotaWindow] = Field(default_factory=list)
    """Usage windows the runner last saw; empty from runners (and workers) that report none."""
    log_path: str | None = None
    events: Annotated[list[JobEvent], AfterValidator(_last_events)] = Field(default_factory=list)

    def why(self) -> tuple[Cause | None, list[str]]:
        """The cause and its paths: ``cause`` when set, else worked out from an older text."""
        return cause_of(self.cause, self.cause_paths, self.detail, self.decline_reason)

    @model_validator(mode="before")
    @classmethod
    def _unknown_cause(cls, data: object) -> object:
        """An unknown cause reads as none (with no facts): this version cannot act on it."""
        cause = data.get("cause") if isinstance(data, dict) else None
        if isinstance(data, dict) and cause is not None and Cause.read(cause) is None:
            data = {**data, "cause": None, "cause_paths": []}
        return data

    @model_validator(mode="before")
    @classmethod
    def _unknown_outcome(cls, data: object) -> object:
        """Degrade an unknown outcome to ``infra_failure`` with the raw value kept in ``detail``."""
        if isinstance(data, dict) and "outcome" in data:
            outcome, raw = Outcome.read(data["outcome"])
            if raw is not None:
                note = f"unknown outcome {raw!r}"
                detail = data.get("detail") or ""
                data = {
                    **data,
                    "outcome": outcome,
                    "detail": f"{note}: {detail}" if detail else note,
                }
        return data
