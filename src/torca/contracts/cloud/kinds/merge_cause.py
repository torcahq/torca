"""Record kind ``merge_cause``: one thing that broke a lane's base branch (``docs/merger.md``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class MergeCauseData(KindData):
    """A cause. Key: the cause id as a decimal string.

    ``state`` is ``open``, ``bisecting``, ``fixing``, ``reverting``, ``closed`` or ``needs_you``;
    ``closed_as`` (``fixed``, ``reverted``, ``flaky``, ``passed_on_retest``, ``by_person``) is set
    once it is closed, and a closed cause is sent for 7 days, then as removed. The base was green
    at ``green_sha`` and red at ``red_sha``. ``culprit_sha`` without ``culprit_entry_id`` is a
    commit the merger did not merge. ``needs_you_reason`` only with ``tickets``;
    ``signature`` (made from the test output) only with ``logs``.
    """

    KIND: ClassVar[str] = "merge_cause"

    id: int = Field(ge=1)
    project: str = Field(min_length=1)
    signature: str | None = None
    state: str = Field(min_length=1)
    closed_as: str | None = None
    first_run_id: int | None = Field(default=None, ge=1)
    red_sha: str | None = None
    green_sha: str | None = None
    culprit_entry_id: int | None = Field(default=None, ge=1)
    culprit_sha: str | None = None
    fix_attempts: int = Field(default=0, ge=0)
    fix_ticket_id: int | None = Field(default=None, ge=1)
    opened_at: datetime | None = None
    closed_at: datetime | None = None
    needs_you_reason: str | None = None
    updated_at: datetime | None = None

    def record_key(self) -> str:
        return str(self.id)
