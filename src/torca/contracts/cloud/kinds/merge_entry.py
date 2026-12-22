"""Record kind ``merge_entry``: one pull request the merger knows (``docs/merger.md``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import CloudModel, KindData


class MergeProof(CloudModel):
    """The test proof of the pull request's head commit: the run (``job_key``), the commit it
    tested, a digest of the test commands, how many passed, and when. The host is not sent."""

    job_key: str
    commit: str
    commands_digest: str
    passed: int = Field(ge=0)
    at: datetime


class MergeEntryData(KindData):
    """A pull request. Key: ``<project>#<number>``.

    ``kind`` is ``work``, ``fix``, ``revert`` or ``foreign`` (not opened by torca; then
    ``ticket_id`` is ``null``). ``state`` is ``waiting``, ``ready``, ``merging``, ``merged``,
    ``landed``, ``conflict``, ``culprit``, ``reverted``, ``closed`` or ``held``; ``landed``,
    ``reverted`` and ``closed`` are final, and a final entry is sent for 7 days, then as removed.
    ``pr_url``, ``title``, ``author``, ``head_branch``, ``base`` and ``reason`` only with
    ``tickets``. ``held_by`` is ``cloud:<member>`` or ``cli``.
    """

    KIND: ClassVar[str] = "merge_entry"

    id: int = Field(ge=1)
    project: str = Field(min_length=1)
    pr_number: int = Field(ge=1)
    pr_url: str | None = None
    title: str | None = None
    author: str | None = None
    ticket_id: int | None = Field(default=None, ge=1)
    kind: str = Field(min_length=1)
    head_branch: str | None = None
    head_sha: str | None = None
    base: str | None = None
    state: str = Field(min_length=1)
    reason: str | None = None
    proof: MergeProof | None = None
    first_seen_at: datetime | None = None
    ready_at: datetime | None = None
    merged_at: datetime | None = None
    merge_sha: str | None = None
    landed_at: datetime | None = None
    held_by: str | None = None
    held_at: datetime | None = None
    cause_id: int | None = Field(default=None, ge=1)
    updated_at: datetime | None = None

    def record_key(self) -> str:
        return f"{self.project}#{self.pr_number}"
