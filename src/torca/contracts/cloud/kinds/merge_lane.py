"""Record kind ``merge_lane``: the merger of one project (``docs/merger.md``).

Sent only for a project that has the merger on. A service that does not know the kind ignores it.
"""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import CloudModel, KindData


class MergeLaneNumbers(CloudModel):
    """What the merger did in the last ``period_s`` seconds, each number with its sample size.

    ``wait_median_s``: the median time from ``ready`` to merged of the ``wait_n`` pull requests
    merged in the period (``null`` when none). ``red_s``: seconds of the period during which a
    cause was open, over ``red_n`` causes. ``runs_n`` test runs finished, ``runs_failed`` of them
    failed and ``runs_flaky`` were flaky. ``merged_with_proof`` of the ``merged_n`` pull requests
    merged carried a test proof of their head commit.
    """

    period_s: int = Field(default=86400, ge=1)
    wait_median_s: int | None = Field(default=None, ge=0)
    wait_n: int = Field(default=0, ge=0)
    red_s: int = Field(default=0, ge=0)
    red_n: int = Field(default=0, ge=0)
    runs_n: int = Field(default=0, ge=0)
    runs_failed: int = Field(default=0, ge=0)
    runs_flaky: int = Field(default=0, ge=0)
    merged_n: int = Field(default=0, ge=0)
    merged_with_proof: int = Field(default=0, ge=0)


class MergeLaneData(KindData):
    """A project's lane. Key: the project name.

    ``state`` is ``green``, ``untested``, ``testing``, ``red``, ``bisecting``, ``fixing`` or
    ``needs_you``; ``paused`` is a flag beside it. ``paused_by`` is ``cloud:<member>``, or ``cli``
    for a pause set at the Bridge (the local user and host name are never sent);
    ``pause_reason`` only with ``tickets``. ``settings`` are the merger's settings in effect for
    the project (names of branches and commands are not among them). ``entries`` counts the
    lane's pull requests by state; ``oldest_ready_at`` is when the oldest ``ready`` one became
    ready. ``api_*`` come from the last GitHub answer.
    """

    KIND: ClassVar[str] = "merge_lane"

    project: str = Field(min_length=1)
    state: str = Field(min_length=1)
    paused: bool = False
    paused_by: str | None = None
    paused_at: datetime | None = None
    pause_reason: str | None = None
    head_sha: str | None = None
    head_seen_at: datetime | None = None
    green_sha: str | None = None
    green_at: datetime | None = None
    api_remaining: int | None = None
    api_limit: int | None = None
    api_resets_at: datetime | None = None
    last_round_at: datetime | None = None
    updated_at: datetime | None = None
    settings: dict[str, str | int | bool | list[str]] = Field(default_factory=dict)
    entries: dict[str, int] = Field(default_factory=dict)
    oldest_ready_at: datetime | None = None
    numbers: MergeLaneNumbers = Field(default_factory=MergeLaneNumbers)

    def record_key(self) -> str:
        return self.project
