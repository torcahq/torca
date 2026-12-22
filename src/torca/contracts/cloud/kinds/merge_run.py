"""Record kind ``merge_run``: one test run of the merger (``docs/merger.md``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class MergeRunData(KindData):
    """A test run of one commit of a lane. Key: the run id as a decimal string.

    ``kind`` is ``head``, ``retest``, ``bisect``, ``confirm``, ``candidate`` or ``proof``;
    ``state`` is ``queued``, ``running``, ``passed``, ``failed``, ``flaky``, ``lost`` or
    ``cancelled``. The run tests ``green_sha..sha``, which holds ``covers`` merged pull requests.
    ``signature`` (the failure's, made from the output), ``failing`` (up to 50 test names) and
    ``output_tail`` (redacted, at most 8 kB) only with ``logs``. A finished run is sent for 7
    days, then as removed.
    """

    KIND: ClassVar[str] = "merge_run"

    id: int = Field(ge=1)
    project: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    sha: str = Field(min_length=1)
    green_sha: str | None = None
    covers: int = Field(default=0, ge=0)
    state: str = Field(min_length=1)
    job_key: str | None = None
    host: str | None = None
    tries: int = Field(default=1, ge=1)
    signature: str | None = None
    failing: list[str] | None = None
    output_tail: str | None = None
    cause_id: int | None = Field(default=None, ge=1)
    queued_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    updated_at: datetime | None = None

    def record_key(self) -> str:
        return str(self.id)
