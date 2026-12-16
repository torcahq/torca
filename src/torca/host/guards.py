"""Guard interface of the pool host (SPEC §5.5). Types only; the guards come in M1-E4-S3."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from torca.config.schema import HostConfig
from torca.contracts.jobspec import JobSpec
from torca.model import Pause

__all__ = ["Guard", "GuardContext", "GuardResult"]


class GuardContext(BaseModel):
    """What a guard may look at. ``job`` is ``None`` for the periodic check and set for the
    per-job pre-flight."""

    model_config = ConfigDict(frozen=True)

    host: HostConfig
    scratch_path: Path
    running_jobs: int = Field(ge=0)
    job: JobSpec | None = None
    pauses: list[Pause] = Field(default_factory=list)


class GuardResult(BaseModel):
    """The verdict of one guard. A hard failure stops intake on this host; a soft one is only
    reported."""

    model_config = ConfigDict(frozen=True)

    name: str
    ok: bool
    detail: str = ""
    hard: bool = True


@runtime_checkable
class Guard(Protocol):
    """A local, fast (under 2 s), side-effect-free check on a pool host."""

    name: str

    def check(self, ctx: GuardContext) -> GuardResult:
        """Run the check."""
        ...
