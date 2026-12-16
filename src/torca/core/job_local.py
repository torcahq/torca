"""Local :class:`~torca.core.job.JobPorts` for ``torca dev run-job``: no Prefect, no Bridge.

Guards run through :func:`~torca.host.guards.run_guards` (the Release 1 guards, with a probe of
the job's runner), the report is printed as JSON, a decline is written to stderr and makes the
command exit non-zero, and the fencing check always passes. ``cancel_requested`` turns true after
:meth:`LocalPorts.cancel` (for example from a signal handler).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TextIO

from torca.config.schema import HostConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.core.job import JOB_ID_ENV, SLOT_ENV, RunnerFactory, RunnerSetup, default_runner_factory
from torca.host.guards import Guard, GuardContext, GuardResult, default_guards, run_guards
from torca.model import JobPhase
from torca.plugins import RunnerProbe

__all__ = ["LocalPorts"]

log = logging.getLogger(__name__)


class LocalPorts:
    """Implements :class:`~torca.core.job.JobPorts` for a job run by hand.

    ``spec`` is the parsed JobSpec (None when it does not parse; the core declines it before
    asking for guards). ``guards`` replaces the default Release 1 guards; ``out`` receives the
    report (default: ``sys.stdout`` at the time of the report). ``reports``, ``declined`` and
    ``phases`` record what happened.
    """

    def __init__(
        self,
        host_cfg: HostConfig,
        *,
        spec: JobSpec | None,
        state_dir: Path,
        scratch: Path,
        guards: Sequence[Guard] | None = None,
        runner_factory: RunnerFactory | None = None,
        environ: Mapping[str, str] | None = None,
        out: TextIO | None = None,
    ) -> None:
        self._host = host_cfg
        self._spec = spec
        self._state_dir = state_dir
        self._scratch = scratch
        self._guards = guards
        self._runner_factory = runner_factory or default_runner_factory
        self._environ = os.environ if environ is None else environ
        self._out = out
        self._cancel = threading.Event()
        self.reports: list[JobResult] = []
        self.declined: str | None = None
        self.phases: list[JobPhase] = []

    def _probes(self) -> dict[str, Callable[[], RunnerProbe]]:
        spec = self._spec
        if spec is None:
            return {}
        setup = RunnerSetup(
            name=spec.runner.name,
            type=spec.runner.type,
            state_dir=self._state_dir,
            environ=self._environ,
            pass_env=(*self._host.pass_env, SLOT_ENV, JOB_ID_ENV),
        )
        factory = self._runner_factory
        return {spec.runner.name: lambda: factory(setup).probe()}

    def guards(self) -> list[GuardResult]:
        guards = (
            list(self._guards)
            if self._guards is not None
            else default_guards(self._state_dir, self._probes())
        )
        ctx = GuardContext(
            host=self._host, scratch_path=self._scratch, running_jobs=0, job=self._spec
        )
        return run_guards(ctx, guards)

    def decline(self, reason: str) -> None:
        self.declined = reason
        print(f"declined: {reason}", file=sys.stderr, flush=True)

    def report(self, result: JobResult) -> None:
        self.reports.append(result)
        out = self._out or sys.stdout
        print(json.dumps(result.model_dump(mode="json", by_alias=True), indent=2), file=out)
        out.flush()

    def set_phase(self, phase: JobPhase) -> None:
        self.phases.append(phase)
        log.info("phase %s", phase.value)

    def fence(self) -> bool:
        return True

    def cancel(self) -> None:
        """Ask the running job to stop."""
        self._cancel.set()

    def cancel_requested(self) -> bool:
        return self._cancel.is_set()
