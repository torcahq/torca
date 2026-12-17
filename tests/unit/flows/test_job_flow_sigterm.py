"""The job flow's SIGTERM path: only torca's own cancel reads as ``cancelled`` (V16).

A restarted Watchkeeper SIGTERMs the process group its dead predecessor's worker left; the flow
run gets a ``TerminationSignal`` with no cancel asked for. That run was lost (``infra_failure``),
so the ticket is requeued instead of cancelled.
"""

from __future__ import annotations

import signal
from pathlib import Path
from typing import Any

import pytest
from prefect.exceptions import TerminationSignal

from torca import paths, prefect_io
from torca.config.schema import HostConfig
from torca.flows import job as job_flow
from torca.prefect_io import StateInfo, StateType

RUN_ID = "00000000-0000-0000-0000-000000000001"
FOREIGN = StateInfo(StateType.CANCELLING, "Cancelling", "Flow run was cancelled.")
TORCA = StateInfo(
    StateType.CANCELLING, "Cancelling", prefect_io.torca_cancel_message("cancelled by torca")
)
RUNNING = StateInfo(StateType.RUNNING, "Running")


class _IO:
    """Just enough of ``prefect_io`` for the ports: the run's state history."""

    def __init__(self, history: list[StateInfo]) -> None:
        self.history = history
        self.calls = 0

    def get_run_history(self, run_id: str) -> list[StateInfo]:
        assert run_id == RUN_ID
        self.calls += 1
        return self.history

    torca_cancel_requested = staticmethod(prefect_io.torca_cancel_requested)


def _ports(tmp_path: Path, io: Any) -> job_flow.PrefectJobPorts:
    return job_flow.PrefectJobPorts(
        HostConfig.model_validate({"name": "test-host", "limit": 1}),
        spec=None,
        state_dir=tmp_path / "state",
        scratch=tmp_path / "scratch",
        run_id=RUN_ID,
        io=io,
    )


def _asked_during_sigterm(ports: job_flow.PrefectJobPorts) -> bool:
    try:
        raise TerminationSignal(signal.SIGTERM)
    except TerminationSignal:
        return ports.cancel_requested()


def test_sigterm_without_torca_cancel_is_no_cancel(tmp_path: Path) -> None:
    io = _IO([RUNNING, FOREIGN])
    ports = _ports(tmp_path, io)
    assert not _asked_during_sigterm(ports)
    assert not ports.cancel.is_set()


def test_sigterm_after_torca_cancel_is_a_cancel(tmp_path: Path) -> None:
    io = _IO([RUNNING, TORCA, FOREIGN])
    ports = _ports(tmp_path, io)
    assert _asked_during_sigterm(ports)
    assert ports.cancel.is_set()
    assert ports.cancel_requested()  # remembered: no second API call
    assert io.calls == 1


def test_polling_outside_a_sigterm_never_calls_the_server(tmp_path: Path) -> None:
    io = _IO([RUNNING, TORCA])
    ports = _ports(tmp_path, io)
    assert not ports.cancel_requested()
    assert io.calls == 0


def test_unreadable_history_is_no_cancel(tmp_path: Path) -> None:
    class Down(_IO):
        def get_run_history(self, run_id: str) -> list[StateInfo]:
            raise prefect_io.PrefectUnavailable("down")

    assert not _asked_during_sigterm(_ports(tmp_path, Down([])))


@pytest.mark.parametrize(
    ("history", "state_type", "name"),
    [
        ([RUNNING, FOREIGN], StateType.CRASHED, "Crashed"),
        ([RUNNING], StateType.CRASHED, "Crashed"),
        ([RUNNING, TORCA], StateType.CANCELLED, "Cancelled"),
    ],
)
def test_flow_sigterm_outside_the_core(
    history: list[StateInfo],
    state_type: StateType,
    name: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SIGTERM the core did not handle: the flow returns Crashed unless torca cancelled."""
    io = _IO(history)

    def terminated(*args: Any, **kw: Any) -> None:
        raise TerminationSignal(signal.SIGTERM)

    monkeypatch.setattr(
        job_flow, "load_host_config", lambda: HostConfig.model_validate({"name": "test-host"})
    )
    monkeypatch.setattr(paths, "state_dir", lambda: tmp_path / "state")
    monkeypatch.setattr(job_flow, "scratch_path", lambda _cfg: tmp_path / "scratch")
    monkeypatch.setattr(job_flow, "_run_id", lambda: RUN_ID)
    monkeypatch.setattr(job_flow, "publisher_factory", lambda *_a: None)
    monkeypatch.setattr(job_flow, "run_job", terminated)
    monkeypatch.setattr(prefect_io, "add_tags_self", lambda _tags: None)
    monkeypatch.setattr(prefect_io, "get_run_history", io.get_run_history)

    state: Any = job_flow.job.fn({"job_key": "e2e/tickets/7/r1"})
    assert (state.type.value, state.name) == (state_type.value, name)
