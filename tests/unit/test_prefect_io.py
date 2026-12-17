"""Reading a job run's outcome from its Prefect states: torca's own cancel mark (V16)."""

from __future__ import annotations

from tests.unit.test_fake_prefect_io import make_spec
from torca import prefect_io
from torca.model import Outcome
from torca.prefect_io import StateInfo, StateType
from torca.testing.fake_prefect_io import FakePrefectIO


def _s(kind: StateType, name: str = "", message: str | None = None) -> StateInfo:
    return StateInfo(type=kind, name=name or kind.value.title(), message=message)


def test_crash_after_foreign_cancelling_is_infra_failure() -> None:
    """Prefect's engine sets its own Cancelling when a killed worker's flow run gets SIGTERM; the
    orphan sweep then sets Crashed. Nobody asked for a cancel: the run was lost."""
    history = (
        _s(StateType.RUNNING),
        _s(StateType.CANCELLING, message="Flow run was cancelled."),
        _s(StateType.CRASHED, message="orphan sweep"),
    )
    assert prefect_io.outcome_for_run(history[-1], history) is Outcome.INFRA_FAILURE


def test_crash_after_torca_cancel_is_cancelled() -> None:
    """V16: torca cancelled the run and its process exited quickly after SIGTERM (Crashed)."""
    marked = prefect_io.torca_cancel_message("cancelled by torca ticket cancel")
    history = (
        _s(StateType.RUNNING),
        _s(StateType.CANCELLING, message=marked),
        _s(StateType.CANCELLING, message="Flow run was cancelled."),
        _s(StateType.CRASHED),
    )
    assert prefect_io.outcome_for_run(history[-1], history) is Outcome.CANCELLED


def test_cancel_mark_is_added_once() -> None:
    once = prefect_io.torca_cancel_message("ticket 7 is cancelled: run cancelled")
    assert once.startswith(prefect_io.TORCA_CANCEL_MARK)
    assert prefect_io.torca_cancel_message(once) == once


def test_mark_only_counts_on_a_cancel_state() -> None:
    marked = prefect_io.torca_cancel_message("x")
    assert not prefect_io.torca_cancel_requested([_s(StateType.RUNNING, message=marked)])
    assert prefect_io.torca_cancel_requested([_s(StateType.CANCELLED, message=marked)])
    assert not prefect_io.torca_cancel_requested([_s(StateType.CANCELLING)])


def test_fake_cancel_run_marks_its_state() -> None:
    fake = FakePrefectIO()
    run = fake.submit_job(make_spec())
    fake.set_run_state(run.id, StateType.RUNNING)
    fake.cancel_run(run.id, "cancelled by torca ticket cancel")
    assert fake.torca_cancel_requested(fake.get_run_history(run.id))
