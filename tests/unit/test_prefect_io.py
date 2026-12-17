"""Reading a job run's outcome from its Prefect states: torca's own cancel mark (V16); a 401."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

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


def _answering(status: int) -> Any:
    import httpx

    def fn(client: Any) -> None:
        request = httpx.Request("GET", "http://gateway/api/variables/name/x")
        response = httpx.Response(status, request=request)
        raise httpx.HTTPStatusError("refused", request=request, response=response)

    return fn


def test_a_401_is_auth_refused_and_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A revoked host token gets one call and :class:`PrefectAuthRefused`, not a retry loop."""
    calls: list[float] = []

    @contextlib.contextmanager
    def client(target: Any, *, timeout_s: float) -> Iterator[None]:
        calls.append(timeout_s)
        yield None

    monkeypatch.setattr(prefect_io, "_client", client)
    prefect_io.configure("http://gateway/api", tmp_path / "prefect")
    try:
        with pytest.raises(prefect_io.PrefectAuthRefused, match="answered 401"):
            prefect_io._call("read_variable x", _answering(401))
        assert len(calls) == 1
        with pytest.raises(prefect_io.PrefectError) as other:
            prefect_io._call("read_variable x", _answering(403))
        assert not isinstance(other.value, prefect_io.PrefectAuthRefused)
    finally:
        prefect_io.reset()
