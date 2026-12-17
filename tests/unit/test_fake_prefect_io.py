"""The in-memory double of ``torca.prefect_io`` and the plain logic both share."""

from __future__ import annotations

import inspect
import json
import os
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca import prefect_io
from torca.contracts.hostreport import (
    GuardStatus,
    HostReport,
    SlotInfo,
    host_variable_name,
)
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.model import Outcome, Pause, PauseReason, PauseScope, job_key
from torca.prefect_io import StateInfo, StateType
from torca.testing.fake_prefect_io import FakePrefectIO

FIXTURES = Path(__file__).resolve().parents[1] / "contracts" / "v1"
NOW = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)

# Process set-up of the real module; the double has nothing to configure. ``apply`` and
# ``read_routes`` set up and read the pool itself, which the double does not model.
_MODULE_ONLY = {
    "apply",
    "read_routes",
    "configure",
    "reset",
    "isolated_env",
    "queue_for",
    "outcome_for_run",
    "report_key",
    "key_tag",
    "report_tag",
    "job_tags",
    "job_run_name",
    "report_tags",
    "check_variable",
}


def make_spec(item_id: str = "42", run: int = 1, prompt: str = "do it", **over: Any) -> JobSpec:
    data = json.loads((FIXTURES / "jobspec.json").read_text())
    data["item"]["id"] = item_id
    data["run"] = run
    data["job_key"] = job_key(data["installation"], data["item"]["tracker"], item_id, run)
    data["prompt"] = prompt
    data.update(over)
    return JobSpec.model_validate(data)


def make_result(spec: JobSpec, outcome: Outcome = Outcome.SUCCESS) -> JobResult:
    return JobResult(job_key=spec.job_key, outcome=outcome, host="host-a")


@pytest.fixture
def fake() -> FakePrefectIO:
    return FakePrefectIO(installation="a1b2", clock=lambda: NOW)


# ------------------------------------------------------------------------------------- parity


def _public_functions() -> dict[str, inspect.Signature]:
    return {
        name: inspect.signature(getattr(prefect_io, name))
        for name in prefect_io.__all__
        if inspect.isfunction(getattr(prefect_io, name)) and name not in _MODULE_ONLY
    }


def test_fake_has_every_public_function_with_the_same_signature() -> None:
    fake = FakePrefectIO()
    functions = _public_functions()
    assert {"submit_job", "update_pauses", "list_workers", "add_tags_self"} <= functions.keys()
    for name, sig in functions.items():
        method = getattr(fake, name, None)
        assert method is not None, f"FakePrefectIO lacks {name}"
        fake_sig = inspect.signature(method)
        shape = [(p.name, p.kind, p.default) for p in sig.parameters.values()]
        fake_shape = [(p.name, p.kind, p.default) for p in fake_sig.parameters.values()]
        assert fake_shape == shape, name
    # Shared pure helpers are the very same objects.
    assert fake.queue_for is prefect_io.queue_for
    assert fake.outcome_for_run is prefect_io.outcome_for_run


# -------------------------------------------------------------------------------- submit


def test_submit_job_idempotent(fake: FakePrefectIO) -> None:
    spec = make_spec()
    first = fake.submit_job(spec)
    again = fake.submit_job(make_spec(prompt="different parameters are ignored"))
    assert again.id == first.id
    assert again.parameters["spec"]["prompt"] == "do it"
    assert len(fake.runs) == 1

    # The key is used up whatever the state (V2): a finished run comes back too.
    for final in (StateType.COMPLETED, StateType.FAILED):
        spec_n = make_spec(item_id=f"final-{final.value}")
        run = fake.submit_job(spec_n)
        assert fake.set_run_state(run.id, final)
        assert fake.submit_job(spec_n).id == run.id


def test_submit_job_fields(fake: FakePrefectIO) -> None:
    spec = make_spec(item_id="7", run=2)
    later = NOW + timedelta(minutes=5)
    run = fake.submit_job(spec, scheduled_time=later)
    assert run.idempotency_key == spec.job_key
    assert run.work_queue_name == "default@claude" == prefect_io.queue_for("default", "claude")
    assert run.name == "web:7:r2"
    assert run.expected_start_time == later
    assert run.state is not None
    assert run.state.type is StateType.SCHEDULED
    assert {
        "torca",
        f"torca-key:{spec.job_key}",
        "torca-ticket:tickets/7",
        "torca-route:default",
        "torca-project:web",
        "torca-runner:claude",
    } <= set(run.tags)
    assert run.parameters["spec"]["schema"] == "torca.jobspec/1"


def test_report_key_is_separate_from_job_key(fake: FakePrefectIO) -> None:
    spec = make_spec()
    job = fake.submit_job(spec)
    report = fake.submit_report(make_result(spec))
    assert report.id != job.id
    assert report.idempotency_key == f"report:{spec.job_key}"
    # A replayed report is a no-op (V2).
    fake.set_run_state(report.id, StateType.COMPLETED)
    assert fake.submit_report(make_result(spec, Outcome.TASK_FAILED)).id == report.id
    # `torca-key:` finds only the job run.
    assert [r.id for r in fake.find_runs([f"torca-key:{spec.job_key}"])] == [job.id]
    assert [r.id for r in fake.find_runs([f"torca-report:{spec.job_key}"])] == [report.id]


def test_idempotency_keys_are_per_flow(fake: FakePrefectIO) -> None:
    fake.add_deployment("other/pool")
    spec = make_spec()
    job = fake.submit_job(spec)
    other = fake._create(  # same key on another flow is another run
        "other/pool",
        parameters={},
        idempotency_key=spec.job_key,
        name=None,
        tags=[],
        work_queue_name=None,
        scheduled_time=None,
    )
    assert other.id != job.id


def test_trigger_and_unknown_deployment(fake: FakePrefectIO) -> None:
    fake.add_deployment("intake/bridge")
    a = fake.trigger("intake/bridge")
    b = fake.trigger("intake/bridge")
    assert a.id != b.id
    with pytest.raises(prefect_io.PrefectError, match="does not exist"):
        fake.trigger("nope/nope")


# --------------------------------------------------------------------------- run states


def test_find_runs_by_tags_and_states(fake: FakePrefectIO) -> None:
    a = fake.submit_job(make_spec(item_id="1"))
    b = fake.submit_job(make_spec(item_id="2"))
    fake.set_run_state(b.id, StateType.RUNNING)
    assert {r.id for r in fake.find_runs(["torca"])} == {a.id, b.id}
    running = fake.find_runs(["torca"], [StateType.RUNNING, StateType.PENDING])
    assert [r.id for r in running] == [b.id]
    assert fake.find_runs(["torca-ticket:tickets/1", "torca-route:default"])[0].id == a.id
    assert fake.find_runs(["torca-ticket:tickets/9"]) == []


def test_set_run_state_and_history(fake: FakePrefectIO) -> None:
    run = fake.submit_job(make_spec())
    assert fake.set_run_state(run.id, StateType.RUNNING)
    crashed = prefect_io.TerminalState(StateType.CRASHED, "Crashed")
    assert fake.set_run_state(run.id, crashed, message="host lost")
    state = fake.get_run_state(run.id)
    assert state == StateInfo(StateType.CRASHED, "Crashed", "host lost", NOW)
    # A final run does not move without force.
    assert not fake.set_run_state(run.id, StateType.RUNNING)
    assert fake.set_run_state(run.id, StateType.RUNNING, force=True)
    kinds = [s.type for s in fake.get_run_history(run.id)]
    assert kinds == [StateType.SCHEDULED, StateType.RUNNING, StateType.CRASHED, StateType.RUNNING]
    with pytest.raises(prefect_io.RunNotFound):
        fake.get_run_state("00000000-0000-4000-8000-000000000000")


def test_flow_cannot_set_its_own_state(fake: FakePrefectIO) -> None:
    run = fake.submit_job(make_spec())
    with fake.inside_run(run.id), pytest.raises(ValueError, match="returning a state"):
        fake.set_run_state(run.id, StateType.CANCELLED)


def test_cancel_run(fake: FakePrefectIO) -> None:
    waiting = fake.submit_job(make_spec(item_id="1"))
    assert fake.cancel_run(waiting.id)
    assert fake.get_run_state(waiting.id).type is StateType.CANCELLED  # type: ignore[union-attr]

    running = fake.submit_job(make_spec(item_id="2"))
    fake.set_run_state(running.id, StateType.RUNNING)
    assert fake.cancel_run(running.id)
    assert fake.get_run_state(running.id).type is StateType.CANCELLING  # type: ignore[union-attr]
    assert fake.cancel_run(running.id)  # already cancelling

    pending = fake.submit_job(make_spec(item_id="4"))
    fake.set_run_state(pending.id, StateType.PENDING)
    assert fake.cancel_run(pending.id)
    assert fake.get_run_state(pending.id).type is StateType.CANCELLING  # type: ignore[union-attr]

    done = fake.submit_job(make_spec(item_id="3"))
    fake.set_run_state(done.id, StateType.COMPLETED)
    assert not fake.cancel_run(done.id)


def test_reschedule_self_is_unsupported(fake: FakePrefectIO) -> None:
    with pytest.raises(prefect_io.DeclineUnsupported, match="Declined"):
        fake.reschedule_self(20)
    with pytest.raises(prefect_io.DeclineUnsupported):
        prefect_io.reschedule_self(20)


def test_add_tags_self_sends_the_union(fake: FakePrefectIO) -> None:
    spec = make_spec()
    run = fake.submit_job(spec)
    with pytest.raises(RuntimeError, match="inside a flow run"):
        fake.add_tags_self(["torca-host:a"])
    with fake.inside_run(run.id):
        tags = fake.add_tags_self(["torca-host:host-a"])
    assert "torca-host:host-a" in tags
    assert f"torca-key:{spec.job_key}" in fake.get_run(run.id).tags
    assert fake.find_runs(["torca-host:host-a"])[0].id == run.id


def test_unavailable(fake: FakePrefectIO) -> None:
    fake.unavailable = True
    with pytest.raises(prefect_io.PrefectUnavailable):
        fake.submit_job(make_spec())
    with pytest.raises(prefect_io.PrefectUnavailable):
        fake.read_pauses()


# ------------------------------------------------------------------------------ outcomes


def _s(kind: StateType, name: str | None = None) -> StateInfo:
    return StateInfo(kind, name or kind.value.title())


def test_outcome_table_round_trips() -> None:
    table = prefect_io.OUTCOME_PREFECT_STATE
    assert set(table) == set(Outcome)
    for outcome, terminal in table.items():
        read = prefect_io.outcome_for_run(_s(terminal.type, terminal.name))
        if outcome is Outcome.AUTH_EXPIRED:
            assert read is Outcome.QUOTA_EXHAUSTED  # both are Cancelled/Deferred
        else:
            assert read is outcome


@pytest.mark.parametrize(
    ("state", "history", "expected"),
    [
        (_s(StateType.RUNNING), (), None),
        (_s(StateType.SCHEDULED), (), None),
        (None, (), None),
        (_s(StateType.COMPLETED), (), Outcome.SUCCESS),
        (_s(StateType.COMPLETED, "NoChanges"), (), Outcome.NO_CHANGES),
        (_s(StateType.FAILED, "TimedOut"), (), Outcome.TIMEOUT),
        (_s(StateType.FAILED, "Failed"), (), Outcome.TASK_FAILED),
        (_s(StateType.CANCELLED, "Declined"), (), Outcome.DECLINED),
        (_s(StateType.CANCELLED, "Cancelled"), (), Outcome.CANCELLED),
        (_s(StateType.CANCELLED, "Something"), (), Outcome.CANCELLED),
        (_s(StateType.CRASHED), (_s(StateType.RUNNING),), Outcome.INFRA_FAILURE),
        # V16: a run torca cancelled whose process exited quickly after SIGTERM is marked Crashed.
        (
            _s(StateType.CRASHED),
            (
                _s(StateType.RUNNING),
                StateInfo(
                    StateType.CANCELLING, "Cancelling", prefect_io.torca_cancel_message("by torca")
                ),
                _s(StateType.CRASHED),
            ),
            Outcome.CANCELLED,
        ),
        # A Cancelling torca did not set (a killed worker's SIGTERM) is a lost run.
        (
            _s(StateType.CRASHED),
            (_s(StateType.RUNNING), _s(StateType.CANCELLING), _s(StateType.CRASHED)),
            Outcome.INFRA_FAILURE,
        ),
    ],
)
def test_outcome_for_run(
    state: StateInfo | None, history: tuple[StateInfo, ...], expected: Outcome | None
) -> None:
    assert prefect_io.outcome_for_run(state, history) is expected


def test_outcome_from_fake_history(fake: FakePrefectIO) -> None:
    run = fake.submit_job(make_spec())
    fake.set_run_state(run.id, StateType.RUNNING)
    fake.cancel_run(run.id)
    fake.set_run_state(run.id, StateType.CRASHED)
    state = fake.get_run_state(run.id)
    assert prefect_io.outcome_for_run(state, fake.get_run_history(run.id)) is Outcome.CANCELLED


def test_fake_names_queues_like_prefect_io() -> None:
    assert FakePrefectIO.queue_for("gpu", "claude") == prefect_io.queue_for("gpu", "claude")
    assert FakePrefectIO.parse_queue("gpu@claude") == ("gpu", "claude")


# ----------------------------------------------------------------------------- variables


def test_variables(fake: FakePrefectIO) -> None:
    assert fake.read_variable("missing") is None
    fake.write_variable("torca_x-1", {"a": [1, 2]})
    assert fake.read_variable("torca_x-1") == {"a": [1, 2]}
    with pytest.raises(ValueError, match="may only hold"):
        fake.write_variable("Torca X", 1)
    limit = prefect_io.VARIABLE_MAX_BYTES
    fits = "x" * (limit - 2)  # the two quotes make it exactly the limit
    fake.write_variable("big", fits)
    with pytest.raises(prefect_io.VariableTooLarge):
        fake.write_variable("big", fits + "x")
    with pytest.raises(prefect_io.VariableTooLarge):
        prefect_io.check_variable("big", {"pad": "x" * 16 * 1024})


def test_pauses(fake: FakePrefectIO) -> None:
    assert fake.read_pauses() == PausesEnvelope(installation="a1b2")
    with pytest.raises(prefect_io.PauseStoreMissing):
        FakePrefectIO().read_pauses()

    def add(env: PausesEnvelope) -> PausesEnvelope:
        pause = Pause(
            scope=PauseScope.parse("runner:claude"),
            reason=PauseReason.QUOTA,
            since=NOW,
            set_by="report",
        )
        return env.model_copy(update={"pauses": [*env.pauses, pause]})

    new = fake.update_pauses(add)
    assert len(new.pauses) == 1
    assert fake.read_pauses() == new
    stored = fake.read_variable("torca_pauses")
    assert isinstance(stored, dict)
    assert stored["schema"] == "torca.pauses/1"


def test_update_pauses_threads(fake: FakePrefectIO) -> None:
    def add_one(i: int) -> None:
        def change(env: PausesEnvelope) -> PausesEnvelope:
            pause = Pause(
                scope=PauseScope.parse(f"project:p{i}"),
                reason=PauseReason.MANUAL,
                since=NOW,
                set_by="cli",
            )
            return env.model_copy(update={"pauses": [*env.pauses, pause]})

        fake.update_pauses(change)

    threads = [threading.Thread(target=add_one, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(fake.read_pauses().pauses) == 8


def _report(host: str, detail: str = "") -> HostReport:
    return HostReport(
        host=host,
        ts=NOW,
        accepting=True,
        slots=SlotInfo(limit=2, used=0),
        guards=[GuardStatus(name="disk_free", ok=True, detail=detail)],
    )


def test_host_reports(fake: FakePrefectIO) -> None:
    written = fake.publish_host_report(_report("Host A"))
    assert written.host == "Host A"
    assert host_variable_name("Host A") in fake.variables
    big = fake.publish_host_report(_report("host-b", detail="d" * 20_000))
    assert big.compact_size() <= prefect_io.VARIABLE_MAX_BYTES
    fake.write_variable("torca_host_broken", {"schema": "torca.hostreport/1"})
    fake.write_variable("other", {"host": "x"})
    reports = fake.read_host_reports()
    assert set(reports) == {"Host A", "host-b"}


def test_list_workers(fake: FakePrefectIO) -> None:
    with pytest.raises(prefect_io.PrefectError):
        fake.list_workers("torca")
    fake.set_worker("torca", "host-a", NOW)
    fake.set_worker("torca", "host-b", None, status="OFFLINE")
    workers = {w.name: w for w in fake.list_workers("torca")}
    assert workers["host-a"].last_heartbeat_time == NOW
    assert workers["host-b"].status == "OFFLINE"
    assert fake.delete_worker("torca", "host-b")
    assert not fake.delete_worker("torca", "host-b")
    assert [w.name for w in fake.list_workers("torca")] == ["host-a"]


# ------------------------------------------------------------------------------ isolation


def test_isolated_env_drops_inherited_prefect_settings(tmp_path: Path) -> None:
    parent = {
        "PATH": "/usr/bin",
        "PREFECT_API_URL": "http://127.0.0.1:1/api",
        "PREFECT_PROFILE": "user",
        "PREFECT_SERVER_API_PORT": "1",
        "PREFECT_API_KEY": "pnu_FAKE",
    }
    env = prefect_io.isolated_env("http://127.0.0.1:4999/api", tmp_path, parent)
    prefect_keys = {k for k in env if k.startswith("PREFECT_")}
    assert prefect_keys == {"PREFECT_API_URL", "PREFECT_HOME", "PREFECT_PROFILES_PATH"}
    assert env["PREFECT_API_URL"] == "http://127.0.0.1:4999/api"
    assert env["PREFECT_PROFILES_PATH"] == str(tmp_path / "profiles.toml")
    assert env[prefect_io.API_URL_VAR] == env["PREFECT_API_URL"]
    assert env[prefect_io.HOME_VAR] == str(tmp_path)
    assert env["PATH"] == "/usr/bin"


def test_not_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    prefect_io.reset()
    monkeypatch.delenv(prefect_io.API_URL_VAR, raising=False)
    monkeypatch.delenv(prefect_io.HOME_VAR, raising=False)
    with pytest.raises(prefect_io.PrefectNotConfigured):
        prefect_io.read_variable("x")


def test_flow_run_process_uses_its_environment_as_is(monkeypatch: pytest.MonkeyPatch) -> None:
    """A process started with ``isolated_env`` (a flow run) keeps the worker's runtime settings."""
    prefect_io.reset()
    monkeypatch.setenv(prefect_io.API_URL_VAR, "http://127.0.0.1:4999/api")
    monkeypatch.setenv(prefect_io.HOME_VAR, "/tmp/torca-prefect")  # noqa: S108
    monkeypatch.setenv("PREFECT__FLOW_RUN_ID", "00000000-0000-4000-8000-000000000001")
    try:
        target = prefect_io._target()
        assert target.api_url == "http://127.0.0.1:4999/api"
        assert os.environ["PREFECT__FLOW_RUN_ID"] == "00000000-0000-4000-8000-000000000001"
    finally:
        prefect_io.reset()


def test_prefect_unavailable_is_the_cli_error() -> None:
    """The CLI maps ``control.PrefectUnavailable`` to exit 3; prefect_io's error is one."""
    from torca import control, prefect_io
    from torca.cli.main import _EXIT_CODES, ExitCode

    error = prefect_io.PrefectUnavailable("down")
    assert isinstance(error, control.PrefectUnavailable)
    assert isinstance(error, prefect_io.PrefectError)
    code = next(code for kind, code in _EXIT_CODES.items() if isinstance(error, kind))
    assert code is ExitCode.PREFECT_UNAVAILABLE
