import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.contracts.hostreport import DiskInfo, HostReport, SlotInfo
from torca.contracts.jobresult import JobResult
from torca.contracts.parts import Usage
from torca.control import tickets
from torca.host.workspace import job_dir_name
from torca.model import ItemState, Outcome
from torca.plugins import ItemRef
from torca.prefect_io import LogLine, StateType, host_tag, key_tag
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""

KEY = "torca:inst:tickets:1:r1"
WHEN = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture(autouse=True)
def prefect(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO()
    monkeypatch.setattr(tickets, "connect", lambda *_: fake)
    return fake


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["jobs", *arguments])


def ok(*arguments: str) -> str:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result.stdout


def data(*arguments: str) -> Any:
    return json.loads(ok(*arguments, "--json"))


def start(store: Store, prefect: FakePrefectIO, project: str = "api") -> tuple[str, str]:
    """A claimed ticket with a running job run; returns the job key and the run id."""
    row, _ = store.add_ticket(project=project, title="t", created_by="test")
    tracker = TicketsTracker(store=store)
    item = tracker.get(ItemRef(tracker="tickets", id=str(row.id)))
    assert item is not None
    assert tracker.claim(item, f"claim-{row.id}", 1).ok
    key = f"torca:inst:tickets:{row.id}:r1"
    info = prefect._create(
        prefect.JOB_DEPLOYMENT,
        parameters={},
        idempotency_key=key,
        name=None,
        tags=[
            "torca",
            f"torca-project:{project}",
            f"torca-ticket:tickets/{row.id}",
            key_tag(key),
            "torca-runner:claude",
            "torca-route:default",
            host_tag("host-a"),
        ],
        work_queue_name="default",
        scheduled_time=None,
    )
    prefect.set_run_state(info.id, StateType.RUNNING)
    return key, info.id


def state_of(store: Store, ticket_id: int = 1) -> ItemState:
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    return ticket.state


def keys(*arguments: str) -> list[str]:
    return [job["job_key"] for job in data("list", *arguments)["jobs"]]


def test_list_filters(store: Store, prefect: FakePrefectIO) -> None:
    first, first_run = start(store, prefect)
    second, _ = start(store, prefect, "web")
    prefect.set_run_state(first_run, StateType.COMPLETED)

    assert keys() == [second, first]
    assert keys("--project", "web") == [second]
    assert keys("--state", "completed") == [first]
    assert keys("--state", "completed", "--state", "running") == [second, first]
    assert keys("--since", "2000-01-01") == [second, first]
    assert keys("--since", "2999-01-01T00:00:00Z") == []
    assert run("list", "--project", "nope").exit_code == 6
    assert run("list", "--state", "nope").exit_code == 2
    assert run("list", "--since", "soon").exit_code == 2

    job = data("list", "--project", "api")["jobs"][0]
    assert (job["ticket"], job["host"], job["state"]) == ("tickets/1", "host-a", "completed")
    assert job["started"] is not None
    assert job["duration_s"] >= 0
    assert job["run_url"] == f"http://127.0.0.1:4210/runs/flow-run/{first_run}"
    text = ok("list")
    assert first in text
    assert "host-a" in text


def test_list_leaves_out_other_installations_and_reports_truncation(
    store: Store, prefect: FakePrefectIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    key, _ = start(store, prefect)
    prefect._create(
        prefect.JOB_DEPLOYMENT,
        parameters={},
        idempotency_key="other",
        name=None,
        tags=["torca", "torca-project:api", key_tag("torca:other:tickets:1:r1")],
        work_queue_name="default",
        scheduled_time=WHEN,
    )
    assert keys() == [key]
    monkeypatch.setattr("torca.control.jobs.RUNS_PER_PROJECT", 1)
    result = run("list")
    assert "list incomplete" in result.stderr
    assert key in result.stdout  # the newest run is the one kept


def test_show_has_outcome(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    assert data("show", key)["outcome"] is None

    result = JobResult(
        job_key=key,
        outcome=Outcome.TASK_FAILED,
        detail="tests failed",
        host="host-a",
        branch="torca/1-t",
        usage=Usage(cost_usd=1.25),
    )
    prefect.submit_report(result)
    store.append_event(
        "job.finished",
        dedup_key=f"report:{key}",
        job_key=key,
        ticket_id=1,
        data={"decided": "task_failed", "cost_usd": 1.25, "branch": "torca/1-t"},
    )

    for ref in (key, run_id):
        view = data("show", ref)
        assert (view["job_key"], view["run_id"]) == (key, run_id)
        assert (view["outcome"], view["detail"]) == ("task_failed", "tests failed")
        assert (view["cost_usd"], view["branch"]) == (1.25, "torca/1-t")
    text = ok("show", key)
    for wanted in ("outcome: task_failed", "detail: tests failed", "cost: 1.25 USD"):
        assert wanted in text


def test_cancel_release_returns_ticket_ready(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    view = data("cancel", key, "--release")
    assert (view["state"], view["cancelled_runs"]) == ("ready", [run_id])
    assert state_of(store) is ItemState.READY
    assert prefect.runs[run_id].state.type is StateType.CANCELLING


def test_cancel_without_release(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    assert "ticket 1 is cancelled; cancelled 1 run(s)" in ok("cancel", key)
    assert state_of(store) is ItemState.CANCELLED
    assert prefect.runs[run_id].state.type is StateType.CANCELLING


def test_cancel_refuses_an_older_run(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    tracker = TicketsTracker(store=store)
    ref = ItemRef(tracker="tickets", id="1")
    tracker.release(ref, "claim-1", "ready", "again", "none")
    item = tracker.get(ref)
    assert item is not None
    assert tracker.claim(item, "claim-second", 2).ok

    result = run("cancel", key, "--release")
    assert result.exit_code == 1
    assert "not the newest run" in result.stderr
    assert state_of(store) is ItemState.CLAIMED
    assert prefect.runs[run_id].state.type is StateType.RUNNING


def test_cancel_refused_by_ticket_state(store: Store, prefect: FakePrefectIO) -> None:
    key, _ = start(store, prefect)
    tracker = TicketsTracker(store=store)
    ref = ItemRef(tracker="tickets", id="1")
    tracker.set_state(ref, ItemState.RUNNING)
    tracker.set_state(ref, ItemState.IN_REVIEW)
    tracker.set_state(ref, ItemState.DONE)
    assert run("cancel", key, "--release").exit_code == 1
    assert state_of(store) is ItemState.DONE


@pytest.mark.parametrize("command", ["show", "cancel", "logs"])
@pytest.mark.parametrize("ref", ["torca:inst:tickets:9:r1", "torca:other:tickets:1:r1", "nonsense"])
def test_unknown_job_exit_6(store: Store, prefect: FakePrefectIO, command: str, ref: str) -> None:
    start(store, prefect)
    result = run(command, ref)
    assert result.exit_code == 6, result.output
    assert "no job" in result.stderr


def test_unknown_run_id_exit_6() -> None:
    assert run("show", "00000000-0000-0000-0000-000000000000").exit_code == 6


def test_unreachable_prefect_exit_3(prefect: FakePrefectIO) -> None:
    prefect.unavailable = True
    assert run("list").exit_code == 3


def test_logs(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    prefect.logs[run_id] = [LogLine(WHEN, 20, "agent started")]
    assert data("logs", key)["host_log_path"] is None  # no host report yet

    prefect.publish_host_report(
        HostReport(
            host="host-a",
            ts=WHEN,
            accepting=True,
            slots=SlotInfo(limit=1, used=1),
            scratch=DiskInfo(path="/srv/scratch", free_gb=1, total_gb=2),
        )
    )
    path = f"/srv/scratch/jobs/{job_dir_name(key)}/logs"
    text = ok("logs", key)
    assert "INFO    agent started" in text
    assert f"host log path: {path}" in text

    prefect.submit_report(
        JobResult(job_key=key, outcome=Outcome.SUCCESS, host="host-a", log_path="/logs/reported")
    )
    assert data("logs", key)["host_log_path"] == "/logs/reported"


def test_json(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    listed = data("list")
    assert listed["truncated"] is False
    assert listed["jobs"][0]["run_id"] == run_id
    result = CliRunner().invoke(app, ["--json", "jobs", "list"])
    assert [j["run_id"] for j in json.loads(result.stdout)["jobs"]] == [run_id]
    assert data("show", key)["job_key"] == key
    assert data("logs", key)["lines"] == []
    assert data("cancel", key)["job_key"] == key


def test_logs_follow_a_finished_run_by_ticket_number(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    prefect.logs[run_id] = [LogLine(WHEN, 20, f"line {i}") for i in range(3)]
    prefect.set_run_state(run_id, StateType.COMPLETED)
    for argv in (["jobs", "logs", key, "--follow"], ["logs", "1", "--follow"]):
        result = CliRunner().invoke(app, argv)
        assert result.exit_code == 0, result.output
        assert [x.rsplit(" ", 1)[-1] for x in result.stdout.splitlines()] == ["0", "1", "2"]
    assert CliRunner().invoke(app, ["logs", "99", "--follow"]).exit_code == 6
    assert CliRunner().invoke(app, ["logs", "1", "--follow", "--json"]).exit_code != 0


def test_logs_of_a_ticket_number_without_follow(store: Store, prefect: FakePrefectIO) -> None:
    key, run_id = start(store, prefect)
    prefect.logs[run_id] = [LogLine(WHEN, 20, "agent started")]
    for argv in (["logs", "1"], ["jobs", "logs", "1"]):
        result = CliRunner().invoke(app, argv)
        assert result.exit_code == 0, result.output
        assert "INFO    agent started" in result.stdout
    shown = json.loads(CliRunner().invoke(app, ["logs", "1", "--json"]).stdout)
    assert shown["job_key"] == key
    assert shown["run_id"] == run_id
    assert CliRunner().invoke(app, ["logs", "99"]).exit_code == 6


def test_follow_logs_reads_once_more_after_the_run_is_final(
    store: Store, prefect: FakePrefectIO
) -> None:
    """The run's last records can arrive after its final state (Prefect batches the log)."""
    from torca.config.load import load_config
    from torca.control import jobs

    key, run_id = start(store, prefect)
    prefect.logs[run_id] = [LogLine(WHEN, 20, "first")]
    prefect.set_run_state(run_id, StateType.FAILED)
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        prefect.logs[run_id].append(LogLine(WHEN, 20, "the failed run's tail"))

    seen = [x.message for x in jobs.follow_logs(load_config(None), key, sleep=sleep)]
    assert seen == ["first", "the failed run's tail"]
    assert sleeps == [jobs.FOLLOW_GRACE_S]
    assert jobs.FOLLOW_GRACE_S >= 3  # Prefect's 2 s batch interval plus 1 s


def test_follow_logs_shows_new_lines_while_the_run_goes_on(
    store: Store, prefect: FakePrefectIO
) -> None:
    from torca.config.load import load_config
    from torca.control import jobs

    key, run_id = start(store, prefect)
    burst = [LogLine(WHEN, 20, f"[out {i:05d}]") for i in range(1200)]  # more than the overlap
    prefect.logs[run_id] = [LogLine(WHEN, 20, "first")]
    rounds = 0

    def sleep(_seconds: float) -> None:
        nonlocal rounds
        rounds += 1
        if rounds == 1:
            prefect.logs[run_id] += burst
        elif rounds == 2:
            prefect.logs[run_id].append(LogLine(WHEN, 20, "last"))
            prefect.set_run_state(run_id, StateType.COMPLETED)

    seen = [x.message for x in jobs.follow_logs(load_config(None), key, sleep=sleep)]
    assert seen[0] == "first"
    assert seen[-1] == "last"
    assert len(seen) == 1202
    assert sorted(seen[1:-1]) == sorted(x.message for x in burst)
