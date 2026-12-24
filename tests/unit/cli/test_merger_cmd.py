"""``torca merger``: every command's text and JSON, for no merger, one lane, a paused lane and a
red lane; ``pass --dry-run`` writes nothing; errors give the right exit codes."""

from __future__ import annotations

import fcntl
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn

import pytest
from typer.testing import CliRunner

from torca import merger_store
from torca.cli import merger as cli
from torca.cli.main import ExitCode, app
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.control import ControlError, pauses
from torca.control import merger as control
from torca.core.reconcile import ReconcileDeps
from torca.core.report import FINISHED_EVENT
from torca.core.steps import merger as merger_step
from torca.forges import PullCommits, PullFilesReader
from torca.merger_model import EntryKind, EntryState, LaneState, MergerEventType, RunKind, RunState
from torca.merger_store import Entry, Lane, MergerEvent, Run
from torca.model import ItemState
from torca.plugins import PublishRequest
from torca.store import DB_NAME, Store
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker, tracker_name

REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="develop")
SHA = "3f9c2e1" + "0" * 33
GREEN = "1a2b3c4" + "0" * 33
WRITES = ("merge_at", "retarget", "delete_branch", "merge")

BASE = """\
[bridge]
installation = "inst01"
data_dir = "{data}"

[publishers.github]
type = "github"

[projects.app]
repo = "https://github.com/example-org/app.git"
publisher = "github"
base_branch = "develop"
verify = {{ commands = ["make test"] }}
"""
ON = "\n[projects.app.merger]\nenabled = true\n"


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def prefect(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: fake)
    return fake


def write_config(folder: Path, data: Path, *, on: bool = True) -> None:
    text = BASE.format(data=data) + (ON if on else "")
    (folder / "torca.toml").write_text(text, encoding="utf-8")


@pytest.fixture
def store(config_folder: Path, data: Path) -> Store:
    write_config(config_folder, data)
    return Store(data / DB_NAME)


def now() -> datetime:
    return datetime.now(UTC)


def lane(store: Store, *states: LaneState) -> Lane:
    row = merger_store.save_lane(
        store,
        Lane(project="app", state=LaneState.GREEN, head_sha=SHA, green_sha=GREEN),
        MergerEvent(MergerEventType.HEAD, "seed", subject="lane"),
    ).row
    for i, state in enumerate(states):
        changed = Lane(**{**_fields(row), "state": state})
        row = merger_store.save_lane(
            store, changed, MergerEvent(MergerEventType.HEAD, f"seed{i}", subject="lane")
        ).row
    return row


def _fields(row: Any) -> dict[str, Any]:
    return {name: getattr(row, name) for name in row.__slots__}


def entry(store: Store, number: int, *, reason: str = "checks pending") -> Entry:
    return merger_store.save_entry(
        store,
        Entry(
            project="app",
            pr_number=number,
            pr_url=f"https://github.com/example-org/app/pull/{number}",
            title=f"Fix {number}",
            author="someone",
            kind=EntryKind.WORK,
            head_branch=f"torca/{number}-fix/r1",
            head_sha=SHA,
            base="develop",
            state=EntryState.WAITING,
            first_seen_at=now() - timedelta(minutes=5),
            reason=reason,
            ticket_id=number,
        ),
        MergerEvent(MergerEventType.SEEN, "seed"),
    ).row


def invoke(*args: str) -> Any:
    return CliRunner().invoke(app, ["merger", *args])


def as_json(*args: str) -> Any:
    result = invoke(*args, "--json")
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


# ------------------------------------------------------------------------------ no merger


def test_no_merger(config_folder: Path, data: Path) -> None:
    write_config(config_folder, data, on=False)
    assert invoke("status").stdout == "merger: no project has it on\n"
    assert as_json("status") == {"lanes": []}
    assert invoke("list").stdout == "no pull requests\n"
    assert as_json("list") == {"entries": []}
    assert invoke("runs").stdout == "no test runs\n"
    assert as_json("runs") == {"runs": []}
    assert invoke("pass").stdout == "merger: no project has it on\n"
    assert as_json("pass", "--dry-run")["projects"] == []
    assert invoke("pause").stdout == "paused: nothing\n"
    assert as_json("resume") == {"lanes": []}
    # No lane was written.
    assert merger_store.lanes(Store(data / DB_NAME)) == []


def test_status_of_torca_is_the_same_without_the_merger(
    config_folder: Path, data: Path, prefect: FakePrefectIO
) -> None:
    write_config(config_folder, data, on=False)
    result = CliRunner().invoke(app, ["status", "--json"])
    assert result.exit_code == 0, result.output
    assert "merger" not in json.loads(result.stdout)
    text = CliRunner().invoke(app, ["status"]).stdout
    assert "Merger:" not in text
    assert not (data / DB_NAME).exists()


# --------------------------------------------------------------------------------- one lane


def test_one_lane(store: Store, prefect: FakePrefectIO) -> None:
    lane(store)
    entry(store, 7)
    entry(store, 8, reason="no test proof for this head")

    text = invoke("status").stdout
    assert text.startswith("merger app: green · 2 waiting · head 3f9c2e1, green 1a2b3c4\n")
    assert "median wait ready → merged - (24 h, 0 PRs)" in text
    assert "test runs 0 (24 h, 0 failed, 0 flaky)" in text
    (view,) = as_json("status", "app")["lanes"]
    assert (view["state"], view["paused"], view["counts"]) == ("green", False, {"waiting": 2})

    text = invoke("list").stdout
    assert "app#7" in text
    assert "its checks on GitHub are still running" in text
    assert "its latest commit has no passed test run yet" in text
    entries = as_json("list", "--state", "waiting")["entries"]
    assert [(e["pr_number"], e["label"]) for e in entries] == [
        (7, "waiting · checks pending"),
        (8, "waiting · no test proof for this head"),
    ]
    assert as_json("list", "--state", "merged") == {"entries": []}

    shown = as_json("show", "app#7")
    assert shown["why"] == "its checks on GitHub are still running"
    assert [h["what"] for h in shown["history"]] == ["seen"]
    url = as_json("show", "https://github.com/example-org/app/pull/8")
    assert url["pr_number"] == 8
    assert "history:" in invoke("show", "app#8").stdout

    status = CliRunner().invoke(app, ["status"])
    assert "Merger:\n  merger app: green · 2 waiting" in status.stdout
    assert json.loads(CliRunner().invoke(app, ["status", "--json"]).stdout)["merger"][0].startswith(
        "merger app: green"
    )


def test_hold_and_release(store: Store) -> None:
    lane(store)
    entry(store, 7)
    assert invoke("hold", "app#7").stdout == "app#7: held · held by a person\n"
    assert as_json("show", "app#7")["state"] == "held"
    assert as_json("release", "app#7")["state"] == "waiting"


def test_runs_and_run(store: Store) -> None:
    lane(store)
    saved = merger_store.save_run(
        store,
        Run(
            project="app",
            kind=RunKind.HEAD,
            sha=SHA,
            state=RunState.QUEUED,
            queued_at=now(),
            job_key="merger-app-head",
        ),
        MergerEvent(MergerEventType.RUN_QUEUED, "seed"),
    ).row
    failed = Run(
        **{
            **_fields(saved),
            "state": RunState.FAILED,
            "failing": ("tests/test_a.py::test_one",),
            "output_tail": "1 failed\n",
            "finished_at": now(),
        }
    )
    merger_store.save_run(store, failed, MergerEvent(MergerEventType.RUN_FINISHED, "seed"))
    (run,) = as_json("runs", "app")["runs"]
    assert (run["kind"], run["state"]) == ("head", "failed")
    text = invoke("run", str(saved.id)).stdout
    assert "tests/test_a.py::test_one" in text
    assert "1 failed" in text
    assert as_json("run", str(saved.id))["failing"] == ["tests/test_a.py::test_one"]
    assert "test runs 1 (24 h, 1 failed, 0 flaky)" in invoke("status").stdout


# ------------------------------------------------------------------------------ paused, red


def test_paused_lane(store: Store) -> None:
    lane(store)
    entry(store, 7)
    result = invoke("pause", "app", "--reason", "release freeze")
    assert result.stdout == "paused: app\n"
    (view,) = as_json("status")["lanes"]
    assert (view["paused"], view["paused_by"], view["pause_reason"]) == (
        True,
        "person",
        "release freeze",
    )
    text = invoke("status").stdout
    assert "merger app: green · paused by person" in text
    assert "release freeze" in text
    (shown,) = as_json("list")["entries"]
    assert shown["label"] == "waiting · paused"
    assert shown["why"] == "the merger of this project is paused: release freeze"
    assert invoke("resume").stdout == "resumed: app\n"
    assert as_json("status")["lanes"][0]["paused"] is False


def test_red_lane(store: Store) -> None:
    lane(store, LaneState.UNTESTED, LaneState.TESTING, LaneState.RED)
    entry(store, 7, reason="base is red")
    text = invoke("status").stdout
    assert text.startswith("merger app: red · 1 waiting")
    assert "red " in text
    assert "(24 h, 1 red period)" in text
    (shown,) = as_json("list")["entries"]
    assert shown["why"] == "the base branch fails its tests: merges wait until it passes again"


def test_test_now_queues_a_head_run(store: Store) -> None:
    lane(store)
    view = as_json("test", "app")
    assert (view["kind"], view["state"], view["sha"]) == ("head", "queued", SHA)
    assert as_json("status")["lanes"][0]["state"] == "testing"


# ----------------------------------------------------------------------------------- errors


@pytest.mark.parametrize(
    "args",
    [
        ("status", "nope"),
        ("list", "nope"),
        ("runs", "nope"),
        ("pause", "nope"),
        ("resume", "nope"),
        ("test", "nope"),
        ("show", "nope#1"),
        ("show", "app#99"),
        ("show", "https://github.com/example-org/app/pull/99"),
        ("hold", "app#99"),
        ("release", "app#99"),
        ("run", "99"),
    ],
)
def test_not_found(store: Store, args: tuple[str, ...]) -> None:
    result = invoke(*args)
    assert result.exit_code == ExitCode.NOT_FOUND, result.output
    assert result.stderr.startswith("error: ")


@pytest.mark.parametrize("ref", ["app", "app#x", "#3", "https://github.com/example-org/app"])
def test_a_bad_pull_request_is_a_usage_error(store: Store, ref: str) -> None:
    assert invoke("show", ref).exit_code == ExitCode.USAGE


def test_a_refusal_is_exit_1(store: Store) -> None:
    lane(store)
    entry(store, 7)
    merger_store.save_entry(
        store,
        Entry(**{**_fields(merger_store.entry_by_pr(store, "app", 7)), "state": EntryState.READY}),
        MergerEvent(MergerEventType.READY, "seed"),
    )
    held = merger_store.entry_by_pr(store, "app", 7)
    assert held is not None
    merging = Entry(**{**_fields(held), "state": EntryState.MERGING})
    merger_store.save_entry(store, merging, MergerEvent(MergerEventType.MERGING, "seed"))
    result = invoke("hold", "app#7")
    assert result.exit_code == 1
    assert "cannot be held" in result.stderr


# ------------------------------------------------------------------------------------- pass


class Forge(FakeForge):
    """A publisher that can merge, as the real ones: only then does a dry run wrap it."""

    def publish(self, req: PublishRequest) -> NoReturn:
        raise AssertionError("the merger never publishes")


def setup_pass(store: Store, monkeypatch: pytest.MonkeyPatch) -> Forge:
    forge = Forge()
    forge.seed_branch(REPO, "develop")
    branch = "torca/7-fix/r1"
    forge.seed_branch(REPO, branch)
    url = forge.open_pull_request(
        PublishRequest(repo=REPO, branch=branch, base="develop", title="Fix 7")
    )
    ticket, _ = store.add_ticket(project="app", title="Fix 7", created_by="cli:t")
    with store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
            (ItemState.IN_REVIEW.value, branch, url, ticket.id),
        )
    store.append_event(
        FINISHED_EVENT,
        job_key=f"job-{ticket.id}:r1",
        ticket_id=ticket.id,
        data={
            "branch": branch,
            "commit": forge.head_of(REPO, branch),
            "verify_ran": True,
            "verify_passed": True,
            "host": "host-a",
        },
    )
    prefect = FakePrefectIO(installation="inst01")

    def deps(config: TorcaConfig, opened: Store) -> ReconcileDeps:
        return ReconcileDeps(
            config=config,
            tracker=TicketsTracker(tracker_name(config), store=opened),
            store=opened,
            prefect=prefect,
            publisher=lambda _name: forge,
            installation="inst01",
        )

    monkeypatch.setattr(cli, "deps_factory", deps)
    return forge


def _writes(forge: Forge) -> list[str]:
    return [n for n in forge.names() if n in WRITES]


def test_dry_run_writes_nothing(store: Store, data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    forge = setup_pass(store, monkeypatch)
    before = (data / DB_NAME).read_bytes()
    events = len(store.list_events())

    view = as_json("pass", "--dry-run")
    assert view["dry_run"] is True
    assert "app #1: ready (would merge)" in view["actions"], view
    assert any("would merge" in a for a in view["actions"]), view
    text = invoke("pass", "--dry-run").stdout
    assert text.startswith("dry run: nothing was written (app)\n")

    assert _writes(forge) == []
    assert len(store.list_events()) == events
    assert merger_store.lanes(store) == []
    assert (data / DB_NAME).read_bytes() == before


@pytest.mark.parametrize(
    ("file", "said"),
    [
        ("src/app.py", "app #1: ready (would merge)"),
        ("db/schema/users.sql", "app #1: waiting: changes held paths"),
    ],
)
def test_dry_run_reads_the_changed_files(
    store: Store, config_folder: Path, monkeypatch: pytest.MonkeyPatch, file: str, said: str
) -> None:
    path = config_folder / "torca.toml"
    text = path.read_text(encoding="utf-8")
    path.write_text(
        text.replace("enabled = true", 'enabled = true\nhold_paths = ["db/**"]'), encoding="utf-8"
    )
    forge = setup_pass(store, monkeypatch)
    forge.files[1] = [file]
    view = as_json("pass", "--dry-run")
    assert said in view["actions"], view
    assert "changed files not known" not in str(view)
    assert _writes(forge) == []


def test_dry_run_reads_the_commit_authors(
    store: Store, config_folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def pull_commits(self: Forge, repo: RepoRef, pr_url: str) -> PullCommits:
        pr = self._by_url(pr_url)
        mails = ("a@example.org", "a@example.org")
        return PullCommits(head_sha=self.head_of(repo, pr.head), base=pr.base, emails=mails)

    with (config_folder / "torca.toml").open("a", encoding="utf-8") as config:
        config.write('\n[projects.app.git]\nallowed_emails = ["*@example.org"]\n')
    setup_pass(store, monkeypatch)
    assert "commit authors not known" in str(as_json("pass", "--dry-run")["actions"])
    monkeypatch.setattr(Forge, "pull_commits", pull_commits, raising=False)
    view = as_json("pass", "--dry-run")
    assert "app #1: ready (would merge)" in view["actions"], view


def test_the_dry_run_wrapper_has_the_optional_read_only_when_the_forge_has_it() -> None:
    class Older(Forge):
        pull_files = None  # type: ignore[assignment]

    wrap = control._read_only
    new, old = wrap(lambda _name: Forge())("x"), wrap(lambda _name: Older())("x")
    assert isinstance(new, control._ReadOnly)
    assert isinstance(old, control._ReadOnly)
    with pytest.raises(ControlError, match="does not merge"):
        new.merge_at()
    assert isinstance(new, PullFilesReader)
    assert not isinstance(old, PullFilesReader)


def test_pass_merges_and_pause_stops_the_next_pass(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    forge = setup_pass(store, monkeypatch)
    assert invoke("pause", "app").exit_code == 0
    view = as_json("pass")
    assert view["dry_run"] is False
    assert _writes(forge) == []
    (seen,) = as_json("list")["entries"]
    assert seen["label"] == "waiting · paused"

    assert invoke("resume", "app").exit_code == 0
    view = as_json("pass")
    assert "merge_at" in _writes(forge)
    assert any("merged" in a for a in view["actions"]), view


def test_pass_is_refused_while_another_runs(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    forge = setup_pass(store, monkeypatch)
    with (store.path.parent / merger_step.LOCK_NAME).open("w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)  # as the reconcile pass of the Bridge holds it
        result = invoke("pass")
        assert result.exit_code == 1
        assert "another merger pass is running" in result.output
        assert _writes(forge) == []
        assert merger_store.lanes(store) == []
        assert as_json("pass", "--dry-run")["skipped"] == []
    assert invoke("pass").exit_code == 0
    assert "merge_at" in _writes(forge)


def test_run_output_is_safe_for_a_terminal(store: Store) -> None:
    lane(store)
    run = Run(
        project="app",
        kind=RunKind.HEAD,
        sha=SHA,
        state=RunState.QUEUED,
        queued_at=now(),
        job_key="merger-app-head",
    )
    saved = merger_store.save_run(store, run, MergerEvent(MergerEventType.RUN_QUEUED, "seed")).row
    output = "\x1b[31mFAIL\x1b[0m one\r\n    \x1b]0;title\x07two\n"
    done = {"state": RunState.FAILED, "output_tail": output, "finished_at": now()}
    failed = Run(**{**_fields(saved), **done})
    merger_store.save_run(store, failed, MergerEvent(MergerEventType.RUN_FINISHED, "seed"))
    assert as_json("run", str(saved.id))["output_tail"] == "FAIL one\n    ]0;titletwo\n"
    text = invoke("run", str(saved.id)).stdout
    assert "\x1b" not in text
    assert "    FAIL one\n" in text


def test_views_read_only_what_they_show(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tables keep every entry and run: no view may read a whole one."""
    lane(store)
    entry(store, 7)
    real_entries, real_runs = merger_store.entries, merger_store.runs

    def entries(store: Store, project: str, states: Any = None) -> Any:
        assert states, "every entry is read"
        return real_entries(store, project, states)

    def runs(store: Store, project: str, states: Any = None) -> Any:
        assert states, "every run is read"
        return real_runs(store, project, states)

    monkeypatch.setattr(merger_store, "entries", entries)
    monkeypatch.setattr(merger_store, "runs", runs)
    for command in ("status", "list", "runs"):
        assert invoke(command).exit_code == 0
