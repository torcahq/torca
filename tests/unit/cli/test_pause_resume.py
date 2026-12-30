"""``torca pause`` and ``torca resume`` against the Prefect double."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import ClassVar

import pytest
from pydantic import Field
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca import model, prefect_io, queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.base import Contract
from torca.contracts.pauses import PausesEnvelope
from torca.control import pauses as control
from torca.model import Pause, PauseReason, PauseScope
from torca.store import Store

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/acme/web.git"
publisher = "github"
"""

SCOPES = ["all", "repo:api", "repo:web", "host:host-a", "runner:claude"]


@pytest.fixture
def fake(config_folder: Path, monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    (config_folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    prefect = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(control, "connect", lambda _config: prefect)
    return prefect


def _run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def _held(prefect: FakePrefectIO) -> dict[str, Pause]:
    return {str(p.scope): p for p in prefect.read_pauses().pauses}


def _store(prefect: FakePrefectIO, *pauses: Pause) -> None:
    prefect.update_pauses(lambda _: PausesEnvelope(installation="inst01", pauses=list(pauses)))


@pytest.mark.parametrize("scope", SCOPES)
def test_pause_and_resume_scopes(fake: FakePrefectIO, scope: str) -> None:
    for each in SCOPES:
        assert _run("pause", each).exit_code == 0
    assert list(_held(fake)) == SCOPES

    result = _run("resume", scope)

    assert result.exit_code == 0, result.output
    assert f"resumed: {scope} until resumed" in result.stdout
    assert list(_held(fake)) == [s for s in SCOPES if s != scope]


@pytest.mark.parametrize("arguments", [[], ["--all"]])
def test_resume_everything(fake: FakePrefectIO, arguments: list[str]) -> None:
    for each in SCOPES:
        _run("pause", each)
    assert _run("resume", *arguments).exit_code == 0
    assert _held(fake) == {}
    assert "there were no pauses" in _run("resume", *arguments).stdout


def test_pause_is_manual_and_never_auto_resumes(fake: FakePrefectIO) -> None:
    before = datetime.now(UTC)
    result = _run("pause", "repo:api", "--for", "2h", "--reason", "release freeze")
    assert result.exit_code == 0, result.output
    pause = _held(fake)["repo:api"]
    assert pause.reason is PauseReason.MANUAL
    assert pause.auto_resume is False
    assert pause.set_by.startswith("cli:")
    assert "@" in pause.set_by
    assert pause.note == "release freeze"
    assert pause.until is not None
    assert timedelta(hours=2) <= pause.until - before <= timedelta(hours=2, minutes=1)


def test_pause_defaults_to_all(fake: FakePrefectIO) -> None:
    assert _run("pause").exit_code == 0
    assert _held(fake)["all"].until is None


def test_pause_keeps_a_longer_quota_pause_but_stops_its_auto_resume(fake: FakePrefectIO) -> None:
    now = datetime.now(UTC)
    until = now + timedelta(hours=5)
    _store(
        fake,
        Pause(
            scope=PauseScope.parse("runner:claude"),
            reason=PauseReason.QUOTA,
            since=now,
            until=until,
            set_by="report",
            auto_resume=True,
        ),
    )
    assert _run("pause", "runner:claude", "--for", "1h").exit_code == 0
    pause = _held(fake)["runner:claude"]
    assert (pause.until, pause.auto_resume) == (until, False)


def test_pause_replaces_one_that_ran_out(fake: FakePrefectIO) -> None:
    old = datetime.now(UTC) - timedelta(days=2)
    _store(
        fake,
        Pause(
            scope=PauseScope.parse("all"),
            reason=PauseReason.MANUAL,
            since=old,
            until=old + timedelta(hours=1),
            set_by="cli:someone@elsewhere",
        ),
    )
    assert _run("pause", "all", "--for", "1h").exit_code == 0
    assert _held(fake)["all"].since > old


def test_json_output(fake: FakePrefectIO) -> None:
    paused = json.loads(_run("pause", "host:host-a", "--json").stdout)
    assert paused["pause"]["scope"] == "host:host-a"
    resumed = json.loads(_run("--json", "resume", "host:host-a").stdout)
    assert [p["scope"] for p in resumed["removed"]] == ["host:host-a"]
    assert resumed["remaining"] == []


def test_unknown_host_is_paused_with_a_warning(fake: FakePrefectIO) -> None:
    result = _run("pause", "host:nowhere")
    assert result.exit_code == 0
    assert "no host report" in result.stderr
    assert "host:nowhere" in _held(fake)


@pytest.mark.parametrize(
    ("arguments", "code"),
    [
        (["pause", "queue:x"], 6),  # no such ticket queue
        (["pause", "repo:nope"], 6),
        (["pause", "runner:nope"], 6),
        (["pause", "--for", "soon"], 2),
        (["pause", "--for", "0s"], 2),
        (["pause", "--reason", "x" * 201], 2),
        (["resume", "repo:api"], 6),
        (["resume", "all", "--all"], 2),
    ],
)
def test_refusals_change_nothing(fake: FakePrefectIO, arguments: list[str], code: int) -> None:
    result = _run(*arguments)
    assert result.exit_code == code, result.output
    assert _held(fake) == {}


def test_reason_is_redacted(fake: FakePrefectIO) -> None:
    token = "ghp_" + "FAKE" * 9
    result = _run("pause", "--reason", f"leaked {token}")
    assert token not in result.output
    assert token not in _held(fake)["all"].note


def test_prefect_unavailable_exits_3(fake: FakePrefectIO) -> None:
    fake.unavailable = True
    assert _run("pause").exit_code == 3
    assert _run("resume").exit_code == 3


def test_full_pauses_variable_exits_1(fake: FakePrefectIO) -> None:
    codes = [_run("pause", f"host:host-{n}", "--reason", "x" * 200).exit_code for n in range(20)]
    assert codes[0] == 0
    assert codes[-1] == 1


def test_connect_uses_the_bridge_settings(
    config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    (config_folder / "torca.toml").write_text(
        f'[bridge]\nstate_dir = "{tmp_path / "state"}"\n', encoding="utf-8"
    )
    calls: list[tuple[object, ...]] = []
    monkeypatch.setattr(
        prefect_io, "configure", lambda *args, **kwargs: calls.append((*args, kwargs))
    )
    assert control.connect(load_config()) is prefect_io
    url, home, options = calls[0]
    assert url == "http://127.0.0.1:4210/api"
    assert home == tmp_path / "data" / "prefect-client"  # the Bridge's: torca.bridge.prefect_home
    assert isinstance(options, dict)
    assert options["state_dir"] == tmp_path / "state"
    assert options["installation"]


# ---------------------------------------------------------------------------- queue pauses


@pytest.fixture(autouse=True)
def _own_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The Bridge store of these tests is their own, never the machine's."""
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


def _queues() -> tuple[Store, str]:
    """The Bridge's queues of the config; the id of the default queue."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    queue_store.ensure_route_queues(store, config)
    return store, queue_store.find_queue(store, "default")[0].id


def test_queue_pause_is_stored_with_the_id_and_survives_a_rename(fake: FakePrefectIO) -> None:
    store, queue_id = _queues()
    result = _run("pause", "queue:default", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["pause"]["scope"] == "queue:default"
    assert set(_held(fake)) == {f"queue:{queue_id}"}

    queue_store.rename_queue(store, "default", "main", actor="test")
    shown = control.resume(None, None)  # resume everything, see the name it shows
    assert [v.scope for v in shown.removed] == ["queue:main"]

    assert _run("pause", f"queue:{queue_id}").exit_code == 0
    assert set(_held(fake)) == {f"queue:{queue_id}"}
    # The old name still works for 30 days, and so does the new one.
    assert _run("resume", "queue:main").exit_code == 0
    assert _held(fake) == {}


def test_queue_pause_of_an_unknown_queue_is_refused(fake: FakePrefectIO) -> None:
    _queues()
    result = _run("pause", "queue:nightly")
    assert result.exit_code == 6
    assert _held(fake) == {}


def test_queue_pauses_are_kept_apart_for_older_workers(
    fake: FakePrefectIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker that does not know ``queue:`` reads the envelope without failing and keeps
    every other pause (unknown fields are ignored, SPEC §4 rule 2)."""
    _, queue_id = _queues()
    assert _run("pause", "queue:default").exit_code == 0
    assert _run("pause", "host:host-a").exit_code == 0
    wire = json.loads(fake.read_pauses().to_json())
    assert [p["scope"] for p in wire["pauses"]] == ["host:host-a"]
    assert [p["scope"] for p in wire["queue_pauses"]] == [f"queue:{queue_id}"]

    # A parser of the five kinds before queues, as in an older worker.
    old_kinds = ("all", "project", "host", "runner", "account")
    monkeypatch.setattr(model, "_PAUSE_KINDS", old_kinds)
    with pytest.raises(ValueError, match="unknown pause scope"):
        PauseScope.parse(f"queue:{queue_id}")
    old = OldEnvelope.model_validate(wire)
    assert [str(p.scope) for p in old.pauses] == ["host:host-a"]
    # And the Bridge reads both back.
    monkeypatch.undo()
    assert {str(p.scope) for p in PausesEnvelope.model_validate(wire).pauses} == {
        "host:host-a",
        f"queue:{queue_id}",
    }


class OldEnvelope(Contract):
    """``PausesEnvelope`` as an older worker has it: no ``queue_pauses``."""

    contract_name: ClassVar[str] = "pauses"

    schema_: str = Field(default="torca.pauses/1", alias="schema")
    installation: str = Field(min_length=1)
    pauses: list[Pause] = Field(default_factory=list)


def test_the_old_project_scope_still_works_and_shows_as_repo(fake: FakePrefectIO) -> None:
    assert _run("pause", "project:api", "--json").exit_code == 0
    assert list(_held(fake)) == ["repo:api"]
    shown = _run("status", "--json")
    assert "repo:api" in shown.output
    assert "project:api" not in shown.output
    again = _run("pause", "repo:api")
    assert again.exit_code == 0
    assert _run("resume", "project:api").exit_code == 0
    assert _held(fake) == {}
    refused = _run("pause", "project:nowhere")
    assert refused.exit_code != 0
    assert 'no repository "nowhere"' in refused.stderr
