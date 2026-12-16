"""``torca pause`` and ``torca resume`` against the Prefect double."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca import prefect_io
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.pauses import PausesEnvelope
from torca.control import pauses as control
from torca.model import Pause, PauseReason, PauseScope
from torca.testing.fake_prefect_io import FakePrefectIO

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

SCOPES = ["all", "project:api", "project:web", "host:host-a", "runner:claude"]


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
    result = _run("pause", "project:api", "--for", "2h", "--reason", "release freeze")
    assert result.exit_code == 0, result.output
    pause = _held(fake)["project:api"]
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
        (["pause", "queue:x"], 2),
        (["pause", "project:nope"], 6),
        (["pause", "runner:nope"], 6),
        (["pause", "--for", "soon"], 2),
        (["pause", "--for", "0s"], 2),
        (["pause", "--reason", "x" * 201], 2),
        (["resume", "project:api"], 6),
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
