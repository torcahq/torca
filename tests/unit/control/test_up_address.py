"""``torca up --bind`` with another address, the join line and the notes about agents."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from torca import bridge, prefect_server
from torca.config.load import ConfigError, load_config, load_host_config
from torca.control import ChecksFailed, PrefectUnavailable, up
from torca.control import bridge as bridge_control
from torca.control import worker as worker_control
from torca.control.cloud import set_api_url
from torca.plugins import RunnerProbe

OLD = "http://127.0.0.1:4210/api"
NEW = "http://192.0.2.10:4210/api"
CONFIG = f'''# mine
[bridge]
installation = "home"

[prefect]  # the server
# keep me
api_url = "{OLD}"  # and me
'''


@pytest.fixture
def torca(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``up`` with a fake server and fake children, in a temporary home; the config folder."""
    for name in ("config", "data", "state"):
        monkeypatch.setenv(f"XDG_{name.upper()}_HOME", str(tmp_path / name))

    def server(
        cfg: Any, bind: str, data: Path, path: Path, **kwargs: Any
    ) -> tuple[str, prefect_server.ServerSpec]:
        return "started", prefect_server.ServerSpec(home=tmp_path / "prefect", bind=bind)

    monkeypatch.setattr(up, "_server", server)
    monkeypatch.setattr(bridge_control, "apply", lambda path: None)
    monkeypatch.setattr(bridge, "bridge_running", lambda data: False)
    monkeypatch.setattr(up, "_spawn", lambda child, env, *, foreground: None)
    monkeypatch.setattr(up, "_wait_ready", lambda *args: None)
    monkeypatch.setattr(up, "_agent_notes", lambda cfg: [])
    (tmp_path / "config" / "torca").mkdir(parents=True)
    return tmp_path / "config" / "torca"


def test_bind_moves_both_files_and_keeps_every_other_line(torca: Path) -> None:
    config, host = torca / "torca.toml", torca / "host.toml"
    config.write_text(CONFIG, encoding="utf-8")
    host.write_text(f'name = "a"\n\n[bridge]\napi_url = "{OLD}"\n', encoding="utf-8")

    view = up.up(config, host, bind="192.0.2.10:4210")

    assert config.read_text(encoding="utf-8") == CONFIG.replace(OLD, NEW)
    assert load_host_config(host).bridge.api_url == NEW
    assert view.worker == "started"
    assert view.join_command == "torca worker join http://192.0.2.10:4210 --no-service"
    assert sum(str(f) in n for f in (config, host) for n in view.notes) == 2


def test_bind_leaves_a_worker_of_another_bridge_alone(torca: Path) -> None:
    config, host = torca / "torca.toml", torca / "host.toml"
    config.write_text(CONFIG, encoding="utf-8")
    text = '[bridge]\napi_url = "https://bridge.example.org/api"\n'
    host.write_text(text, encoding="utf-8")

    up.up(config, host, bind="192.0.2.10:4210", worker=False)

    assert host.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("broken", ["running", "host", "dotted", "gateway"])
def test_bind_changes_nothing_when_it_cannot_move(
    torca: Path, monkeypatch: pytest.MonkeyPatch, broken: str
) -> None:
    config, host = torca / "torca.toml", torca / "host.toml"
    text = CONFIG + ("\n[gateway]\nenabled = true\n" if broken == "gateway" else "")
    config.write_text(text, encoding="utf-8")
    if broken == "running":
        monkeypatch.setattr(bridge, "bridge_running", lambda data: True)
    if broken == "host":
        host.write_text("not toml", encoding="utf-8")
    if broken == "dotted":
        host.write_text(f'bridge.api_url = "{OLD}"\n', encoding="utf-8")

    with pytest.raises(ConfigError):
        up.up(config, host, bind="192.0.2.10:4210")

    assert config.read_text(encoding="utf-8") == text


def test_an_address_that_cannot_be_served_is_taken_back(
    torca: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config, host = torca / "torca.toml", torca / "host.toml"
    config.write_text(CONFIG, encoding="utf-8")
    text = f'[bridge]\napi_url = "{OLD}"\n'
    host.write_text(text, encoding="utf-8")

    def busy(*args: Any, **kwargs: Any) -> None:
        assert load_config(config).prefect.api_url == NEW
        raise PrefectUnavailable("the port is busy")

    stopped: list[str] = []
    monkeypatch.setattr(prefect_server, "stop", lambda spec: stopped.append(spec.bind))
    monkeypatch.setattr(up, "_server", busy)
    with pytest.raises(PrefectUnavailable):
        up.up(config, host, bind="192.0.2.10:4210")

    assert stopped == ["192.0.2.10:4210"]
    assert config.read_text(encoding="utf-8") == CONFIG
    assert host.read_text(encoding="utf-8") == text


def test_a_plain_up_never_edits(torca: Path) -> None:
    config = torca / "torca.toml"
    text = CONFIG.replace("127.0.0.1", "MyHost")
    config.write_text(text, encoding="utf-8")

    with pytest.raises(ConfigError):
        up.up(config, torca / "host.toml")

    assert config.read_text(encoding="utf-8") == text


def test_a_host_file_that_cannot_be_written_skips_the_worker(torca: Path, tmp_path: Path) -> None:
    config = torca / "torca.toml"
    config.write_text(CONFIG.replace(OLD, NEW), encoding="utf-8")
    (tmp_path / "file").write_text("", encoding="utf-8")

    view = up.up(config, tmp_path / "file" / "host.toml")

    assert view.worker == "skipped"
    assert any("cannot be written" in n and "--host-config" in n for n in view.notes)


@pytest.mark.parametrize(
    ("bind", "ui_url", "join"),
    [
        ("192.0.2.10:4210", "http://localhost:4210", "http://192.0.2.10:4210"),
        ("127.0.0.1:4210", "https://torca.example.org", "https://torca.example.org"),
    ],
)
def test_the_join_line_with_a_dashboard_address(
    torca: Path, bind: str, ui_url: str, join: str
) -> None:
    config = torca / "torca.toml"
    text = CONFIG.replace(OLD, f"http://{bind}/api") + f'ui_url = "{ui_url}"\n'
    config.write_text(text, encoding="utf-8")

    view = up.up(config, torca / "host.toml", worker=False)

    assert view.join_command == f"torca worker join {join} --no-service"
    assert not any("cannot join yet" in n for n in view.notes)


def test_a_loopback_external_server_gets_a_note(torca: Path) -> None:
    view = up.up(torca / "torca.toml", torca / "host.toml", external=OLD, worker=False)

    assert view.join_command is None
    assert any("cannot join yet" in n and "--external" in n for n in view.notes)


def test_a_first_start_on_another_address_starts_a_worker_there(torca: Path) -> None:
    view = up.up(torca / "torca.toml", torca / "host.toml", bind="192.0.2.10:4210")

    assert view.worker == "started"
    assert load_config(torca / "torca.toml").prefect.api_url == NEW
    assert load_host_config(torca / "host.toml").bridge.api_url == NEW


@pytest.mark.parametrize(
    ("bind", "join"),
    [
        ("127.0.0.1:4210", None),
        ("0.0.0.0:4210", "torca worker join http://<this-machine's-address>:4210 --no-service"),
    ],
)
def test_the_join_line_is_one_that_can_work(torca: Path, bind: str, join: str | None) -> None:
    view = up.up(torca / "torca.toml", torca / "host.toml", bind=bind, worker=False)

    assert view.join_command == join
    assert any("cannot join yet" in n for n in view.notes) is (join is None)


@pytest.mark.parametrize(
    "text", ['prefect.api_url = "x"\n', 'prefect = { api_url = "x" }\n', "nonsense"]
)
def test_an_address_written_another_way_is_left_to_the_owner(text: str) -> None:
    with pytest.raises(ChecksFailed):
        set_api_url(text, "prefect", NEW)


def test_an_address_that_was_left_out_is_added() -> None:
    assert set_api_url("[prefect]\n# a\n", "prefect", NEW) == (
        f'[prefect]\napi_url = "{NEW}"\n# a\n'
    )
    assert set_api_url('name = "a"\n', "bridge", NEW) == (
        f'name = "a"\n\n[bridge]\napi_url = "{NEW}"\n'
    )


@pytest.mark.parametrize(
    ("probe", "said"),
    [
        (RunnerProbe(available=True, authenticated=True), None),
        (RunnerProbe(available=True, authenticated=None), None),
        (RunnerProbe(available=True, authenticated=False, detail="run x login"), "not logged in"),
        (RunnerProbe(available=False, detail="run x login"), "not available"),
        (RuntimeError("run x login"), "not available"),
    ],
)
def test_an_agent_that_cannot_work_is_named(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    probe: RunnerProbe | Exception,
    said: str | None,
) -> None:
    class Runner:
        def probe(self) -> RunnerProbe:
            if isinstance(probe, Exception):
                raise probe
            return probe

    monkeypatch.setattr(worker_control, "make_runner", lambda *args: Runner())
    config = tmp_path / "torca.toml"
    config.write_text(CONFIG, encoding="utf-8")

    notes = up._agent_notes(load_config(config))

    if said is None:
        assert notes == []
    else:
        assert len(notes) == 1
        assert f"claude is {said}" in notes[0]
        assert "run x login" in notes[0]
