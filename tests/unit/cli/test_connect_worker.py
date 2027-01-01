"""``torca connect github`` gives this machine's worker the token too (CONNECT-WORKER-TOKEN)."""

import fcntl
import json
import os
import tomllib
from collections.abc import Iterator
from pathlib import Path

import pytest
import respx
from typer.testing import CliRunner, Result

from torca import paths
from torca.cli.main import app

API = "https://api.github.com"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
HOST = '# this machine\n[bridge]\napi_url = "http://127.0.0.1:4210/api"  # mine\n\n[secrets]\n'


@pytest.fixture
def github() -> Iterator[None]:
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{API}/user").respond(200, json={"login": "octo"})
        yield


def run(*args: str) -> Result:
    return CliRunner().invoke(app, ["connect", "github", "--token-stdin", *args], input=TOKEN)


def files(folder: Path) -> dict[str, bytes]:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def reference(folder: Path) -> str:
    return f"file:{folder / 'secrets' / 'github-gh.token'}"


def test_both_files_are_written(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    host.write_text(HOST + 'other = "env:X"\n')
    result = run("--json")
    assert result.exit_code == 0, result.output
    text = host.read_text()
    assert text.startswith(HOST)  # comments and layout stay
    assert tomllib.loads(text)["secrets"] == {"other": "env:X", "gh": reference(config_folder)}
    shown = json.loads(result.stdout)
    assert shown["worker"] == "added"
    assert shown["worker_host_config"] == str(host)
    assert TOKEN not in result.output
    assert TOKEN not in text
    assert "torca.toml" in files(config_folder)


def test_text_output_and_new_secrets_table(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    host.write_text('[bridge]\napi_url = "http://127.0.0.1:4210/api"\n')
    result = run()
    assert result.exit_code == 0, result.output
    assert tomllib.loads(host.read_text())["secrets"] == {"gh": reference(config_folder)}
    assert "worker of this machine" in result.output
    assert 'torca ticket add "TITLE" --repo OWNER/NAME' in result.output
    assert "publisher = " not in result.output


@pytest.mark.parametrize("existing", ['gh = "env:MINE"', 'github_token = "env:MINE"'])
def test_an_existing_entry_is_kept(config_folder: Path, github: None, existing: str) -> None:
    host = config_folder / "host.toml"
    host.write_text(f"[secrets]\n{existing}\n")
    result = run("--json")
    assert result.exit_code == 0, result.output
    assert host.read_text() == f"[secrets]\n{existing}\n"
    shown = json.loads(result.stdout)
    assert shown["worker"] == "present"
    assert "keeps its own token" in shown["worker_note"]
    assert "MINE" not in shown["worker_note"]


def test_an_empty_entry_is_not_a_token(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    host.write_text('[secrets]\ngh = ""\n')
    result = run("--json")
    assert result.exit_code == 0, result.output
    assert host.read_text() == '[secrets]\ngh = ""\n'
    shown = json.loads(result.stdout)
    assert shown["worker"] == "manual"
    assert "is empty" in shown["worker_note"]


def test_an_empty_default_entry_does_not_stop_the_new_one(
    config_folder: Path, github: None
) -> None:
    host = config_folder / "host.toml"
    host.write_text('[secrets]\ngithub_token = ""\n')
    assert json.loads(run("--json").stdout)["worker"] == "added"
    assert tomllib.loads(host.read_text())["secrets"]["gh"] == reference(config_folder)


def test_the_same_entry_says_nothing(config_folder: Path, github: None) -> None:
    (config_folder / "host.toml").write_text(HOST)
    assert run().exit_code == 0
    result = run("--force", "--json")
    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert (shown["worker"], shown["worker_note"]) == ("present", None)


@pytest.mark.parametrize("step", ["_write_atomic", "_write_config", "replace_checked"])
def test_ctrl_c_just_after_a_write_undoes_it(
    config_folder: Path, github: None, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    from torca.control import cloud, connect

    (config_folder / "host.toml").write_text(HOST)
    before = files(config_folder)
    module = cloud if step == "replace_checked" else connect
    real, calls = getattr(module, step), []

    def write_then_stop(*args: object) -> None:
        real(*args)
        calls.append(args)
        if len(calls) == 1:
            raise KeyboardInterrupt

    monkeypatch.setattr(module, step, write_then_stop)
    with pytest.raises(KeyboardInterrupt):
        connect.connect_github(TOKEN)
    assert files(config_folder) == before


def test_force_replaces_a_dangling_link(config_folder: Path, github: None) -> None:
    secret = config_folder / "secrets" / "github-gh.token"
    secret.parent.mkdir()
    secret.symlink_to("nowhere")
    assert run("--force").exit_code == 0
    assert not secret.is_symlink()


def test_another_bridge_gets_the_line_to_add(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    text = '[bridge]\napi_url = "http://10.0.0.9:4210/api"\n'
    host.write_text(text)
    result = run()
    assert result.exit_code == 0, result.output
    assert host.read_text() == text
    assert f'gh = "{reference(config_folder)}"' in result.output
    assert "each worker that publishes needs its own token" in result.output


def test_no_host_toml(config_folder: Path, github: None) -> None:
    result = run("--json")
    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert shown["worker"] == "manual"
    assert shown["worker_host_config"] is None
    assert f'gh = "{reference(config_folder)}"' in shown["worker_note"]
    assert not (config_folder / "host.toml").exists()


@pytest.fixture
def running_worker() -> Iterator[None]:
    """A worker that `torca up` started: it holds its lock and has no host.toml."""
    folder = paths.state_dir()
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "watchkeeper.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def test_a_running_worker_without_host_toml_gets_one(
    config_folder: Path, github: None, running_worker: None
) -> None:
    result = run("--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["worker"] == "added"
    made = tomllib.loads((config_folder / "host.toml").read_text())
    assert made["secrets"] == {"gh": reference(config_folder)}
    assert made["bridge"]["api_url"] == "http://127.0.0.1:4210/api"


def test_a_running_worker_of_another_address_gets_no_file(
    config_folder: Path, github: None, running_worker: None
) -> None:
    (config_folder / "torca.toml").write_text('[prefect]\napi_url = "http://127.0.0.1:4399/api"\n')
    result = run("--json")
    assert json.loads(result.stdout)["worker"] == "manual"
    assert not (config_folder / "host.toml").exists()


def test_a_failure_leaves_no_new_host_toml(
    config_folder: Path, github: None, running_worker: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.control import cloud

    def half(source: Path, *args: object) -> None:
        source.write_text("half")
        raise OSError("disk full")

    monkeypatch.setattr(cloud, "replace_checked", half)
    before = files(config_folder)
    assert run().exit_code == 1
    assert files(config_folder) == before


def test_no_worker_token(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    host.write_text(HOST)
    result = run("--no-worker-token", "--json")
    assert result.exit_code == 0, result.output
    assert host.read_text() == HOST
    assert json.loads(result.stdout)["worker"] == "skipped"


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
def test_unwritable_host_toml_leaves_both_as_they_were(config_folder: Path, github: None) -> None:
    host = config_folder / "host.toml"
    host.write_text(HOST)
    main = config_folder / "torca.toml"
    main.write_text("# mine\n")
    before = files(config_folder)
    config_folder.chmod(0o500)  # no new files next to host.toml
    try:
        result = run()
    finally:
        config_folder.chmod(0o700)
    assert result.exit_code != 0
    assert TOKEN not in result.output
    assert files(config_folder) == before


def test_a_failure_of_the_second_file_restores_the_first(
    config_folder: Path, github: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.control import cloud

    (config_folder / "host.toml").write_text(HOST)
    before = files(config_folder)

    def refuse(*args: object, **kwargs: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(cloud, "replace_checked", refuse)
    result = run()
    assert result.exit_code == 1
    assert files(config_folder) == before
