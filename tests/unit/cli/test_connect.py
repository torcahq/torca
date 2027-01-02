"""``torca connect github``."""

import json
import re
import stat
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
import respx
from typer.testing import CliRunner, Result

from torca.cli import connect as cli_connect
from torca.cli.main import app
from torca.config.load import load_config
from torca.core.reconcile import bridge_publisher

API = "https://api.github.com"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
OLD = '# my settings\n[defaults]\nmodel = "sonnet" # keep me\n'


@pytest.fixture
def github() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{API}/user").respond(200, json={"login": "octo-maintainer"})
        router.get(f"{API}/repos/example-org/app").respond(
            200, json={"permissions": {"push": True}}
        )
        router.post(f"{API}/repos/example-org/app/pulls").respond(422, json={})
        yield router


def run(*args: str, token: str = TOKEN) -> Result:
    return CliRunner().invoke(app, ["connect", "github", "--token-stdin", *args], input=token)


def files(folder: Path) -> dict[str, bytes]:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def test_token_not_written_to_config(config_folder: Path, github: respx.MockRouter) -> None:
    result = run("--json", token=f"  {TOKEN}\n")
    assert result.exit_code == 0, result.output
    secret = config_folder / "secrets" / "github-gh.token"
    assert [n for n, data in files(config_folder).items() if TOKEN.encode() in data] == [
        "secrets/github-gh.token"
    ]
    assert secret.read_text() == f"{TOKEN}\n"
    assert stat.S_IMODE(secret.stat().st_mode) == 0o600
    assert stat.S_IMODE(secret.parent.stat().st_mode) == 0o700
    assert TOKEN not in result.output
    shown = json.loads(result.stdout)
    assert shown.pop("worker") == "manual"
    assert shown.pop("worker_host_config") is None
    assert "host.toml [secrets]" in shown.pop("worker_note")
    assert shown == {
        "name": "gh",
        "secret_path": str(secret),
        "checked_repos": [],
        "warnings": [],
    }
    assert github.calls.last.request.headers["Authorization"] == f"Bearer {TOKEN}"


def test_config_updated_and_loads(config_folder: Path, github: respx.MockRouter) -> None:
    main = config_folder / "torca.toml"
    main.write_text(OLD)
    main.chmod(0o640)
    result = run("--repo", "example-org/app")
    assert result.exit_code == 0, result.output
    assert main.read_text().startswith(OLD)
    assert stat.S_IMODE(main.stat().st_mode) == 0o640
    table = load_config().publishers["gh"]
    assert table.token == f"file:{config_folder / 'secrets' / 'github-gh.token'}"
    assert table.api_url is None
    assert "torca ticket add" in result.output
    assert sorted(files(config_folder)) == ["secrets/github-gh.token", "torca.toml"]


def test_api_url_is_checked_written_and_used(config_folder: Path) -> None:
    url = "http://127.0.0.1:4999/api/v3"
    with respx.mock() as router:
        router.get(f"{url}/user").respond(200, json={})
        result = run("--api-url", url, "--name", "ghe")
    assert result.exit_code == 0, result.output
    config = load_config()
    assert config.publishers["ghe"].api_url == url
    publisher = bridge_publisher(config, "ghe")
    assert publisher is not None
    with respx.mock() as router:
        router.get(f"{url}/user").respond(200, json={})
        assert publisher.healthcheck().ok


def test_existing_table_refused(config_folder: Path, github: respx.MockRouter) -> None:
    assert run().exit_code == 0
    before = files(config_folder)
    other = TOKEN[::-1]
    result = run(token=other)
    assert result.exit_code == 5, result.output
    assert files(config_folder) == before

    result = run("--force", token=other)
    assert result.exit_code == 0, result.output
    after = files(config_folder)
    assert after["torca.toml"] == before["torca.toml"]
    assert after["secrets/github-gh.token"] == f"{other}\n".encode()


def test_force_warns_when_table_uses_another_secret(
    config_folder: Path, github: respx.MockRouter
) -> None:
    text = '[publishers.gh]\ntype = "github"\ntoken = "env:EXAMPLE_TOKEN"\n'
    (config_folder / "torca.toml").write_text(text)
    result = run("--force")
    assert result.exit_code == 0, result.output
    assert "does not use the new secret file" in result.stderr
    assert (config_folder / "torca.toml").read_text() == text


def test_existing_secret_file_refused(config_folder: Path, github: respx.MockRouter) -> None:
    (config_folder / "secrets").mkdir()
    (config_folder / "secrets" / "github-gh.token").write_text("FAKE-old\n")
    before = files(config_folder)
    assert run().exit_code == 5
    assert files(config_folder) == before


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(401, json={"message": "Bad credentials"}),
        httpx.Response(200, json={"permissions": {"pull": True}}),
        httpx.Response(404, json={"message": "Not Found"}),
    ],
)
def test_healthcheck_failure_exit_4_writes_nothing(
    config_folder: Path, github: respx.MockRouter, answer: httpx.Response
) -> None:
    (config_folder / "torca.toml").write_text(OLD)
    before = files(config_folder)
    github.get(f"{API}/repos/example-org/app").mock(return_value=answer)
    result = run("--repo", "example-org/app")
    assert result.exit_code == 4, result.output
    assert TOKEN not in result.output
    assert files(config_folder) == before
    assert not (config_folder / "secrets").exists()


def test_token_without_pull_requests_is_refused_before_any_work(
    config_folder: Path, github: respx.MockRouter
) -> None:
    """A fine-grained token says ``push`` whatever it may do; the first ticket found out."""
    github.post(f"{API}/repos/example-org/app/pulls").respond(
        403, json={"message": "Resource not accessible by personal access token"}
    )
    result = run("--repo", "example-org/app")
    assert result.exit_code == 4, result.output
    assert "Pull requests, read and write" in " ".join(result.output.split())
    assert github.calls.last.request.content == b"{}"  # can never open one
    assert files(config_folder) == {}


def test_says_what_was_not_checked(config_folder: Path, github: respx.MockRouter) -> None:
    assert "not checked: what the token may do" in run().output
    assert "not checked" not in run("--force", "--repo", "example-org/app").output


def test_config_that_cannot_be_appended_to_writes_nothing(
    config_folder: Path, github: respx.MockRouter
) -> None:
    (config_folder / "torca.toml").write_text("publishers = {}\n")
    before = files(config_folder)
    result = run()
    assert result.exit_code == 2, result.output
    assert files(config_folder) == before


def test_admin_warning_printed(config_folder: Path, github: respx.MockRouter) -> None:
    github.get(f"{API}/repos/example-org/app").respond(200, json={"permissions": {"admin": True}})
    result = run("--repo", "example-org/app")
    assert result.exit_code == 0, result.output
    assert "warning: the token has admin rights on example-org/app" in result.stderr


def test_no_admin_warning_for_a_fine_grained_token(
    config_folder: Path, github: respx.MockRouter
) -> None:
    """GitHub reports the owner's role there, whatever the token is limited to."""
    github.get(f"{API}/repos/example-org/app").respond(200, json={"permissions": {"admin": True}})
    result = run("--repo", "example-org/app", token="github_pat_" + "FAKE" + "0123456789abcdef")
    assert result.exit_code == 0, result.output
    assert "warning:" not in result.output


def test_no_tty_requires_token_stdin(config_folder: Path) -> None:
    result = CliRunner().invoke(app, ["connect", "github"], input=TOKEN)
    assert result.exit_code == 2, result.output
    # CI renders the usage error in colour: compare without ANSI codes and box wrapping.
    plain = " ".join(re.sub(r"\x1b\[[0-9;]*m", "", result.output).replace("│", " ").split())
    assert "--token-stdin" in plain
    assert files(config_folder) == {}


def test_prompt_on_a_terminal(
    config_folder: Path, github: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Terminal:
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(cli_connect, "sys", type("Sys", (), {"stdin": Terminal()}))
    result = CliRunner().invoke(app, ["connect", "github"], input=f"{TOKEN}\n")
    assert result.exit_code == 0, result.output
    assert TOKEN not in result.output


@pytest.mark.parametrize(
    ("args", "token"),
    [
        ((), "  \n"),
        ((), "FAKE two words"),
        (("--name", "../x"), TOKEN),
        (("--name", "fake"), TOKEN),
        (("--repo", "example-org"), TOKEN),
        (("--api-url", "http://user:FAKE@127.0.0.1"), TOKEN),
    ],
)
def test_bad_input_exit_2(config_folder: Path, args: tuple[str, ...], token: str) -> None:
    result = run(*args, token=token)
    assert result.exit_code == 2, result.output
    assert files(config_folder) == {}
