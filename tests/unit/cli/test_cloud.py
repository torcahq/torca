"""``torca web connect/status/accept/share/disconnect`` (R3-CLOUDCFG, SPEC-R3-UI §4)."""

from __future__ import annotations

import json
import stat
from pathlib import Path

import httpx
import click
import pytest
import respx
from typer.testing import CliRunner, Result

from torca.cli import cloud as cli_cloud
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.cloud.messages import Bye, ByeAnswer, Hello, HelloAnswer
from torca.control import ChecksFailed
from torca.control import cloud as control
from torca.redact import REDACTED, Redactor, redact

GOLDEN = Path(__file__).resolve().parents[2] / "contracts" / "cloud"
URL = "https://connect.example.org"
# Fake tokens of the right shape, made for these tests only.
TOKEN = "torca_c_" + "FAKE" * 10 + "abc"
HOST_TOKEN = "torca_h_" + "FAKE" * 10 + "xyz"


class StubService:
    """Stands in for the service: records each call, answers ``hello`` with the golden answer."""

    def __init__(self, *, scopes: list[str] | None = None, fail: Exception | None = None) -> None:
        self.calls: list[tuple[str, str, object]] = []
        self.scopes = scopes
        self.fail = fail

    def __call__(self, url: str, token: str) -> StubService:
        self.calls.append(("open", url, token))
        return self

    def hello(self, message: Hello) -> HelloAnswer:
        self.calls.append(("hello", "", message))
        if self.fail:
            raise self.fail
        answer = HelloAnswer.model_validate_json((GOLDEN / "hello_answer.json").read_text())
        if self.scopes is not None:
            answer = answer.model_copy(update={"scopes": self.scopes})
        return answer

    def bye(self, message: Bye) -> ByeAnswer:
        self.calls.append(("bye", "", message))
        if self.fail:
            raise self.fail
        return ByeAnswer()


@pytest.fixture(autouse=True)
def folders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TORCA_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.delenv(cli_cloud.URL_VAR, raising=False)


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> StubService:
    stub = StubService()
    monkeypatch.setattr(cli_cloud, "service_factory", stub)
    monkeypatch.setattr(cli_cloud, "is_terminal", lambda: False)
    return stub


def run(*args: str, input: str | None = None, name: str = "web") -> Result:
    return CliRunner().invoke(app, [name, *args], input=input)


def connect(*args: str, name: str = "web") -> Result:
    return run("connect", "--url", URL, "--token", "-", *args, input=f"{TOKEN}\n", name=name)


def everything(*folders: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for folder in folders for p in folder.rglob("*") if p.is_file()}


def test_connect_writes_reference_not_token(
    config_folder: Path, tmp_path: Path, service: StubService
) -> None:
    result = connect("--accept", "tickets", "--share", "tickets,logs")
    assert result.exit_code == 0, result.output
    secret = config_folder / control.TOKEN_FILE
    holders = [n for n, data in everything(tmp_path).items() if TOKEN.encode() in data]
    assert holders == [str(secret)]
    assert secret.read_text() == f"{TOKEN}\n"
    assert stat.S_IMODE(secret.stat().st_mode) == 0o600
    text = (config_folder / "torca.toml").read_text()
    assert f'token = "file:{secret}"' in text
    cloud = load_config().cloud
    assert cloud is not None
    assert (cloud.url, cloud.accept, cloud.share) == (URL, ["tickets"], ["tickets", "logs"])
    assert TOKEN not in result.output
    # The probe sent nothing accepted or shared, and the token went only to the service.
    hello = next(m for kind, _, m in service.calls if kind == "hello")
    assert isinstance(hello, Hello)
    assert (hello.policy.accept, hello.policy.share) == ([], [])
    assert ("open", URL, TOKEN) in service.calls
    # The keys of hello_answer are pinned for the request checks (SPEC-R3-UI §7.2).
    pinned = json.loads((tmp_path / "state" / control.KEYS_FILE).read_text())
    assert [k["key_id"] for k in pinned["keys"]] == ["test-2026-1", "test-2027-1"]
    status = run("status", "--json")
    assert json.loads(status.stdout)["token_scopes"] == ["share", "tickets"]


def test_connect_no_tty_accepts_nothing(config_folder: Path, service: StubService) -> None:
    service.scopes = ["share", "tickets", "author", "config"]
    result = connect()
    assert result.exit_code == 0, result.output
    assert "?" not in result.output  # nothing was asked
    cloud = load_config().cloud
    assert cloud is not None
    assert (cloud.accept, cloud.share) == ([], [])
    assert "accept = []\nshare = []" in (config_folder / "torca.toml").read_text()


def test_connect_asks_on_a_terminal(
    config_folder: Path, service: StubService, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_cloud, "is_terminal", lambda: True)
    service.scopes = ["share", "tickets", "author"]
    # token; accept tickets: y, author: n; share tickets: y, logs: n, prefect: n
    answers = f"{TOKEN}\ny\nn\ny\nn\nn\n"
    result = run("connect", "--url", URL, input=answers)
    assert result.exit_code == 0, result.output
    assert control.AUTHOR_WARNING in result.output
    assert control.LOGS_NOTE in result.output
    assert "accept config" not in result.output  # the token does not allow it
    assert "share config" not in result.output  # config is not accepted
    cloud = load_config().cloud
    assert cloud is not None
    assert (cloud.accept, cloud.share) == (["tickets"], ["tickets"])


def test_accept_is_local_only(config_folder: Path, service: StubService) -> None:
    assert connect("--accept", "tickets").exit_code == 0
    calls = len(service.calls)
    service.fail = AssertionError("accept and share must not call the service")
    assert run("accept", "config").exit_code == 0
    assert run("share", "logs", "prefect").exit_code == 0
    result = run("accept", "tickets", "--remove", "--json")
    assert result.exit_code == 0, result.output
    assert len(service.calls) == calls
    view = json.loads(result.stdout)
    assert (view["accept"], view["share"]) == (["config"], ["logs", "prefect"])
    # A scope the token did not allow at connect is written, with a warning.
    assert "does not allow 'config'" in run("accept", "config").output
    assert run("accept", "everything").exit_code == 2


def test_token_shapes_redacted() -> None:
    text = f"Authorization: {TOKEN} and host {HOST_TOKEN}; cut torca_c_FAKEFAKEFAKEFAKE1"
    out = Redactor().redact(text)
    assert TOKEN not in out
    assert HOST_TOKEN not in out
    assert "torca_c_FAKE" not in out
    assert out.count(REDACTED) == 3
    # Words that only start like a token stay.
    assert redact("torca_cloud torca_c_short") == "torca_cloud torca_c_short"
    assert redact(f"x={TOKEN}") == f"x={REDACTED}"


def test_token_never_echoed(config_folder: Path, service: StubService) -> None:
    result = run("connect", "--url", URL, "--token", "-", input=f"{HOST_TOKEN}\n")
    assert result.exit_code == 2
    assert "host token" in result.output
    assert HOST_TOKEN not in result.output
    result = run("connect", "--url", URL, "--token", "-", input="ghp_not-a-torca-token\n")
    assert result.exit_code == 2
    assert "ghp_" not in result.output
    assert not (config_folder / control.TOKEN_FILE).exists()
    assert service.calls == []


def test_token_on_command_line_warns(service: StubService) -> None:
    result = run("connect", "--url", URL, "--token", TOKEN)
    assert result.exit_code == 0, result.output
    assert "shell history" in result.output


def test_no_cloud_table_no_connection(config_folder: Path, service: StubService) -> None:
    config = config_folder / "torca.toml"
    config.write_text('[defaults]\nmodel = "sonnet"\n')
    assert load_config().cloud is None
    result = run("status")
    assert result.exit_code == 0
    assert result.stdout == "not connected to a torca web app\n"
    assert json.loads(run("status", "--json").stdout)["connected"] is False
    assert run("accept", "tickets").exit_code == 6
    assert run("disconnect").exit_code == 6
    assert config.read_text() == '[defaults]\nmodel = "sonnet"\n'
    assert service.calls == []
    assert sorted(p.name for p in config_folder.iterdir()) == ["torca.toml"]


COMMENTED = """\
# My Bridge settings.
[defaults]
model = "sonnet"  # keep me

# torca Cloud
[cloud]
url = "https://old.example.org"  # the service
token = "file:/nowhere/cloud-token"
# what the service may do
accept = [
    "tickets",  # yes
]
share = ["tickets"]  # texts

# Intake below.
[intake]
poll_interval_s = "5m"
"""


def test_comments_in_config_survive(config_folder: Path, service: StubService) -> None:
    config = config_folder / "torca.toml"
    config.write_text(COMMENTED)
    assert connect("--accept", "config", "--share", "logs").exit_code == 0
    text = config.read_text()
    for comment in (
        "# My Bridge settings.",
        'model = "sonnet"  # keep me',
        "# torca Cloud",
        f'url = "{URL}"  # the service',
        "# what the service may do",
        'accept = ["config"]',
        'share = ["logs"]  # texts',
        "# Intake below.",
        'poll_interval_s = "5m"',
    ):
        assert comment in text, comment
    assert run("accept", "tickets").exit_code == 0
    assert run("share", "logs", "--remove").exit_code == 0
    text = config.read_text()
    assert 'accept = ["config", "tickets"]' in text
    assert "share = []  # texts" in text
    assert "# what the service may do" in text
    result = run("disconnect")
    assert result.exit_code == 0, result.output
    text = config.read_text()
    assert "[cloud]" not in text
    assert "accept" not in text
    assert text.startswith('# My Bridge settings.\n[defaults]\nmodel = "sonnet"  # keep me\n')
    assert '# Intake below.\n[intake]\npoll_interval_s = "5m"\n' in text
    assert load_config().cloud is None


def test_disconnect_says_bye_and_deletes_the_token(
    config_folder: Path, tmp_path: Path, service: StubService
) -> None:
    assert connect().exit_code == 0
    result = run("disconnect")
    assert result.exit_code == 0, result.output
    assert [c[0] for c in service.calls][-1] == "bye"
    assert not (config_folder / control.TOKEN_FILE).exists()
    assert not (tmp_path / "state" / control.KEYS_FILE).exists()
    assert load_config().cloud is None


def test_disconnect_works_with_the_service_down(config_folder: Path, service: StubService) -> None:
    assert connect().exit_code == 0
    service.fail = ChecksFailed("cannot reach the service")
    result = run("disconnect")
    assert result.exit_code == 0, result.output
    assert "bye not sent" in result.output
    assert load_config().cloud is None


def test_refused_token_writes_nothing(config_folder: Path, service: StubService) -> None:
    service.fail = control.CloudRefused("unauthorized", "token revoked")
    result = connect()
    assert result.exit_code == 4
    assert "unauthorized" in result.output
    assert list(config_folder.iterdir()) == []


@pytest.mark.parametrize(
    ("url", "ok"),
    [
        ("https://connect.example.org", True),
        ("https://connect.example.org:8443/", True),
        ("http://127.0.0.1:8080", True),
        ("http://localhost:9000", True),
        ("http://[::1]:9000", True),
        ("http://connect.example.org", False),
        ("http://127.evil.example.org", False),
        ("http://localhost.example.org", False),
        ("https://user@connect.example.org", False),
        ("https://connect.example.org/?x=1", False),
        ("ftp://connect.example.org", False),
    ],
)
def test_url_must_be_https_or_loopback(url: str, ok: bool, service: StubService) -> None:
    result = run("connect", "--url", url, "--token", "-", input=TOKEN)
    assert (result.exit_code == 0) is ok, result.output


def test_dotted_cloud_keys_are_left_alone() -> None:
    with pytest.raises(ChecksFailed, match="by hand"):
        control.edit_cloud_table('cloud.url = "https://a.example.org"\n', {"accept": []})


def test_http_service_never_follows_redirects() -> None:
    hello = Hello(
        torca_version="1.1.0",
        installation="a1b2",
        epoch="e",
        instance_id="i",
        clock="2026-12-16T10:00:00Z",
    )
    answer = json.loads((GOLDEN / "hello_answer.json").read_text())
    refusal = json.loads((GOLDEN / "refusal.json").read_text())
    with respx.mock(assert_all_called=False) as router:
        route = router.post(f"{URL}/connect/v1/hello").respond(200, json=answer)
        got = control.HttpCloudService(URL, TOKEN).hello(hello)
        assert got.bridge_id == "brg_7Kq2"
        assert route.calls.last.request.headers["Authorization"] == f"Bearer {TOKEN}"
        route.respond(302, headers={"Location": "https://other.example.org/"})
        with pytest.raises(ChecksFailed, match="redirect"):
            control.HttpCloudService(URL, TOKEN).hello(hello)
        route.respond(401, json=refusal)
        with pytest.raises(control.CloudRefused):
            control.HttpCloudService(URL, TOKEN).hello(hello)
        route.mock(side_effect=httpx.ConnectError(f"boom {TOKEN}"))
        with pytest.raises(ChecksFailed) as caught:
            control.HttpCloudService(URL, TOKEN).hello(hello)
        assert TOKEN not in str(caught.value)


def test_connect_says_bye_after_its_check(config_folder: Path, service: StubService) -> None:
    """The check's hello registers a throwaway instance; bye frees it for `cloud run`."""
    assert connect().exit_code == 0
    assert [c[0] for c in service.calls] == ["open", "hello", "bye"]


def _outcome(name: str, folder: Path) -> list[tuple[int, str]]:
    """Every subcommand under ``name``, against a folder of its own: exit code and output."""
    results = []
    for args in (
        ["connect", "--url", URL, "--token", "-", "--accept", "tickets", "--json"],
        ["status", "--json"],
        ["accept", "author", "--json"],
        ["share", "logs", "--json"],
        ["share", "logs", "--remove", "--json"],
        ["status"],
        ["disconnect", "--json"],
        ["status", "--json"],
    ):
        result = run(*args, input=f"{TOKEN}\n", name=name)
        results.append((result.exit_code, result.stdout.replace(str(folder), "<folder>")))
    return results


def test_web_and_cloud_give_the_same_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, service: StubService
) -> None:
    outcomes = {}
    for name in ("web", "cloud"):
        folder = tmp_path / name
        monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
        monkeypatch.setenv("TORCA_STATE_DIR", str(folder / "state"))
        monkeypatch.setenv("TORCA_DATA_DIR", str(folder / "data"))
        outcomes[name] = _outcome(name, folder)
    assert outcomes["web"] == outcomes["cloud"]
    assert all(code == 0 for code, _ in outcomes["web"][:5])


def test_cloud_is_shown_as_the_older_name() -> None:
    result = CliRunner().invoke(app, ["--help"])
    lines = click.unstyle(result.output).splitlines()  # CI turns colours on
    web = next(line for line in lines if " web " in line)
    cloud = next(line for line in lines if " cloud " in line)
    assert "Connect this Bridge to a torca web app" in web
    assert "older name of 'torca web'" in cloud
    assert CliRunner().invoke(app, ["cloud", "status"]).stderr == ""


@pytest.mark.parametrize("name", ["web", "cloud"])
def test_connect_says_what_to_do_next(config_folder: Path, service: StubService, name: str) -> None:
    result = connect(name=name)
    assert result.exit_code == 0, result.output
    assert cli_cloud.NEXT_STEP in result.stdout
    assert "'torca web run'" in cli_cloud.NEXT_STEP
    assert "'torca up'" in cli_cloud.NEXT_STEP


@pytest.mark.parametrize("flags", [["--json"], ["--quiet"]])
def test_connect_next_step_not_in_json_or_quiet(
    config_folder: Path, service: StubService, flags: list[str]
) -> None:
    result = CliRunner().invoke(
        app,
        [*flags, "web", "connect", "--url", URL, "--token", "-"],
        input=f"{TOKEN}\n",
    )
    assert result.exit_code == 0, result.output
    assert "Next:" not in result.output
    result = CliRunner().invoke(app, ["web", "status", "--json"])
    assert "Next:" not in result.output
