"""``torca doctor``: GitHub and the health endpoint mocked with respx, Prefect with the double."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import respx
from typer.testing import CliRunner, Result

from torca import doctor, prefect_io
from torca.backup import LAST_BACKUP_FILE
from torca.cli.main import app
from torca.config.load import load_config
from torca.config.schema import MergerConfig, PublisherConfig
from torca.contracts.hostreport import HostReport, SlotInfo
from torca.contracts.jobspec import RepoRef
from torca.control import pauses
from torca.plugins import CheckResult, PublishRequest
from torca.testing.fake_forge import FakeForge
from torca.testing.fake_prefect_io import FakePrefectIO

HEALTH = "http://127.0.0.1:4210/api/health"
REPO = "https://api.github.com/repos/example-org/app"
PULLS = f"{REPO}/pulls"
TOKEN = "ghp_FAKE" + "0" * 32

CONFIG = """
[publishers.github]
type = "github"
read_token = "env:DOCTOR_TEST_TOKEN"

[projects.app]
repo = "https://github.com/example-org/app.git"
publisher = "github"
"""


class Prefect(FakePrefectIO):
    """The double, with the route queues of the pool (which it does not model itself)."""

    def __init__(self) -> None:
        super().__init__(installation="inst01")
        self.queues = ["default"]
        self.set_worker("torca", "host-a", datetime.now(UTC))

    def read_routes(self, pool: str) -> dict[str, prefect_io.RouteInfo]:
        return {name: prefect_io.RouteInfo(name=name, requires=()) for name in self.queues}


def _report(age_s: int = 5, **changes: object) -> HostReport:
    report = HostReport(
        host="host-a",
        ts=datetime.now(UTC) - timedelta(seconds=age_s),
        accepting=True,
        routes=["default"],
        slots=SlotInfo(limit=2, used=0),
    )
    return report.model_copy(update=changes)


@pytest.fixture(autouse=True)
def config_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DOCTOR_TEST_TOKEN", TOKEN)
    path = tmp_path / "torca.toml"
    path.write_text(CONFIG, encoding="utf-8")
    return path


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> Prefect:
    prefect = Prefect()
    prefect.publish_host_report(_report())
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    return prefect


@pytest.fixture
def http() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.get(HEALTH).mock(return_value=httpx.Response(200, json=True))
        router.get(REPO).mock(return_value=httpx.Response(200, json={}))
        router.get(PULLS).mock(return_value=httpx.Response(200, json=[]))
        yield router


def _backed_up(data: Path, age: timedelta) -> None:
    when = (datetime.now(UTC) - age).isoformat()
    (data / LAST_BACKUP_FILE).write_text(when + "\n", encoding="utf-8")


def _run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def _rows(result: Result) -> dict[str, dict[str, object]]:
    return {row["name"]: row for row in json.loads(result.stdout)["checks"]}


def test_healthy_exit_0(fake: Prefect, http: respx.MockRouter, tmp_path: Path) -> None:
    _backed_up(tmp_path, timedelta(hours=1))

    result = _run("doctor")

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines[0] == "bridge: ready"
    assert [line.split()[:2] for line in lines[1:]] == [
        [name, "ok"]
        for name in (
            "config",
            "prefect",
            "pool",
            "publisher:github",
            "hosts:default",
            "projects",
            "identity",
            "backup",
        )
    ]
    pulls = http.calls.last.request
    assert pulls.url.params["per_page"] == "1"
    assert pulls.headers["Authorization"] == f"Bearer {TOKEN}"


def test_prefect_unreachable_exit_3_and_skips(fake: Prefect, http: respx.MockRouter) -> None:
    http.get(HEALTH).mock(side_effect=httpx.ConnectError("refused"))

    result = _run("doctor", "--json")

    assert result.exit_code == 3, result.output
    rows = _rows(result)
    assert not rows["prefect"]["ok"]
    assert rows["pool"]["skipped"]
    assert rows["hosts:default"]["skipped"]
    # The checks that do not need Prefect still run.
    assert rows["publisher:github"]["ok"]
    assert rows["projects"]["ok"]


def test_prefect_unhealthy_exit_3(fake: Prefect, http: respx.MockRouter) -> None:
    http.get(HEALTH).mock(return_value=httpx.Response(503))

    assert _run("doctor").exit_code == 3


def test_missing_queue_fails(fake: Prefect, http: respx.MockRouter, config_file: Path) -> None:
    config_file.write_text(CONFIG + 'route = "gpu"\n[routes.gpu]\n', encoding="utf-8")

    result = _run("doctor", "--json")

    assert result.exit_code == 4, result.output
    pool = _rows(result)["pool"]
    assert not pool["ok"]
    assert "no queue for route gpu" in str(pool["detail"])


def test_missing_pool_fails(fake: Prefect, http: respx.MockRouter) -> None:
    fake.workers.clear()

    result = _run("doctor", "--json")

    assert result.exit_code == 4, result.output
    assert "does not exist" in str(_rows(result)["pool"]["detail"])


@pytest.mark.parametrize(("url", "status"), [(REPO, 404), (PULLS, 403)])
def test_publisher_token_cannot_read_repo_fails(
    fake: Prefect, http: respx.MockRouter, url: str, status: int
) -> None:
    http.get(url).mock(return_value=httpx.Response(status, json={"message": "no"}))

    result = _run("doctor", "--json")

    assert result.exit_code == 4, result.output
    row = _rows(result)["publisher:github"]
    assert not row["ok"]
    assert "example-org/app" in str(row["detail"])
    assert f"HTTP {status}" in str(row["detail"])


def test_unresolvable_token_fails(
    fake: Prefect, http: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DOCTOR_TEST_TOKEN")

    result = _run("doctor", "--json")

    assert result.exit_code == 4, result.output
    assert "env:DOCTOR_TEST_TOKEN" in str(_rows(result)["publisher:github"]["detail"])


@pytest.mark.parametrize(
    "token",
    # The last two cannot be sent as a header; the HTTP library's error would quote them.
    [TOKEN, "FAKE-secret\nsecond-line", "FAKE-secret-ü"],
)
def test_token_never_printed(
    fake: Prefect,
    http: respx.MockRouter,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    token: str,
) -> None:
    monkeypatch.setenv("DOCTOR_TEST_TOKEN", token)
    # A server that echoes the token back must not get it into the output.
    http.get(REPO).mock(return_value=httpx.Response(401, json={"message": token}))

    for arguments in (["doctor"], ["doctor", "--json"], ["-vv", "doctor"]):
        result = _run(*arguments)
        assert result.exit_code == 4, result.output
        for part in ("FAKE", "second-line"):
            assert part not in result.output
            assert part not in caplog.text


def test_route_without_host_warns(fake: Prefect, http: respx.MockRouter) -> None:
    for report in (
        _report(age_s=3600),
        _report(accepting=False),
        _report(draining=True),
        _report(routes=["gpu"]),
    ):
        fake.publish_host_report(report)

        result = _run("doctor", "--json")

        assert result.exit_code == 0, result.output
        row = _rows(result)["hosts:default"]
        assert (row["ok"], row["hard"]) == (False, False)


def test_project_with_unknown_route_fails(
    fake: Prefect, http: respx.MockRouter, config_file: Path
) -> None:
    config = load_config()
    broken = config.projects["app"].model_copy(update={"route": "nowhere", "publisher": "none"})
    result = doctor.check_projects(config.model_copy(update={"projects": {"app": broken}}))
    assert not result.ok
    assert result.detail == "app: unknown route nowhere; app: unknown publisher none"

    # From a file, the loader already rejects it, so it shows under `config`.
    config_file.write_text(CONFIG + 'route = "nowhere"\n', encoding="utf-8")
    run = _run("doctor", "--json")
    assert run.exit_code == 4, run.output
    rows = _rows(run)
    assert list(rows) == ["config"]
    assert 'unknown route "nowhere"' in str(rows["config"]["detail"])


def test_backup_never_warns(fake: Prefect, http: respx.MockRouter) -> None:
    result = _run("doctor", "--json")

    assert result.exit_code == 0, result.output
    row = _rows(result)["backup"]
    assert (row["ok"], row["hard"]) == (False, False)
    assert "no backup recorded" in str(row["detail"])


def test_backup_old_warns(fake: Prefect, http: respx.MockRouter, tmp_path: Path) -> None:
    _backed_up(tmp_path, timedelta(days=3, hours=1))

    result = _run("doctor", "--json")

    assert result.exit_code == 0, result.output
    row = _rows(result)["backup"]
    assert (row["ok"], row["hard"]) == (False, False)
    assert "last backup 3 d ago" in str(row["detail"])


def test_backup_recent_ok(fake: Prefect, http: respx.MockRouter, tmp_path: Path) -> None:
    _backed_up(tmp_path, timedelta(hours=5, minutes=1))

    result = _run("doctor", "--json")

    assert result.exit_code == 0, result.output
    row = _rows(result)["backup"]
    assert (row["ok"], row["detail"]) == (True, "last backup 5 h ago")


def test_json_output(fake: Prefect, http: respx.MockRouter) -> None:
    for arguments in (["doctor", "--json"], ["--json", "doctor"]):
        result = _run(*arguments)

        assert result.exit_code == 0, result.output
        view = json.loads(result.stdout)
        assert set(view) == {"ready", "prefect_reachable", "checks"}
        assert set(view["checks"][0]) == {"name", "ok", "hard", "skipped", "detail"}


def test_public_repo_without_identity_warns(
    fake: Prefect, http: respx.MockRouter, config_file: Path
) -> None:
    http.get(REPO).mock(return_value=httpx.Response(200, json={"private": False}))

    result = _run("--json", "doctor")

    assert result.exit_code == 0, result.output
    row = _rows(result)["identity"]
    assert (row["ok"], row["hard"]) == (False, False)
    assert "app" in str(row["detail"])

    config_file.write_text(CONFIG + '[projects.app.git]\nemail = "bot@example.org"\n')
    row = _rows(_run("--json", "doctor"))["identity"]
    assert row["ok"] is True


def test_private_repo_without_identity_is_fine(fake: Prefect, http: respx.MockRouter) -> None:
    http.get(REPO).mock(return_value=httpx.Response(200, json={"private": True}))

    row = _rows(_run("--json", "doctor"))["identity"]

    assert row["ok"] is True


MERGER_CONFIG = """
[publishers.github]
type = "github"
token = "env:DOCTOR_TEST_TOKEN"

[projects.app]
repo = "https://github.com/example-org/app.git"
publisher = "github"
base_branch = "stage"
merger = { enabled = true }
"""


@pytest.mark.parametrize(
    ("permissions", "ok", "words"),
    [
        ({"push": True}, True, "can push"),
        ({"push": True, "admin": True}, True, "admin"),
        ({"pull": True}, False, "cannot push"),
    ],
)
def test_merger_credential_may_merge_without_merging(
    fake: Prefect,
    http: respx.MockRouter,
    config_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    permissions: dict[str, bool],
    ok: bool,
    words: str,
) -> None:
    config_file.write_text(MERGER_CONFIG, encoding="utf-8")
    monkeypatch.setattr(doctor, "check_merger_reads", lambda *a: CheckResult(ok=True, detail="r"))
    http.get("https://api.github.com/user").mock(
        return_value=httpx.Response(200, json={"login": "torca-bot"})
    )
    http.get(REPO).mock(return_value=httpx.Response(200, json={"permissions": permissions}))

    rows = {row.name: row for row in doctor.diagnose().checks}

    row = rows["merger:app"]
    assert row.ok is ok
    assert words in row.detail
    assert TOKEN not in row.detail
    assert all(call.request.method == "GET" for call in http.calls)


def test_no_merger_no_row_and_no_call(fake: Prefect, http: respx.MockRouter) -> None:
    rows = {row.name for row in doctor.diagnose().checks}
    assert not any(name.startswith("merger:") for name in rows)
    assert not any(call.request.url.path == "/user" for call in http.calls)


READ_ONLY_MERGER = """
[publishers.github]
type = "github"
read_token = "env:DOCTOR_TEST_TOKEN"

[projects.app]
repo = "https://github.com/example-org/app.git"
publisher = "github"
base_branch = "stage"
merger = { enabled = true, dry_run = DRY }
"""


@pytest.mark.parametrize("dry", [True, False])
def test_merger_with_only_a_read_token_is_fine_for_a_dry_run_only(
    fake: Prefect,
    http: respx.MockRouter,
    config_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    dry: bool,
) -> None:
    config_file.write_text(READ_ONLY_MERGER.replace("DRY", str(dry).lower()), encoding="utf-8")
    reads: list[str] = []

    def checked(publisher: PublisherConfig, repo: RepoRef, settings: MergerConfig) -> CheckResult:
        reads.append(repo.url)
        return CheckResult(ok=True, detail="reads open pull requests, base head")

    monkeypatch.setattr(doctor, "check_merger_reads", checked)

    rows = {row.name: row for row in doctor.diagnose().checks}

    assert reads == ["https://github.com/example-org/app.git"]
    assert rows["merger:app:reads"].ok is True
    row = rows["merger:app"]
    if dry:
        assert row.ok is True
        assert "dry run" in row.detail
    else:
        assert row.ok is False
        assert "only a read_token" in row.detail
        assert row.hard is True
    assert not any(call.request.url.path == "/user" for call in http.calls)


REPO_REF = RepoRef(url="https://github.com/example-org/app.git", base_branch="stage")
READ_ONLY = PublisherConfig(type="github", read_token="env:DOCTOR_TEST_TOKEN")  # noqa: S106


def _forge() -> FakeForge:
    forge = FakeForge()
    forge.seed_branch(REPO_REF, "stage")
    forge.seed_branch(REPO_REF, "torca/1-fix/r1")
    forge.open_pull_request(
        PublishRequest(repo=REPO_REF, branch="torca/1-fix/r1", base="stage", title="Fix 1")
    )
    return forge


@pytest.mark.parametrize("hold", [False, True])
def test_merger_reads_of_a_dry_run(hold: bool) -> None:
    forge = _forge()
    settings = MergerConfig(dry_run=True, hold_paths=["db/**"] if hold else [])

    result = doctor.check_merger_reads(READ_ONLY, REPO_REF, settings, forge)  # type: ignore[arg-type]

    assert result.ok is True, result.detail
    wanted = ["open_pulls", "merged_pull", *(["pull_files"] if hold else [])]
    assert [n for n in forge.names() if n in wanted] == wanted
    assert not any(n in ("merge_at", "merge", "retarget", "delete_branch") for n in forge.names())


def test_merger_reads_that_fail_say_why() -> None:
    forge = _forge()
    forge.auth_ok = False

    result = doctor.check_merger_reads(READ_ONLY, REPO_REF, MergerConfig(), forge)  # type: ignore[arg-type]

    assert result.ok is False
    assert "a dry run cannot read" in result.detail
