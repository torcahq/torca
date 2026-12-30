"""GH-LEASE in the configuration: the JobSpec flag, ``worker check`` and ``doctor``."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
import respx

from torca import doctor
from torca.config.resolve import resolve_job
from torca.config.schema import HostConfig, TorcaConfig
from torca.config.secrets import SecretResolver
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.host.checks import forge_tokens
from torca.model import WorkItem
from torca.plugins import CheckResult
from torca.redact import Redactor

REPO = "https://github.com/example-org/app.git"
KEY = "file:/srv/secrets/github-app-gh.pem"
NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _no_data_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TORCA_DATA_DIR", raising=False)


def make_cfg(publisher: str = "gh", **extra: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "projects": {
                "app": {
                    "repo": REPO,
                    "publisher": publisher,
                    "context_repos": [
                        {"url": "https://github.com/example-org/docs", "dest": "ctx/docs"},
                        {"url": "https://git.example.org/team/notes.git", "dest": "ctx/notes"},
                    ],
                }
            },
            "publishers": {
                "gh": {"type": "github", "auth": "app", "app_id": 7, "private_key": KEY},
                "tok": {"type": "github", "token": "env:GH_TOKEN"},
            },
            **extra,
        }
    )


def resolve(cfg: TorcaConfig) -> JobSpec:
    item = WorkItem(
        ref=ItemRef(tracker="tickets", id="7"),
        repo="example-org/app",
        project="app",
        title="Add a thing",
        body="Do it.",
        created_at=NOW,
        updated_at=NOW,
    )
    return resolve_job(item, "app", cfg, 1, "inst")


def test_app_publisher_jobspec_says_the_bridge_lends_and_holds_no_secret() -> None:
    spec = resolve(make_cfg("gh"))
    assert spec.publish.credentials == "bridge"
    assert spec.publish.type == "github"
    text = spec.to_json()
    assert KEY not in text
    assert "private_key" not in text
    assert "token" not in text.lower()


def test_token_publisher_jobspec_is_as_before() -> None:
    spec = resolve(make_cfg("tok"))
    assert spec.publish.credentials is None
    assert "bridge" not in spec.to_json()


def test_old_worker_and_old_spec_read_each_other() -> None:
    """The field is optional: an old spec has none, and extra fields are ignored by contract."""
    new = resolve(make_cfg("gh")).model_dump(mode="json", by_alias=True)
    old = dict(new, publish={k: v for k, v in new["publish"].items() if k != "credentials"})
    assert JobSpec.model_validate(old).publish.credentials is None
    future = dict(new, publish={**new["publish"], "unknown_later": 1})
    assert JobSpec.model_validate(future).publish.credentials == "bridge"


# ------------------------------------------------------------------------------- worker check


def host(bridge_token: str = "", secrets: dict[str, str] | None = None) -> HostConfig:
    data: dict[str, Any] = {"name": "h1", "allowed_repos": ["example-org/app"]}
    if bridge_token:
        data["bridge"] = {"api_url": "https://bridge.example.org/api", "token": bridge_token}
    if secrets is not None:
        data["secrets"] = secrets
    return HostConfig.model_validate(data)


def test_worker_without_secrets_but_with_gateway_token_is_fine() -> None:
    result = forge_tokens(host("file:/nowhere/host-token"))
    assert result.ok
    assert "the Bridge lends one per job" in result.detail


def test_worker_with_gateway_token_and_unreadable_repo_is_fine(
    respx_mock: respx.MockRouter,
) -> None:
    respx_mock.get("https://api.github.com/repos/example-org/app").respond(404)
    result = forge_tokens(
        host("file:/nowhere/host-token", {"github_token": "env:ONE"}),
        resolver=SecretResolver(environ={"ONE": "ghp_FAKE" + "1" * 36}, redactor=Redactor()),
    )
    assert result.ok
    assert "example-org/app: no token here; the Bridge lends it for app projects" in result.detail


def test_worker_without_gateway_token_still_warns(respx_mock: respx.MockRouter) -> None:
    respx_mock.get("https://api.github.com/repos/example-org/app").respond(404)
    result = forge_tokens(
        host("", {"github_token": "env:ONE"}),
        resolver=SecretResolver(environ={"ONE": "ghp_FAKE" + "1" * 36}, redactor=Redactor()),
    )
    assert not result.ok
    assert "no token can read it" in result.detail


# ------------------------------------------------------------------------------------- doctor


def test_doctor_lending_row_counts_the_test_runs_of_a_merger() -> None:
    """Jobs use a token (no lending), but the merger's test runs clone with the app."""

    def make(**merger: Any) -> TorcaConfig:
        app = {"type": "github", "auth": "app", "app_id": 7, "private_key": "file:/k"}
        project = {
            "repo": "https://github.com/example-org/app",
            "publisher": "store",
            "promote_via": "gh",
            "base_branch": "develop",
            "merger": {"publisher": "gh", **merger},
        }
        return TorcaConfig.model_validate(
            {"publishers": {"gh": app, "store": {"type": "github"}}, "projects": {"web": project}}
        )

    assert doctor.check_lending(make(enabled=False)) is None
    row = doctor.check_lending(make(enabled=True))
    assert row is not None
    assert not row.ok
    assert "web" in row.detail


def test_doctor_lending_row() -> None:
    assert doctor.check_lending(make_cfg("tok")) is None
    off = doctor.check_lending(make_cfg("gh"))
    assert off is not None
    assert not off.ok
    assert "[gateway] enabled" in off.detail
    on = doctor.check_lending(make_cfg("gh", gateway={"enabled": True}))
    assert on is not None
    assert on.ok
    assert "app" in on.detail


def test_doctor_checks_the_app_on_github_context_repos_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, list[str]] = {}

    def check(publisher: Any, repos: list[str], public: Any = None) -> CheckResult:
        seen[str(publisher.auth)] = repos
        return CheckResult(ok=True, detail="ok")

    monkeypatch.setattr(doctor, "check_publisher", check)
    rows = doctor._publisher_rows(make_cfg("gh"), {})
    assert [r.name for r in rows] == ["publisher:gh"]
    assert seen["app"] == [REPO, "https://github.com/example-org/docs"]
