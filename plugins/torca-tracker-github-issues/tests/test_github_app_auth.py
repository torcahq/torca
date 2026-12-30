"""The ``github_issues`` tracker with ``auth = "app"``: keys, and a client that mints its token."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import ValidationError
from torca_tracker_github_issues.api import GithubIssuesApi

from tests.support.github_api import GithubEmulator, github_api
from torca.config.schema import TrackerConfig
from torca.plugins import TrackerError
from torca.publishers.github_app import GithubApp

__all__ = ["github_api"]

APP_ID = 4242


@pytest.fixture(scope="module")
def pem() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


@pytest.fixture
def key_file(tmp_path: Path, pem: str) -> Path:
    path = tmp_path / "app.pem"
    path.write_text(pem)
    path.chmod(0o600)
    return path


@pytest.fixture
def emulator(github_api: GithubEmulator, pem: str) -> GithubEmulator:
    github_api.add_repo("example-org/app", private=True)
    github_api.add_repo("other-org/app", private=True)
    github_api.add_app(APP_ID, pem, slug="torca-gh")
    github_api.install_app(APP_ID, "example-org", repos=["app"])
    return github_api


def test_config_tracker_app_auth() -> None:
    cfg = TrackerConfig.model_validate(
        {
            "type": "github_issues",
            "repos": ["example-org/app"],
            "auth": "app",
            "app_id": 7,
            "private_key": "file:/k",
        }
    )
    assert cfg.plugin_config is not None
    assert cfg.plugin_config.model_dump()["token"] == ""
    with pytest.raises(ValidationError, match="needs repos and token"):
        TrackerConfig.model_validate({"type": "github_issues"})


def test_issues_feeder_with_app(emulator: GithubEmulator, key_file: Path) -> None:
    emulator.add_issue("example-org/app", title="Fix it", labels=["agent"])
    app = GithubApp(app_id=APP_ID, private_key=f"file:{key_file}", client=httpx.Client())
    api = GithubIssuesApi(token="", app=app)
    assert [i.title for i in api.list_issues("example-org/app", "agent")] == ["Fix it"]
    with pytest.raises(TrackerError, match="not installed on other-org/app"):
        api.list_issues("other-org/app", "agent")
