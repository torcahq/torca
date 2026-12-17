"""``torca connect github --app``: the app manifest flow."""

from __future__ import annotations

import html
import json
import re
import stat
import threading
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from typer.testing import CliRunner, Result

from tests.support.github_api import GithubEmulator, github_api
from torca.cli.main import app
from torca.config.load import load_config
from torca.control.connect import ManifestCallback
from torca.core.reconcile import bridge_publisher

__all__ = ["github_api"]

CODE = "abc123code"


@pytest.fixture(scope="module")
def pem() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


def run(*args: str) -> Result:
    return CliRunner().invoke(app, ["connect", "github", "--app", *args])


def test_app_with_code_stores_key_and_table(
    config_folder: Path, github_api: GithubEmulator, pem: str
) -> None:
    github_api.add_manifest_code(CODE, 99, pem, slug="torca-gh")
    result = run("--code", CODE, "--json")
    assert result.exit_code == 0, result.output
    key = config_folder / "secrets" / "github-app-gh.pem"
    view = json.loads(result.stdout)
    assert view == {
        "name": "gh",
        "app_id": 99,
        "slug": "torca-gh",
        "secret_path": str(key),
        "install_url": "https://github.com/apps/torca-gh/installations/new",
        "warnings": [],
    }
    assert key.read_text().strip() == pem.strip()
    assert stat.S_IMODE(key.stat().st_mode) == 0o600
    assert "PRIVATE KEY" not in result.output
    toml = (config_folder / "torca.toml").read_text()
    assert "PRIVATE KEY" not in toml
    cfg = load_config().publishers["gh"]
    assert (cfg.type, cfg.auth, cfg.app_id, cfg.private_key) == ("github", "app", 99, f"file:{key}")
    assert bridge_publisher(load_config(), "gh") is not None


def test_app_text_output_prints_install_link(
    config_folder: Path, github_api: GithubEmulator, pem: str
) -> None:
    github_api.add_manifest_code(CODE, 99, pem, slug="torca-gh")
    result = run("--code", CODE)
    assert result.exit_code == 0, result.output
    assert "https://github.com/apps/torca-gh/installations/new" in result.stdout


def test_app_refuses_existing_table_before_github(
    config_folder: Path, github_api: GithubEmulator
) -> None:
    (config_folder / "torca.toml").write_text('[publishers.gh]\ntype = "github"\n')
    result = run("--code", CODE)
    assert result.exit_code == 5, result.output
    assert github_api.requests == []


def test_app_bad_code_writes_nothing(config_folder: Path, github_api: GithubEmulator) -> None:
    result = run("--code", "used-code")
    assert result.exit_code == 4, result.output
    assert not (config_folder / "secrets").exists()
    assert not (config_folder / "torca.toml").exists()


def test_app_rejects_token_options(config_folder: Path) -> None:
    assert run("--token-stdin").exit_code == 2


def test_manifest_callback_serves_form_and_takes_matching_code() -> None:
    callback = ManifestCallback("torca-gh", org="example-org")
    found: list[str] = []
    thread = threading.Thread(target=lambda: found.append(callback.wait(timeout_s=10)))
    thread.start()
    try:
        page = httpx.get(callback.url).text
        assert (
            'action="https://github.com/organizations/example-org/settings/apps/new?state=' in page
        )
        manifest = json.loads(html.unescape(re.search(r'name="manifest" value="([^"]*)"', page)[1]))  # type: ignore[index]
        assert manifest["redirect_url"] == f"{callback.url}callback"
        assert "workflows" not in manifest["default_permissions"]
        wrong = httpx.get(f"{callback.url}callback", params={"code": "x", "state": "nope"})
        assert wrong.status_code == 400
        ok = httpx.get(f"{callback.url}callback", params={"code": CODE, "state": callback.state})
        assert ok.status_code == 200
    finally:
        thread.join(timeout=10)
    assert found == [CODE]
