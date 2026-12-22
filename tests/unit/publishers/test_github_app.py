"""GitHub App authentication (R2-GHAPP): JWT, installation lookup, token cache, manifest."""

from __future__ import annotations

import base64
import contextlib
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from pydantic import ValidationError

from tests.support.github_api import GithubEmulator, github_api
from torca.codestore import CodeStore
from torca.config.schema import PublisherConfig, TorcaConfig, TrackerConfig
from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control.promote import promote_target
from torca.control.repos import _token as repos_token
from torca.core.code_refresh import BaseRefresher
from torca.doctor import check_app
from torca.plugins import PublisherAuthError, PublisherError, PublishRequest, TrackerError
from torca.publishers.github import GithubPublisher, origin_auth
from torca.publishers.github_app import (
    APP_PERMISSIONS,
    CONTEXT_PERMISSIONS,
    JWT_LIFETIME_S,
    JWT_SKEW_S,
    LEND_MIN_LIFE_S,
    PROJECT_PERMISSIONS,
    AppNotInstalled,
    GithubApp,
    app_jwt,
    app_manifest,
)
from torca.redact import Redactor
from torca.trackers.github_api import GithubIssuesApi

__all__ = ["github_api"]

API = "https://api.github.com"
APP_ID = 4242
NOW = 1_800_000_000.0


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


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> float:
        return self.now


def make_app(key_file: Path, **kwargs: Any) -> GithubApp:
    return GithubApp(app_id=APP_ID, private_key=f"file:{key_file}", client=httpx.Client(), **kwargs)


def _part(token: str, index: int) -> dict[str, Any]:
    raw = token.split(".")[index]
    data: dict[str, Any] = json.loads(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)))
    return data


# ---------------------------------------------------------------------------------------- JWT


def test_jwt_claims_and_signature(pem: str) -> None:
    token = app_jwt(APP_ID, pem, NOW)
    assert _part(token, 0) == {"alg": "RS256", "typ": "JWT"}
    claims = _part(token, 1)
    assert claims == {"iat": int(NOW) - JWT_SKEW_S, "exp": int(NOW) + JWT_LIFETIME_S, "iss": "4242"}
    assert claims["iat"] < NOW  # clock skew allowance
    assert claims["exp"] - NOW <= 600  # GitHub refuses more than ten minutes
    head, body, sig = token.split(".")
    key = serialization.load_pem_private_key(pem.encode(), password=None)
    assert isinstance(key, rsa.RSAPrivateKey)
    key.public_key().verify(
        base64.urlsafe_b64decode(sig + "=" * (-len(sig) % 4)),
        f"{head}.{body}".encode(),
        padding.PKCS1v15(),
        hashes.SHA256(),
    )


def test_bad_key_is_an_auth_error_without_the_key(tmp_path: Path) -> None:
    path = tmp_path / "bad.pem"
    path.write_text(
        "-----BEGIN PRIVATE KEY-----\nnot-a-key-SECRETPART\n-----END PRIVATE KEY-----\n"
    )
    path.chmod(0o600)
    with pytest.raises(PublisherAuthError) as info:
        make_app(path).jwt()
    assert "SECRETPART" not in str(info.value)


# -------------------------------------------------------------------- installation and tokens


@pytest.fixture
def api() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{API}/app").respond(
            200, json={"slug": "torca-gh", "html_url": "https://github.com/apps/torca-gh"}
        )
        router.get(f"{API}/users/example-org/installation").respond(200, json={"id": 11})
        router.get(f"{API}/users/other-org/installation").respond(404, json={})
        yield router


def _token_route(router: respx.MockRouter, expires: datetime) -> respx.Route:
    counter = iter(range(1, 100))

    def answer(request: httpx.Request) -> httpx.Response:
        n = next(counter)
        return httpx.Response(
            201,
            json={
                "token": f"ghs_installation{n:04d}" + "x" * 20,
                "expires_at": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "permissions": {"contents": "write", "pull_requests": "write"},
            },
        )

    return router.post(f"{API}/app/installations/11/access_tokens").mock(side_effect=answer)


def test_installation_cached_per_owner(api: respx.MockRouter, key_file: Path) -> None:
    route = _token_route(api, datetime.fromtimestamp(NOW, UTC) + timedelta(hours=1))
    app = make_app(key_file, clock=Clock())
    app.token("example-org", "app")
    app.token("example-org", "web")
    lookups = [c for c in api.calls if c.request.url.path.startswith("/users/")]
    assert len(lookups) == 1
    bodies = [json.loads(c.request.content) for c in route.calls]
    assert bodies == [{"repositories": ["app"]}, {"repositories": ["web"]}]  # one repo each
    jwt = lookups[0].request.headers["Authorization"].removeprefix("Bearer ")
    assert _part(jwt, 1)["iss"] == str(APP_ID)


def test_token_cached_until_five_minutes_before_expiry(
    api: respx.MockRouter, key_file: Path
) -> None:
    route = _token_route(api, datetime.fromtimestamp(NOW, UTC) + timedelta(hours=1))
    clock = Clock()
    app = make_app(key_file, clock=clock)
    first = app.token("example-org", "app")
    clock.now = NOW + 54 * 60
    assert app.token("example-org", "app") is first
    assert route.call_count == 1
    clock.now = NOW + 55 * 60  # 5 min before expiry
    second = app.token("example-org", "app")
    assert route.call_count == 2
    assert second.get_secret_value() != first.get_secret_value()


def test_reduced_permission_sets_have_their_own_cache(
    api: respx.MockRouter, key_file: Path
) -> None:
    """GH-LEASE: a lent token never stands in for a full one, nor read for write."""
    route = _token_route(api, datetime.fromtimestamp(NOW, UTC) + timedelta(hours=1))
    app = make_app(key_file, clock=Clock())
    full = app.token("example-org", "app")
    write, _ = app.lend("example-org", "app", PROJECT_PERMISSIONS)
    read, _ = app.lend("example-org", "app", CONTEXT_PERMISSIONS)
    values = {t.get_secret_value() for t in (full, write, read)}
    assert len(values) == 3
    bodies = [json.loads(call.request.content) for call in route.calls]
    assert bodies == [
        {"repositories": ["app"]},
        {"repositories": ["app"], "permissions": dict(PROJECT_PERMISSIONS)},
        {"repositories": ["app"], "permissions": dict(CONTEXT_PERMISSIONS)},
    ]
    # Each set is reused from its own entry.
    assert app.lend("example-org", "app", CONTEXT_PERMISSIONS)[0] is read
    assert app.lend("example-org", "app", dict(PROJECT_PERMISSIONS))[0] is write
    assert app.token("example-org", "app") is full
    assert route.call_count == 3


def test_lent_tokens_have_a_quarter_hour_left(api: respx.MockRouter, key_file: Path) -> None:
    route = _token_route(api, datetime.fromtimestamp(NOW, UTC) + timedelta(hours=1))
    clock = Clock()
    app = make_app(key_file, clock=clock)
    first, expires = app.lend("example-org", "app", PROJECT_PERMISSIONS)
    assert expires == NOW + 3600
    clock.now = NOW + 44 * 60
    assert app.lend("example-org", "app", PROJECT_PERMISSIONS)[0] is first
    clock.now = NOW + 45 * 60 + 1  # under LEND_MIN_LIFE_S left: a new one
    assert app.lend("example-org", "app", PROJECT_PERMISSIONS)[0] is not first
    assert LEND_MIN_LIFE_S == 15 * 60
    assert route.call_count == 2


def test_tokens_are_registered_with_the_redactor(api: respx.MockRouter, key_file: Path) -> None:
    _token_route(api, datetime.fromtimestamp(NOW, UTC) + timedelta(hours=1))
    redactor = Redactor()
    token = make_app(key_file, clock=Clock(), redactor=redactor).token("example-org", "app")
    value = token.get_secret_value()
    assert value not in redactor.redact(f"pushed with {value}")
    assert value not in repr(token)


def test_not_installed_names_the_install_link(api: respx.MockRouter, key_file: Path) -> None:
    with pytest.raises(AppNotInstalled) as info:
        make_app(key_file, clock=Clock()).token("other-org", "app")
    assert "other-org/app" in str(info.value)
    assert "https://github.com/apps/torca-gh/installations/new" in str(info.value)


def test_rejected_jwt_is_an_auth_error(key_file: Path) -> None:
    with respx.mock() as router:
        router.get(f"{API}/users/example-org/installation").respond(401, json={})
        with pytest.raises(PublisherAuthError, match="app_id and private_key"):
            make_app(key_file).token("example-org", "app")


# ------------------------------------------------------------------------------------ manifest


def test_manifest_permissions_exactly_no_workflows() -> None:
    manifest = app_manifest("torca-gh", redirect_url="http://127.0.0.1:4210/callback")
    assert manifest["default_permissions"] == {
        "contents": "write",
        "pull_requests": "write",
        "issues": "write",
        "metadata": "read",
    }
    assert "workflows" not in json.dumps(manifest)
    assert manifest["public"] is False
    assert manifest["default_events"] == []
    assert manifest["redirect_url"] == "http://127.0.0.1:4210/callback"
    assert dict(APP_PERMISSIONS) == manifest["default_permissions"]


# -------------------------------------------------------------------------------------- config


def _publisher(**fields: Any) -> PublisherConfig:
    return PublisherConfig.model_validate({"type": "github", **fields})


def test_config_app_auth() -> None:
    cfg = _publisher(auth="app", app_id=7, private_key="file:/k.pem")
    assert (cfg.auth, cfg.app_id, cfg.private_key) == ("app", 7, "file:/k.pem")
    assert _publisher(token="env:T").auth == "token"  # noqa: S106 - a reference


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"auth": "app", "private_key": "file:/k.pem"}, "needs app_id"),
        ({"auth": "app", "app_id": 7}, "needs private_key"),
        (
            {"auth": "app", "app_id": 7, "private_key": "file:/k", "token": "env:T"},
            "takes no token",
        ),
        ({"app_id": 7, "private_key": "file:/k.pem"}, 'need auth = "app"'),
        ({"auth": "app", "app_id": 7, "private_key": "-----BEGIN"}, "secret reference"),
        ({"auth": "jwt"}, "auth"),
    ],
)
def test_config_app_auth_rejected(fields: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _publisher(**fields)


def test_config_repos_publisher_takes_no_app() -> None:
    with pytest.raises(ValidationError, match="takes no auth"):
        PublisherConfig.model_validate({"type": "repos", "auth": "app"})


def test_config_app_publisher_may_be_a_projects_own_publisher() -> None:
    cfg = TorcaConfig.model_validate(
        {
            "publishers": {
                "gh": {"type": "github", "auth": "app", "app_id": 7, "private_key": "file:/k"}
            },
            "projects": {"app": {"repo": "https://github.com/example-org/app", "publisher": "gh"}},
        }
    )
    assert cfg.projects["app"].publisher == "gh"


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
    assert cfg.token == ""
    with pytest.raises(ValidationError, match="needs repos and token"):
        TrackerConfig.model_validate({"type": "github_issues"})


# ---------------------------------------------------------------- with the GitHub API emulator


@pytest.fixture
def emulator(github_api: GithubEmulator, pem: str) -> GithubEmulator:
    github_api.add_repo("example-org/app", private=True)
    github_api.add_repo("example-org/secret", private=True)
    github_api.add_repo("other-org/app", private=True)
    github_api.add_app(APP_ID, pem, slug="torca-gh")
    github_api.install_app(APP_ID, "example-org", repos=["app"])
    return github_api


REPO = RepoRef(url="https://github.com/example-org/app", base_branch="main")


def _publisher_for(key_file: Path) -> GithubPublisher:
    return GithubPublisher(app=make_app(key_file))


def test_publish_with_app_opens_pr_with_installation_token(
    emulator: GithubEmulator, key_file: Path
) -> None:
    publisher = _publisher_for(key_file)
    token = publisher.git_auth(REPO)
    assert token is not None
    assert token.get_secret_value() == emulator.minted[0]
    req = PublishRequest(repo=REPO, branch="torca/1", base="main", title="One", labels=["agent"])
    url = publisher.open_pull_request(req)
    assert url.endswith("/example-org/app/pull/1")
    assert publisher.pr_state(REPO, "torca/1") == "open"
    assert len(emulator.minted) == 1  # cached
    assert publisher.healthcheck(REPO).ok
    assert publisher.healthcheck().detail == "GitHub App torca-gh is valid"


@pytest.mark.parametrize(
    "read",
    [
        lambda p: p.base_head(REPO, "main"),
        lambda p: p.merge_check(REPO, "torca/1", "main"),
        lambda p: p.landed(REPO, "torca/1", "main"),
        lambda p: p.landed_commit(REPO, "a" * 40, "main"),
    ],
    ids=["base_head", "merge_check", "landed", "landed_commit"],
)
def test_landing_reads_use_the_app_token(
    emulator: GithubEmulator,
    key_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    read: Callable[[GithubPublisher], object],
) -> None:
    """A publisher with an app has no read token of its own."""
    publisher = _publisher_for(key_file)
    used: list[str] = []

    def request(method: str, path: str, secret: SecretValue, **kwargs: object) -> None:
        used.append(secret.get_secret_value())
        raise PublisherError("stop")

    monkeypatch.setattr(publisher, "_request", request)
    with contextlib.suppress(PublisherError):
        read(publisher)
    assert used[:1] == emulator.minted[:1] != []


def test_repo_not_selected_gives_install_link(emulator: GithubEmulator, key_file: Path) -> None:
    publisher = _publisher_for(key_file)
    other = RepoRef(url="https://github.com/example-org/secret", base_branch="main")
    with pytest.raises(
        AppNotInstalled, match=r"example-org/secret.*apps/torca-gh/installations/new"
    ):
        publisher.find_pr(other, "torca/1")
    owner = RepoRef(url="https://github.com/other-org/app", base_branch="main")
    result = publisher.healthcheck(owner)
    assert not result.ok
    assert "not installed on other-org/app" in result.detail


def test_token_scoped_to_one_repo(emulator: GithubEmulator, key_file: Path) -> None:
    emulator.install_app(APP_ID, "example-org")  # now all repositories
    app = make_app(key_file)
    token = app.token("example-org", "app").get_secret_value()
    seen = httpx.get(
        f"{API}/repos/example-org/secret", headers={"Authorization": f"Bearer {token}"}
    )
    assert seen.status_code == 404


def test_promote_target_with_app(emulator: GithubEmulator, key_file: Path, tmp_path: Path) -> None:
    config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": "a1b2c3d4", "data_dir": str(tmp_path / "data")},
            "publishers": {
                "repos": {"type": "repos"},
                "gh": {
                    "type": "github",
                    "auth": "app",
                    "app_id": APP_ID,
                    "private_key": f"file:{key_file}",
                },
            },
            "projects": {
                "app": {
                    "repo": "https://github.com/example-org/app",
                    "publisher": "repos",
                    "promote_via": "gh",
                }
            },
        }
    )
    target = promote_target(config, "app")
    token = target.forge.git_auth(target.forge_repo)
    assert token is not None
    assert token.get_secret_value() in emulator.minted
    req = PublishRequest(repo=target.forge_repo, branch="torca/2", base="main", title="Two")
    assert target.forge.open_pull_request(req).endswith("/pull/1")


def test_issues_feeder_with_app(emulator: GithubEmulator, key_file: Path) -> None:
    emulator.add_issue("example-org/app", title="Fix it", labels=["agent"])
    api = GithubIssuesApi(token="", app=make_app(key_file))
    assert [i.title for i in api.list_issues("example-org/app", "agent")] == ["Fix it"]
    with pytest.raises(TrackerError, match="not installed on other-org/app"):
        api.list_issues("other-org/app", "agent")


def test_doctor_names_repos_without_the_app(emulator: GithubEmulator, key_file: Path) -> None:
    cfg = _publisher(auth="app", app_id=APP_ID, private_key=f"file:{key_file}")
    urls = ["https://github.com/example-org/app", "https://github.com/other-org/app"]
    result = check_app(cfg, urls, app=make_app(key_file))
    assert not result.ok
    assert "example-org/app: app token" in result.detail
    assert "app not installed on other-org/app" in result.detail
    assert "https://github.com/apps/torca-gh/installations/new" in result.detail
    assert check_app(cfg, urls[:1], app=make_app(key_file)).ok


def _app_promote_config(key_file: Path, tmp_path: Path) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "a1b2c3d4", "data_dir": str(tmp_path / "data")},
            "repos": {"path": str(tmp_path / "repos")},
            "publishers": {
                "repos": {"type": "repos"},
                "gh": {
                    "type": "github",
                    "auth": "app",
                    "app_id": APP_ID,
                    "private_key": f"file:{key_file}",
                },
            },
            "projects": {
                "app": {
                    "repo": "https://github.com/example-org/app",
                    "publisher": "repos",
                    "promote_via": "gh",
                }
            },
        }
    )


class _FetchStore:
    """A code store that records the token each base fetch gets."""

    def __init__(self) -> None:
        self.tokens: list[SecretValue | None] = []

    def ensure_entry(self, *_: Any, **__: Any) -> None:
        pass

    def refresh_base(self, _name: str, _base: str, token: SecretValue | None = None) -> str:
        self.tokens.append(token)
        return "0" * 40


def test_base_refresh_with_app_promote_via_uses_installation_token(
    emulator: GithubEmulator, key_file: Path, tmp_path: Path
) -> None:
    config = _app_promote_config(key_file, tmp_path)
    store = _FetchStore()
    result = BaseRefresher(config, cast("CodeStore", store)).refresh("app")
    assert result.ok, result.reason
    [token] = store.tokens
    assert token is not None
    assert token.get_secret_value() in emulator.minted


def test_repos_fetch_token_with_app_promote_via(
    emulator: GithubEmulator, key_file: Path, tmp_path: Path
) -> None:
    config = _app_promote_config(key_file, tmp_path)
    token = repos_token(config, config.projects["app"])
    assert token is not None
    assert token.get_secret_value() in emulator.minted


def test_origin_auth_without_app() -> None:
    repo = RepoRef(url="https://github.com/example-org/app", base_branch="main")
    assert origin_auth(None, repo) is None
    assert origin_auth(_publisher(), repo) is None
    tokens = {"token": "env:GH_W", "read_token": "env:GH_R"}
    token = origin_auth(_publisher(**tokens), repo, _Env())
    assert token is not None
    assert token.get_secret_value() == "read"


class _Env(SecretResolver):
    def resolve(self, ref: str) -> SecretValue:
        return SecretValue({"env:GH_R": "read", "env:GH_W": "write"}[ref], ref)
