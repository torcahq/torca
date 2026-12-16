"""The ``forge_tokens`` check of ``torca worker check``."""

import logging
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest
import respx

from torca.config.schema import HostConfig
from torca.config.secrets import SecretResolver
from torca.host.checks import HostCheck, accepting, forge_tokens
from torca.redact import Redactor

API = "https://api.github.com/repos/"
ONE = "ghp_FAKE" + "1" * 36
TWO = "ghp_FAKE" + "2" * 36


def cfg(repos: list[str], secrets: dict[str, str] | None = None) -> HostConfig:
    refs = {"github_token": "env:ONE"} if secrets is None else secrets
    return HostConfig.model_validate({"name": "h1", "allowed_repos": repos, "secrets": refs})


def check(host: HostConfig, **environ: str) -> HostCheck:
    env = {"ONE": ONE, "TWO": TWO} | environ
    return forge_tokens(host, resolver=SecretResolver(environ=env, redactor=Redactor()))


def test_forge_tokens_all_readable(respx_mock: respx.MockRouter) -> None:
    first = respx_mock.get(API + "example-org/app").respond(200)
    second = respx_mock.get(API + "example-org/api").respond(200)
    result = check(cfg(["example-org/app", "https://github.com/Example-Org/api.git"]))
    assert result.ok
    assert not result.hard
    assert result.detail == (
        "example-org/app: readable with github_token; example-org/api: readable with github_token"
    )
    assert first.calls.last.request.headers["authorization"] == f"Bearer {ONE}"
    assert first.calls.last.request.extensions["timeout"]["read"] == 5.0
    assert second.call_count == 1


def test_forge_tokens_one_repo_unreadable_warns(respx_mock: respx.MockRouter) -> None:
    respx_mock.get(API + "example-org/app").respond(200)
    respx_mock.get(API + "example-org/secret").respond(404)
    result = check(cfg(["example-org/app", "example-org/secret"]))
    assert not result.ok
    assert not result.hard
    assert accepting([result])
    assert "example-org/secret: no token can read it" in result.detail


def test_forge_tokens_picks_secret_per_owner(respx_mock: respx.MockRouter) -> None:
    def only(token: str) -> Callable[[httpx.Request], httpx.Response]:
        def answer(request: httpx.Request) -> httpx.Response:
            ok = request.headers["authorization"] == f"Bearer {token}"
            return httpx.Response(200 if ok else 404)

        return answer

    respx_mock.get(API + "example-org/app").mock(side_effect=only(ONE))
    respx_mock.get(API + "other-org/app").mock(side_effect=only(TWO))
    secrets = {"github": "env:ONE", "github-other": "env:TWO", "gone": "env:MISSING"}
    result = check(cfg(["example-org/app", "other-org/app"], secrets))
    assert result.ok
    assert result.detail == (
        "example-org/app: readable with github; other-org/app: readable with github-other"
    )


@pytest.mark.parametrize(
    "failure",
    [httpx.ConnectError("refused"), httpx.ReadTimeout("slow"), httpx.Response(503)],
)
def test_forge_tokens_network_error_warns(
    respx_mock: respx.MockRouter, failure: Exception | httpx.Response
) -> None:
    route = respx_mock.get(API + "example-org/app")
    if isinstance(failure, httpx.Response):
        route.mock(return_value=failure)
    else:
        route.mock(side_effect=failure)
    result = check(cfg(["example-org/app"]))
    assert not result.ok
    assert not result.hard
    assert result.detail.startswith("could not reach GitHub")


def test_forge_tokens_never_prints_token(
    respx_mock: respx.MockRouter,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    caplog.set_level(logging.DEBUG)
    respx_mock.get(API + "example-org/app").mock(side_effect=httpx.ConnectError(f"bad {ONE}"))
    results = [check(cfg(["example-org/app"]))]
    respx_mock.get(API + "example-org/app").respond(401, text=f"bad {ONE}")
    results.append(check(cfg(["example-org/app"])))
    # A value that cannot go into a header is skipped, not quoted in an error.
    results.append(check(cfg(["example-org/app"]), ONE=f"{ONE}\nsecond-line"))
    out = capsys.readouterr()
    seen = "".join(r.detail for r in results) + caplog.text + out.out + out.err
    assert "FAKE" not in seen


def test_forge_tokens_skips_local_paths(tmp_path: Path, respx_mock: respx.MockRouter) -> None:
    repos = [
        str(tmp_path / "repo.git"),
        "~/repo",
        f"file://{tmp_path}/repo",
        "https://example.org/example-org/app",
        "example-org/..",
    ]
    result = check(cfg(repos))
    assert result.ok
    assert result.detail == "nothing to check"
    assert not respx_mock.calls


@pytest.mark.parametrize(("repos", "secrets"), [([], None), (["example-org/app"], {})])
def test_forge_tokens_nothing_to_check(
    respx_mock: respx.MockRouter, repos: list[str], secrets: dict[str, str] | None
) -> None:
    result = check(cfg(repos, secrets))
    assert result.ok
    assert result.detail == "nothing to check"
    assert not respx_mock.calls


def test_forge_tokens_sends_only_github_secrets(respx_mock: respx.MockRouter) -> None:
    route = respx_mock.get(API + "example-org/app").respond(200)
    result = check(cfg(["example-org/app"], {"github-example": "env:ONE", "mail": "env:TWO"}))
    assert result.ok
    sent = [call.request.headers["authorization"] for call in route.calls]
    assert sent == [f"Bearer {ONE}"]
