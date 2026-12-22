"""PUBLISH-RATE-LIMIT: GitHub's "not now" is PublisherUnavailable, never a missing right."""

from pathlib import Path

import httpx
import pytest
import respx

from torca.config.schema import HostConfig
from torca.config.secrets import SecretResolver
from torca.contracts.jobspec import RepoRef
from torca.core.outage import is_outage
from torca.host.checks import forge_tokens
from torca.plugins import PublisherAuthError, PublisherError, PublisherUnavailable
from torca.publishers.github import GithubPublisher
from torca.publishers.github_limits import SECONDARY_WAIT_S
from torca.redact import Redactor

API = "https://api.github.com"
PULLS = f"{API}/repos/acme/web/pulls"
REPO = RepoRef(url="https://github.com/acme/web.git", base_branch="main")
BRANCH = "torca/42-fix-login/r1"
NOW = 1_800_000_000.0
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"


@pytest.fixture
def pub(tmp_path: Path) -> GithubPublisher:
    secret = tmp_path / "token"
    secret.write_text(TOKEN + "\n")
    secret.chmod(0o600)
    return GithubPublisher(token=f"file:{secret}", clock=lambda: NOW)


def limit(status: int = 403, /, **headers: str) -> httpx.Response:
    return httpx.Response(
        status,
        headers=headers,
        json={"message": "API rate limit exceeded for installation ID 1."},
    )


def unavailable(pub: GithubPublisher) -> PublisherUnavailable:
    with pytest.raises(PublisherUnavailable) as e:
        pub.find_pr(REPO, BRANCH)
    return e.value


@respx.mock
def test_used_up_limit_waits_for_the_reset(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(
        return_value=limit(
            **{"x-ratelimit-remaining": "0", "x-ratelimit-reset": str(int(NOW) + 600)}
        )
    )
    err = unavailable(pub)
    assert err.retry_after_s == 600
    assert "GitHub answered 403 for GET /repos/acme/web/pulls" in str(err)
    assert "rate limit" in str(err)
    assert is_outage(err)


@respx.mock
def test_used_up_limit_on_429_and_a_past_reset(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(
        return_value=limit(429, **{"x-ratelimit-remaining": "0", "x-ratelimit-reset": "5"})
    )
    assert unavailable(pub).retry_after_s == 0


@respx.mock
@pytest.mark.parametrize("status", [403, 429])
def test_secondary_limit_uses_retry_after(pub: GithubPublisher, status: int) -> None:
    respx.get(PULLS).mock(return_value=limit(status, **{"retry-after": "42"}))
    assert unavailable(pub).retry_after_s == 42


@respx.mock
def test_retry_after_as_a_date(pub: GithubPublisher) -> None:
    # NOW + 90 s as an HTTP date.
    respx.get(PULLS).mock(
        return_value=limit(429, **{"retry-after": "Fri, 15 Jan 2027 08:01:30 GMT"})
    )
    assert unavailable(pub).retry_after_s == 90


@respx.mock
def test_secondary_limit_without_a_time_waits_a_minute(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(
        return_value=httpx.Response(
            403, json={"message": "You have exceeded a secondary rate limit."}
        )
    )
    assert unavailable(pub).retry_after_s == SECONDARY_WAIT_S


@respx.mock
def test_server_error_names_no_time(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(return_value=httpx.Response(502, text="Bad Gateway"))
    err = unavailable(pub)
    assert err.retry_after_s is None
    assert "GitHub answered 502" in str(err)
    assert is_outage(err)


@respx.mock
def test_unreachable_is_unavailable(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(side_effect=httpx.ConnectError("boom"))
    err = unavailable(pub)
    assert err.retry_after_s is None
    assert "unreachable" in str(err)


@respx.mock
@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(401, json={"message": "Bad credentials"}),
        httpx.Response(403, json={"message": "Resource not accessible by integration"}),
        httpx.Response(403, headers={"x-ratelimit-remaining": "17"}, json={"message": "nope"}),
    ],
)
def test_rejected_token_stays_an_auth_error(pub: GithubPublisher, answer: httpx.Response) -> None:
    respx.get(PULLS).mock(return_value=answer)
    with pytest.raises(PublisherAuthError) as e:
        pub.find_pr(REPO, BRANCH)
    assert not isinstance(e.value, PublisherUnavailable)


@respx.mock
def test_refused_request_stays_a_plain_error(pub: GithubPublisher) -> None:
    respx.get(PULLS).mock(return_value=httpx.Response(404, json={"message": "Not Found"}))
    with pytest.raises(PublisherError) as e:
        pub.find_pr(REPO, BRANCH)
    assert type(e.value) is PublisherError


@respx.mock
def test_merge_on_a_used_up_limit_is_not_denied(pub: GithubPublisher) -> None:
    respx.put(f"{PULLS}/7/merge").mock(
        return_value=limit(
            **{"x-ratelimit-remaining": "0", "x-ratelimit-reset": str(int(NOW) + 60)}
        )
    )
    with pytest.raises(PublisherUnavailable):
        pub.merge(REPO, "https://github.com/acme/web/pull/7", "squash")


@respx.mock
def test_merge_denied_stays_denied(pub: GithubPublisher) -> None:
    respx.put(f"{PULLS}/7/merge").mock(
        return_value=httpx.Response(403, json={"message": "Must have admin rights"})
    )
    result = pub.merge(REPO, "https://github.com/acme/web/pull/7", "squash")
    assert (result.merged, result.reason) == (False, "denied")


@respx.mock
def test_healthcheck_on_a_used_up_limit_names_the_limit(pub: GithubPublisher) -> None:
    respx.get(f"{API}/user").mock(
        return_value=limit(
            **{"x-ratelimit-remaining": "0", "x-ratelimit-reset": str(int(NOW) + 60)}
        )
    )
    result = pub.healthcheck(REPO)
    assert not result.ok
    assert "rate limit" in result.detail
    assert "cannot push" not in result.detail


@respx.mock
def test_forge_tokens_secondary_limit_is_not_unreadable() -> None:
    respx.get(f"{API}/repos/example-org/app").mock(
        return_value=httpx.Response(
            403, headers={"retry-after": "60"}, json={"message": "secondary rate limit"}
        )
    )
    host = HostConfig.model_validate(
        {"name": "h1", "allowed_repos": ["example-org/app"], "secrets": {"github_token": "env:T"}}
    )
    result = forge_tokens(host, resolver=SecretResolver(environ={"T": TOKEN}, redactor=Redactor()))
    assert not result.ok
    assert result.detail == "could not reach GitHub (HTTP 403)"
