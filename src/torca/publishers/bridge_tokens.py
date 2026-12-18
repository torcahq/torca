"""Worker side of GH-LEASE: borrow a job's GitHub tokens from the Bridge's gateway.

With ``publish.credentials = "bridge"`` in the JobSpec the worker holds no GitHub token. Each time
the job needs one (the clone, each context clone, the push, the pull request) it asks
``POST <gateway>/torca/v1/github-token`` with its host token, naming the job and the repository
(:mod:`torca.gateway.github_token`). A token is reused while more than :data:`REFRESH_MARGIN_S`
of its life is left, so a job that runs longer than the token's hour asks again.

The token is registered with the redactor, kept in memory only and handed to git like any other
token (the askpass helper of :mod:`torca.host.workspace`).

Errors: no answer from the Bridge (after :data:`TRIES` tries) and a refusal (``403``) are
:class:`~torca.plugins.PublisherError`, which the job reports as ``infra_failure``; an app that is
not installed on the repository is :class:`~torca.publishers.github_app.AppNotInstalled` with the
install link, which the job reports as ``auth_expired``.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from datetime import datetime

import httpx

from torca.config.secrets import SecretValue
from torca.plugins import PublisherError
from torca.publishers.github_app import AppNotInstalled
from torca.redact import Redactor, get_redactor

__all__ = ["PATH", "REFRESH_MARGIN_S", "TRIES", "BridgeTokens"]

PATH = "/torca/v1/github-token"
REFRESH_MARGIN_S = 10 * 60
"""A lent token with less life than this left is not used again; the worker asks for a new one."""
TRIES = 4
"""Attempts while the Bridge cannot be reached or answers 429 or 5xx."""
_BACKOFF_S = 2.0
_MAX_WAIT_S = 30.0


class BridgeTokens:
    """Short-lived GitHub tokens for the repositories of one job, from the Bridge. Thread-safe."""

    def __init__(
        self,
        gateway_url: str,
        gateway_token: str,
        job_key: str,
        *,
        client: httpx.Client | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        redactor: Redactor | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        self._url = gateway_url.rstrip("/") + PATH
        self._host_token = gateway_token
        self.job_key = job_key
        self._client = client or httpx.Client(timeout=timeout_s, follow_redirects=False)
        self._clock = clock
        self._sleep = sleep
        self._redactor = redactor or get_redactor()
        self._lock = threading.Lock()
        self._tokens: dict[str, tuple[SecretValue, float]] = {}

    def token(self, repo_url: str) -> SecretValue:
        """A token for ``repo_url``: the one held while it has :data:`REFRESH_MARGIN_S` left,
        else a new one from the Bridge."""
        key = repo_url.strip().casefold()
        with self._lock:
            held = self._tokens.get(key)
            if held is not None and self._clock() < held[1] - REFRESH_MARGIN_S:
                return held[0]
            value, expires_at = self._borrow(repo_url)
            self._tokens[key] = (value, expires_at)
            return value

    def _borrow(self, repo_url: str) -> tuple[SecretValue, float]:
        headers = {"Authorization": f"Bearer {self._host_token}", "User-Agent": "torca"}
        body = {"job_key": self.job_key, "repo": repo_url}
        delay = _BACKOFF_S
        problem = ""
        for attempt in range(1, TRIES + 1):
            wait = delay
            try:
                resp = self._client.post(self._url, json=body, headers=headers)
            except httpx.HTTPError as exc:
                problem = f"the Bridge's gateway cannot be reached ({type(exc).__name__})"
            else:
                status = resp.status_code
                if status == 200:
                    return self._read(resp, repo_url)
                if status == 401:
                    raise PublisherError(
                        "the Bridge's gateway refused this host's token (401); "
                        "check host.toml [bridge] token"
                    )
                if status == 403:
                    raise PublisherError(
                        f"the Bridge did not lend a GitHub token for {repo_url} to this host "
                        f"(403): the job must be running here and the repository be its own "
                        "or one of its context_repos"
                    )
                if status == 409:
                    data = _json(resp)
                    raise AppNotInstalled(
                        str(data.get("repo") or repo_url), str(data.get("install_url") or "")
                    )
                if status == 404:
                    raise PublisherError(
                        "the Bridge's gateway does not lend GitHub tokens (404); upgrade the Bridge"
                    )
                if status != 429 and status < 500:
                    raise PublisherError(f"the Bridge answered {status} for a GitHub token")
                problem = f"the Bridge answered {status} for a GitHub token"
                retry_after = resp.headers.get("retry-after", "")
                if retry_after.isdigit():
                    wait = min(float(retry_after), _MAX_WAIT_S)
            if attempt < TRIES:
                self._sleep(wait)
                delay = min(delay * 2, _MAX_WAIT_S)
        raise PublisherError(f"{problem}, {TRIES} tries")

    def _read(self, resp: httpx.Response, repo_url: str) -> tuple[SecretValue, float]:
        data = _json(resp)
        try:
            value = str(data["token"])
            expires_at = datetime.fromisoformat(str(data["expires_at"])).timestamp()
        except (KeyError, ValueError, TypeError):
            raise PublisherError(
                "the Bridge sent a GitHub token answer torca cannot read"
            ) from None
        if not value:
            raise PublisherError("the Bridge sent an empty GitHub token")
        self._redactor.register(value)
        return SecretValue(value, f"bridge-lent:{repo_url}"), expires_at


def _json(resp: httpx.Response) -> dict[str, object]:
    try:
        data = resp.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}
