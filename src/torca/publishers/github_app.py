"""GitHub App authentication for the Bridge (R2-GHAPP).

With ``auth = "app"`` the Bridge holds no personal token. It signs a short JWT with the app's
private key (a ``file:`` secret), finds the installation for the repository's owner (cached per
owner) and mints an installation token scoped to that one repository. The token is cached until
:data:`TOKEN_MARGIN_S` before it expires (GitHub gives one hour), registered with the redactor and
never written anywhere.

A token may be asked for with fewer permissions than the app has (:data:`PROJECT_PERMISSIONS`,
:data:`CONTEXT_PERMISSIONS`); each permission set has its own cache entry, so a reduced token never
stands in for a full one or the other way round. :meth:`GithubApp.lend` is what the gateway lends
to workers (``docs/github-app.md``).

:func:`app_manifest` is the JSON of GitHub's app manifest flow that ``torca connect github --app``
posts, and :func:`convert_manifest_code` turns the code GitHub sends back into the app id and key.

References: https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app
and https://docs.github.com/en/apps/sharing-github-apps/registering-a-github-app-from-a-manifest
"""

from __future__ import annotations

import base64
import json
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from urllib.parse import quote, urlsplit

import httpx

from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.plugins import PublisherAuthError, PublisherError, PublisherUnavailable
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.github_limits import unavailable
from torca.redact import Redactor, get_redactor

__all__ = [
    "APP_PERMISSIONS",
    "CONTEXT_PERMISSIONS",
    "LEND_MIN_LIFE_S",
    "PROJECT_PERMISSIONS",
    "AppCredentials",
    "AppNotInstalled",
    "GithubApp",
    "app_jwt",
    "app_kwargs",
    "app_manifest",
    "convert_manifest_code",
    "manifest_form",
    "new_app_url",
    "shared_app",
    "web_url",
]

DEFAULT_API_URL = "https://api.github.com"
API_VERSION = "2022-11-28"
#: The JWT's ``iat`` is set this far in the past, for clock drift between the Bridge and GitHub.
JWT_SKEW_S = 60
#: The JWT's lifetime after now; GitHub refuses more than 10 minutes.
JWT_LIFETIME_S = 9 * 60
#: A cached installation token is replaced this long before it expires.
TOKEN_MARGIN_S = 5 * 60
#: A token lent to a worker has at least this long left, so the worker can use it for a while.
LEND_MIN_LIFE_S = 15 * 60
#: Exactly what the app may do. No ``workflows``: agents must not change CI unreviewed.
APP_PERMISSIONS: Mapping[str, str] = {
    "contents": "write",
    "pull_requests": "write",
    "issues": "write",
    "metadata": "read",
}
#: What a worker's lent token for the job's own repository may do: push and open the pull request.
PROJECT_PERMISSIONS: Mapping[str, str] = {
    "contents": "write",
    "pull_requests": "write",
    "metadata": "read",
}
#: What a worker's lent token for a context repository may do: read it.
CONTEXT_PERMISSIONS: Mapping[str, str] = {"contents": "read", "metadata": "read"}
_REPO_URL = "https://github.com/torcahq/torca"


class AppNotInstalled(PublisherAuthError):
    """The app is not installed on the repository's owner, or the repository is not selected."""

    def __init__(self, repo: str, install_url: str) -> None:
        super().__init__(
            f"{PUBLISHER_AUTH_DETAIL} the GitHub App is not installed on {repo}; "
            f"install it there or add the repository to its installation: {install_url}"
        )
        self.repo = repo
        self.install_url = install_url


def _auth_error(what: str) -> PublisherAuthError:
    return PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} {what}")


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def app_jwt(app_id: int, private_key_pem: str, now: float) -> str:
    """An RS256 JWT for the app: ``iat`` :data:`JWT_SKEW_S` in the past, ``exp`` under 10 min.

    Raises :class:`ValueError` (without quoting the key) if the key is not an RSA private key.
    """
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding, rsa

    try:
        key = serialization.load_pem_private_key(private_key_pem.encode(), password=None)
    except (ValueError, TypeError):
        raise ValueError(
            "the app's private key is not a PEM private key without password"
        ) from None
    except Exception:  # e.g. UnsupportedAlgorithm; its message is not ours
        raise ValueError("the app's private key cannot be loaded") from None
    if not isinstance(key, rsa.RSAPrivateKey):
        raise ValueError("the app's private key is not an RSA key")
    header = {"alg": "RS256", "typ": "JWT"}
    claims = {"iat": int(now) - JWT_SKEW_S, "exp": int(now) + JWT_LIFETIME_S, "iss": str(app_id)}
    signing_input = ".".join(
        _b64(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims)
    )
    signature = key.sign(signing_input.encode("ascii"), padding.PKCS1v15(), hashes.SHA256())
    return f"{signing_input}.{_b64(signature)}"


def web_url(api_url: str) -> str:
    """The web address that goes with ``api_url``: github.com, or the GitHub Enterprise server."""
    parts = urlsplit(api_url.rstrip("/"))
    if parts.netloc == "api.github.com":
        return "https://github.com"
    return f"{parts.scheme}://{parts.netloc}"


@dataclass
class _Token:
    value: SecretValue
    expires_at: float
    permissions: dict[str, str]


class _Clock(Protocol):
    def __call__(self) -> float: ...


class GithubApp:
    """Mints installation tokens for one GitHub App. Thread-safe.

    ``private_key`` is a secret reference to the PEM key, resolved when a JWT is signed.
    """

    def __init__(
        self,
        *,
        app_id: int,
        private_key: str,
        api_url: str = DEFAULT_API_URL,
        resolver: SecretResolver | None = None,
        client: httpx.Client | None = None,
        clock: _Clock = time.time,
        redactor: Redactor | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        self.app_id = app_id
        self._key_ref = private_key
        self._api_url = api_url.rstrip("/")
        self._resolver = resolver or SecretResolver()
        self._client = client or httpx.Client(timeout=timeout_s)
        self._clock = clock
        self._redactor = redactor or get_redactor()
        self._lock = threading.RLock()
        self._installations: dict[str, int] = {}
        # Keyed by repository and permission set, so a reduced token never serves a full one.
        self._tokens: dict[tuple[str, frozenset[tuple[str, str]] | None], _Token] = {}
        self._install_url: str | None = None

    # ---------------------------------------------------------------------------------- requests

    def jwt(self) -> SecretValue:
        """A fresh app JWT."""
        if not self._key_ref:
            raise _auth_error("no private_key is configured for the GitHub App")
        try:
            key = self._resolver.resolve(self._key_ref)
        except SecretError as e:
            raise _auth_error(f"cannot resolve private_key: {e}") from e
        try:
            token = app_jwt(self.app_id, key.get_secret_value(), self._clock())
        except ValueError as e:
            raise _auth_error(str(e)) from None
        return SecretValue(token, f"github-app:{self.app_id}")

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,  # noqa: ANN401 - JSON body
        ok: tuple[int, ...] = (),
    ) -> httpx.Response:
        headers = {
            "Authorization": f"Bearer {self.jwt().get_secret_value()}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "User-Agent": "torca",
        }
        try:
            resp = self._client.request(
                method, self._api_url + path, headers=headers, json=json_body
            )
        except httpx.HTTPError as e:
            raise PublisherUnavailable(f"GitHub is unreachable: {type(e).__name__}") from None
        if resp.status_code < 300:
            return resp
        not_now = unavailable(resp, f"{method} {path}", self._clock())
        if not_now is not None:
            raise not_now
        if resp.status_code in ok:
            return resp
        if resp.status_code == 401:
            raise _auth_error(
                f"GitHub rejected the app's JWT for {method} {path}; check app_id and private_key"
            )
        raise PublisherError(f"GitHub answered {resp.status_code} for {method} {path}")

    def install_url(self) -> str:
        """Where the operator installs the app or picks more repositories (cached)."""
        with self._lock:
            if self._install_url is None:
                try:
                    data = self._request("GET", "/app").json()
                    self._install_url = f"{str(data['html_url']).rstrip('/')}/installations/new"
                except (PublisherError, ValueError, KeyError, TypeError):
                    return f"{web_url(self._api_url)}/settings/installations"
            return self._install_url

    def check(self) -> str:
        """The app's slug, if GitHub accepts the JWT."""
        data = self._request("GET", "/app").json()
        return str(data.get("slug", self.app_id))

    def installation_id(self, owner: str, repo: str) -> int:
        """The installation on ``owner`` (cached per owner)."""
        key = owner.casefold()
        with self._lock:
            if key in self._installations:
                return self._installations[key]
        resp = self._request("GET", f"/users/{quote(owner, safe='')}/installation", ok=(404,))
        if resp.status_code == 404:
            raise AppNotInstalled(f"{owner}/{repo}", self.install_url())
        installation = int(resp.json()["id"])
        with self._lock:
            self._installations[key] = installation
        return installation

    @staticmethod
    def _key(
        slug: str, permissions: Mapping[str, str] | None
    ) -> tuple[str, frozenset[tuple[str, str]] | None]:
        return slug.casefold(), None if permissions is None else frozenset(permissions.items())

    def _cached(
        self, slug: str, permissions: Mapping[str, str] | None, margin_s: float
    ) -> _Token | None:
        with self._lock:
            token = self._tokens.get(self._key(slug, permissions))
        if token is not None and self._clock() < token.expires_at - margin_s:
            return token
        return None

    def _mint(
        self,
        owner: str,
        repo: str,
        permissions: Mapping[str, str] | None = None,
        margin_s: float = TOKEN_MARGIN_S,
    ) -> _Token:
        slug = f"{owner}/{repo}"
        token = self._cached(slug, permissions, margin_s)
        if token is not None:
            return token
        installation = self.installation_id(owner, repo)
        body: dict[str, Any] = {"repositories": [repo]}
        if permissions is not None:
            body["permissions"] = dict(permissions)
        resp = self._request(
            "POST",
            f"/app/installations/{installation}/access_tokens",
            json_body=body,
            ok=(404, 422),
        )
        if resp.status_code in (404, 422):
            if resp.status_code == 404:  # uninstalled since we looked: ask again next time
                with self._lock:
                    self._installations.pop(owner.casefold(), None)
            raise AppNotInstalled(slug, self.install_url())
        try:
            data = resp.json()
            value = str(data["token"])
            expires = datetime.fromisoformat(str(data["expires_at"])).timestamp()
            granted = {str(k): str(v) for k, v in (data.get("permissions") or {}).items()}
        except (ValueError, KeyError, TypeError):
            raise PublisherError(
                "GitHub sent an installation token answer torca cannot read"
            ) from None
        self._redactor.register(value)
        token = _Token(SecretValue(value, f"github-app:{self.app_id}/{slug}"), expires, granted)
        with self._lock:
            self._tokens[self._key(slug, permissions)] = token
        return token

    def token(
        self, owner: str, repo: str, permissions: Mapping[str, str] | None = None
    ) -> SecretValue:
        """An installation token for ``owner/repo`` only, from the cache while it is fresh.

        Without ``permissions`` the token has all of the app's permissions; with them (for
        example :data:`PROJECT_PERMISSIONS`) GitHub limits it to those. Each set has its own
        cache entry.
        """
        return self._mint(owner, repo, permissions).value

    def lend(
        self, owner: str, repo: str, permissions: Mapping[str, str]
    ) -> tuple[SecretValue, float]:
        """A token for ``owner/repo`` limited to ``permissions``, and when it expires (epoch s).

        For a worker: the token has at least :data:`LEND_MIN_LIFE_S` left.
        """
        token = self._mint(owner, repo, permissions, LEND_MIN_LIFE_S)
        return token.value, token.expires_at

    def permissions(self, owner: str, repo: str) -> dict[str, str]:
        """What the installation token for ``owner/repo`` may do, as GitHub reported it."""
        return dict(self._mint(owner, repo).permissions)


_SHARED: dict[tuple[str, int, str], GithubApp] = {}
_SHARED_LOCK = threading.Lock()


def shared_app(app_id: int, private_key: str, api_url: str = DEFAULT_API_URL) -> GithubApp:
    """The process-wide :class:`GithubApp` for these settings, so its caches outlive one pass."""
    key = (api_url.rstrip("/"), app_id, private_key)
    with _SHARED_LOCK:
        app = _SHARED.get(key)
        if app is None:
            app = _SHARED[key] = GithubApp(app_id=app_id, private_key=private_key, api_url=api_url)
        return app


class _AppSettings(Protocol):
    @property
    def auth(self) -> str: ...
    @property
    def app_id(self) -> int | None: ...
    @property
    def private_key(self) -> str: ...
    @property
    def token(self) -> str: ...
    @property
    def read_token(self) -> str: ...


def app_kwargs(cfg: _AppSettings) -> dict[str, Any]:
    """The credential keyword arguments of the ``github`` publisher for a ``[publishers.<p>]``."""
    if cfg.auth == "app":
        return {"app_id": cfg.app_id, "private_key": cfg.private_key}
    return {"token": cfg.token, "read_token": cfg.read_token}


# ---------------------------------------------------------------------------------- manifest


def app_manifest(name: str, *, redirect_url: str, url: str = _REPO_URL) -> dict[str, Any]:
    """The app manifest: a private app with exactly :data:`APP_PERMISSIONS` and no webhook."""
    return {
        "name": name,
        "url": url,
        "redirect_url": redirect_url,
        "public": False,
        "default_permissions": dict(APP_PERMISSIONS),
        "default_events": [],
    }


@dataclass(frozen=True)
class AppCredentials:
    """What GitHub returns for a manifest code. ``private_key`` is the PEM key."""

    app_id: int
    slug: str
    html_url: str
    private_key: SecretValue

    @property
    def install_url(self) -> str:
        return f"{self.html_url.rstrip('/')}/installations/new"


def convert_manifest_code(
    code: str,
    *,
    api_url: str = DEFAULT_API_URL,
    client: httpx.Client | None = None,
    redactor: Redactor | None = None,
) -> AppCredentials:
    """Exchange the manifest flow's ``code`` (valid one hour, once) for the new app's id and key.

    Raises :class:`~torca.plugins.PublisherError`; its message never holds the key.
    """
    if not code or not all(c.isalnum() or c in "-_" for c in code):
        raise PublisherError("the code takes letters, digits, '-' and '_' only")
    http = client or httpx.Client(timeout=30.0)
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "torca"}
    path = f"/app-manifests/{code}/conversions"
    try:
        resp = http.post(api_url.rstrip("/") + path, headers=headers)
    except httpx.HTTPError as e:
        raise PublisherError(f"GitHub is unreachable: {type(e).__name__}") from None
    if resp.status_code >= 300:
        raise PublisherError(
            f"GitHub answered {resp.status_code} for the code; codes work once, for one hour"
        )
    try:
        data = resp.json()
        pem = str(data["pem"])
        credentials = AppCredentials(
            app_id=int(data["id"]),
            slug=str(data["slug"]),
            html_url=str(data["html_url"]),
            private_key=SecretValue(pem, "github-app-manifest"),
        )
    except (ValueError, KeyError, TypeError):
        raise PublisherError("GitHub sent an answer torca cannot read") from None
    registry = redactor or get_redactor()
    for secret in (pem, data.get("client_secret"), data.get("webhook_secret")):
        if isinstance(secret, str) and secret:
            registry.register(secret)
    return credentials


_FORM = """<!doctype html>
<html><head><meta charset="utf-8"><title>torca: create the GitHub App</title></head>
<body><form id="f" method="post" action="{action}">
<input type="hidden" name="manifest" value="{manifest}">
<p>Creating the GitHub App for torca on GitHub&hellip;</p>
<button type="submit">Continue on GitHub</button></form>
<script>document.getElementById("f").submit()</script></body></html>
"""


def manifest_form(action: str, manifest: Mapping[str, Any]) -> str:
    """The page that posts ``manifest`` to GitHub (the manifest flow needs a form POST)."""
    from html import escape

    return _FORM.format(action=escape(action), manifest=escape(json.dumps(manifest)))


def new_app_url(api_url: str, state: str, org: str | None = None) -> str:
    """The GitHub page the manifest form posts to: the operator's account, or ``org``'s."""
    base = web_url(api_url)
    where = f"/organizations/{quote(org, safe='')}" if org else ""
    return f"{base}{where}/settings/apps/new?state={quote(state, safe='')}"
