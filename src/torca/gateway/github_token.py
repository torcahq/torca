"""``POST /torca/v1/github-token``: the Bridge lends a job a short-lived GitHub token (GH-LEASE).

A project whose own publisher is ``type = "github"``, ``auth = "app"`` runs on workers that hold
no GitHub token. The worker asks the gateway, with its host token, for a token for one repository
of one job; :class:`Lender` answers only if all of these hold:

1. the Bridge recorded which project the job belongs to (the ``item.claimed`` event it writes when
   it claims the item), and that project's publisher is a GitHub App publisher;
2. the repository is the project's ``repo`` (contents and pull requests write,
   :data:`~torca.publishers.github_app.PROJECT_PERMISSIONS`) or one of its ``context_repos``
   (contents read, :data:`~torca.publishers.github_app.CONTEXT_PERMISSIONS`), on the app's
   GitHub;
3. the job is not finished: no ``job.finished`` event, and its run (found by its idempotency key,
   which a host cannot change) is Running;
4. the run was taken by the asking host: the gateway saw that host's own request move it to
   Pending, and Prefect accept it (:func:`observe_claim`). The first host that did so keeps the
   run. A move to Running is no proof: Prefect accepts it again for a run that already runs, so
   any host could claim a job it did not take.

The project and the repositories come from the Bridge's ``torca.toml`` and store, never from the
run's parameters, tags or name, which any host could change through the Prefect API.

Every refusal is a ``403`` with the same body, so a caller learns nothing about other jobs; the
reason is logged on the Bridge. Every lend is logged as job, host, repository and access level,
never the token. Requests are limited per host (:data:`LENDS_PER_MINUTE`); GitHub is asked at most
once per repository and access level per token life, thanks to the app's cache.
"""

from __future__ import annotations

import collections
import gzip
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import urlsplit

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from torca import prefect_io, repo_store
from torca.config.schema import PublisherConfig, TorcaConfig
from torca.contracts.jobspec import PUBLISH_NONE
from torca.plugins import PublisherError
from torca.prefect_io import RunInfo, StateType
from torca.publishers.github_app import (
    CONTEXT_PERMISSIONS,
    DEFAULT_API_URL,
    PROJECT_PERMISSIONS,
    AppNotInstalled,
    GithubApp,
    shared_app,
    web_url,
)
from torca.store import Store

__all__ = [
    "LENDS_PER_MINUTE",
    "MAX_BODY_BYTES",
    "PATH",
    "Lend",
    "Lender",
    "Refused",
    "claim_request",
    "endpoint",
    "is_claim_path",
    "observe_claim",
    "repo_id",
]

PATH = "/torca/v1/github-token"
LENDS_PER_MINUTE = 60
"""Lend requests one host may make per minute; more get ``429``."""
MAX_BODY_BYTES = 4096
"""A lend request is a small JSON object."""
_SET_STATE = re.compile(r"/api/flow_runs/([0-9a-fA-F-]{36})/set_state")
_CLAIM_STATE = StateType.PENDING.value
"""Prefect refuses a second move to Pending, so only the worker that takes a run gets one."""

Access = Literal["write", "read"]

log = logging.getLogger("torca.gateway")


class Refused(Exception):
    """The host may not have this token; the message is for the Bridge's log only."""


@dataclass(frozen=True)
class Lend:
    """One lent token: the value (send it once, never log it), when it expires, what it may do."""

    token: str
    expires_at: float
    repo: str
    access: Access
    note: str = ""
    """Why the access is what it is, when it is not the usual one (for the log only)."""


def repo_id(url: str) -> tuple[str, str, str] | None:
    """``(host, owner, name)`` of an HTTPS or SSH repository URL, lower case, without ``.git``."""
    text = url.strip()
    if "://" not in text and ":" in text and "@" in text.split(":", 1)[0]:
        host, _, path = text.partition("@")[2].partition(":")  # scp-like git@host:owner/name
    else:
        parts = urlsplit(text)
        host, path = parts.hostname or "", parts.path
    segments = [s for s in path.strip("/").removesuffix(".git").split("/") if s]
    if not host or len(segments) != 2:
        return None
    return host.casefold(), segments[0].casefold(), segments[1].casefold()


# ---------------------------------------------------------------------------------- claims


def is_claim_path(path: str) -> bool:
    """True for ``/api/flow_runs/<id>/set_state``, whose body the gateway reads."""
    return _SET_STATE.fullmatch(path) is not None


def claim_request(method: str, path: str, body: bytes) -> str | None:
    """The flow run id if this request asks Prefect to move a run to Pending.

    A forced transition is not a claim: Prefect skips its rules for it. Prefect also reads
    ``1`` or ``"true"`` as true, so anything but a plain ``false`` counts as forced.
    """
    match = _SET_STATE.fullmatch(path) if method == "POST" else None
    if match is None:
        return None
    try:
        data = json.loads(body)
        kind = data["state"]["type"]
    except (ValueError, KeyError, TypeError):
        return None
    if kind != _CLAIM_STATE or data.get("force", False) is not False:
        return None
    return match.group(1).lower()


def _accepted(status: int, headers: Mapping[str, str], body: bytes) -> bool:
    if status not in (200, 201):
        return False
    if headers.get("content-encoding", "").strip().lower() == "gzip":
        try:
            body = gzip.decompress(body)
        except (OSError, EOFError):
            return False
    try:
        data = json.loads(body)
        return bool(data.get("status") == "ACCEPT" and data["state"]["type"] == _CLAIM_STATE)
    except (ValueError, KeyError, TypeError, AttributeError):
        return False


def observe_claim(
    store: Store, run_id: str, host: str
) -> Callable[[int, Mapping[str, str], bytes], Awaitable[None]]:
    """What the proxy calls with Prefect's answer to a claim request of ``host``: an accepted
    one is recorded in the store (first host wins)."""

    async def seen(status: int, headers: Mapping[str, str], body: bytes) -> None:
        if not _accepted(status, headers, body):
            return
        try:
            holder = await run_in_threadpool(store.claim_run, run_id, host)
        except Exception as exc:  # never break the proxied answer
            log.warning("could not record the claim of run %s by %s: %s", run_id, host, exc)
            return
        if holder != host:
            log.warning("run %s moved by %s, but %s took it first", run_id, host, holder)

    return seen


# ------------------------------------------------------------------------------------ lender


def _publishes_nothing(run: RunInfo) -> bool:
    """Whether the submitted job spec of ``run`` has ``publish.type == "none"``."""
    spec = run.parameters.get("spec")
    publish = spec.get("publish") if isinstance(spec, Mapping) else None
    return isinstance(publish, Mapping) and publish.get("type") == PUBLISH_NONE


def _default_app(publisher: PublisherConfig) -> GithubApp:
    return shared_app(
        publisher.app_id or 0,  # the schema requires it with auth = "app"
        publisher.private_key,
        (publisher.api_url or DEFAULT_API_URL).rstrip("/"),
    )


class Lender:
    """Checks the rules of the module docstring and mints the token.

    ``find_run`` maps a job key to its run (:func:`torca.prefect_io.find_job_run`); ``app_for``
    gives the :class:`GithubApp` of a publisher (the process-wide one by default).
    """

    def __init__(
        self,
        config: TorcaConfig,
        store: Store,
        *,
        find_run: Callable[[str], RunInfo | None] = prefect_io.find_job_run,
        app_for: Callable[[PublisherConfig], GithubApp] = _default_app,
    ) -> None:
        self._config = config
        self._store = store
        self._find_run = find_run
        self._app_for = app_for

    def lend(self, host: str, job_key: str, repo_url: str) -> Lend:
        """A token for ``repo_url`` for job ``job_key`` on ``host``.

        Raises :class:`Refused`, :class:`~torca.publishers.github_app.AppNotInstalled`,
        :class:`~torca.prefect_io.PrefectError` or :class:`~torca.plugins.PublisherError`.
        """
        project_name = self._store.job_project(job_key)
        if project_name is None:
            raise Refused("the Bridge recorded no project for the job")
        project = repo_store.current(self._store, self._config, project_name)
        name = None
        if project is not None:
            name = project.publisher
        publisher = self._config.publishers.get(name) if name else None
        if project is None or publisher is None:
            raise Refused(f"project {project_name} or its publisher is not configured")
        if publisher.type != "github" or publisher.auth != "app":
            raise Refused(f"the publisher of project {project_name} is not a GitHub App")
        wanted = repo_id(repo_url)
        api_url = publisher.api_url or DEFAULT_API_URL
        github = urlsplit(web_url(api_url)).hostname or ""
        if wanted is None or wanted[0] != github.casefold():
            raise Refused("not a repository on the app's GitHub")
        access: Access
        if wanted == repo_id(project.repo):
            access = "write"
        elif any(wanted == repo_id(c.url) for c in project.context_repos):
            access = "read"
        else:
            raise Refused(f"not a repository of project {project_name}")
        if self._store.job_finished(job_key):
            raise Refused("the job is finished")
        run = self._find_run(job_key)
        if run is None:
            raise Refused("no run for the job")
        state = run.state.type if run.state is not None else None
        if state is not StateType.RUNNING:
            raise Refused(f"the run is {state.value if state else 'without a state'}")
        holder = self._store.run_claim(run.id)
        if holder != host:
            raise Refused("taken by another host" if holder else "no host was seen taking it")
        _, owner, repo = wanted
        note = ""
        if access == "write" and _publishes_nothing(run):
            access, note = "read", "publish none"
        permissions = PROJECT_PERMISSIONS if access == "write" else CONTEXT_PERMISSIONS
        token, expires_at = self._app_for(publisher).lend(owner, repo, permissions)
        return Lend(token.get_secret_value(), expires_at, f"{owner}/{repo}", access, note)


# ---------------------------------------------------------------------------------- endpoint


class _RateLimit:
    def __init__(self, per_minute: int, clock: Callable[[], float]) -> None:
        self._per_minute = per_minute
        self._clock = clock
        self._seen: dict[str, collections.deque[float]] = {}

    def allow(self, host: str) -> bool:
        now = self._clock()
        seen = self._seen.setdefault(host, collections.deque())
        while seen and seen[0] <= now - 60.0:
            seen.popleft()
        if len(seen) >= self._per_minute:
            return False
        seen.append(now)
        return True


def _error(status: int, error: str, **extra: Any) -> Response:  # noqa: ANN401 - JSON values
    return JSONResponse(
        {"error": error, **extra}, status_code=status, headers={"Cache-Control": "no-store"}
    )


async def _body(request: Request) -> dict[str, Any] | None:
    length = request.headers.get("content-length")
    if length is None or not length.isdigit() or int(length) > MAX_BODY_BYTES:
        return None
    try:
        data = json.loads(await request.body())
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    if not all(isinstance(data.get(k), str) and data[k] for k in ("job_key", "repo")):
        return None
    return data


def endpoint(
    authorize: Callable[[Request], Awaitable[str | None]],
    lender: Lender | None,
    *,
    clock: Callable[[], float] = time.monotonic,
    per_minute: int = LENDS_PER_MINUTE,
) -> Callable[[Request], Awaitable[Response]]:
    """The ``POST /torca/v1/github-token`` handler; without a ``lender`` every caller with a
    valid token gets a 404."""
    limit = _RateLimit(per_minute, clock)

    async def handle(request: Request) -> Response:
        host = await authorize(request)
        if host is None:
            log.info("POST %s 401 host=-", PATH)
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        if lender is None:
            return _error(404, "not_found")
        if not limit.allow(host):
            log.warning("github-token host=%s 429: more than %d a minute", host, per_minute)
            return Response(status_code=429, headers={"Retry-After": "10"})
        data = await _body(request)
        if data is None:
            return _error(400, "bad_request")
        job_key, repo = data["job_key"], data["repo"]
        where = f"job={job_key} host={host} repo={repo}"
        try:
            lent = await run_in_threadpool(lender.lend, host, job_key, repo)
        except Refused as exc:
            log.warning("github-token refused %s: %s", where, exc)
            return _error(403, "forbidden")
        except AppNotInstalled as exc:
            log.warning("github-token %s: the app is not installed", where)
            return _error(409, "app_not_installed", repo=exc.repo, install_url=exc.install_url)
        except prefect_io.PrefectError as exc:
            log.warning("github-token %s: Prefect: %s", where, exc)
            return _error(503, "bridge_unavailable")
        except PublisherError as exc:
            log.warning("github-token %s: %s", where, exc)
            return _error(502, "github_unavailable")
        log.info(
            "github-token lent job=%s host=%s repo=%s access=%s%s", job_key, host, lent.repo,
            lent.access, f" ({lent.note})" if lent.note else "",
        )  # fmt: skip
        expires = datetime.fromtimestamp(lent.expires_at, UTC).isoformat()
        return JSONResponse(
            {"token": lent.token, "expires_at": expires, "repo": lent.repo, "access": lent.access},
            headers={"Cache-Control": "no-store"},
        )

    return handle
