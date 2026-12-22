"""The checks of ``torca doctor``: is the Bridge installation ready, and if not, why.

Each check is a small function that returns a :class:`~torca.plugins.CheckResult`;
:func:`diagnose` runs them in order. Nothing here writes to Prefect or GitHub. Worker hosts are
checked by ``torca worker check``.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from torca import paths, prefect_io
from torca.backup import last_backup_at
from torca.config.load import ConfigError, load_config
from torca.config.schema import MergerConfig, ProjectConfig, PublisherConfig, TorcaConfig
from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import RepoRef
from torca.control import ChecksFailed, ControlError, PrefectUnavailable, ViewModel, pauses
from torca.core.intake import HOST_REPORT_INTERVAL_S
from torca.merger_model import protected_branch
from torca.plan import FRESH_INTERVALS
from torca.plugins import CheckResult, PublisherError
from torca.policy import MERGE_RUNNER_TYPE
from torca.publishers.github import API_VERSION, DEFAULT_API_URL, GithubPublisher
from torca.publishers.github_app import AppNotInstalled, GithubApp, app_kwargs, web_url
from torca.redact import redact

__all__ = ["DoctorRow", "DoctorView", "diagnose", "failed"]

TIMEOUT_S = 10.0
"""Budget of one HTTP request (the Prefect health check and each GitHub request)."""

BACKUP_MAX_AGE = timedelta(days=2)
"""An older last backup is warned about."""


class DoctorRow(ViewModel):
    """One line of the check table. A check that is not ``hard`` only warns."""

    name: str
    ok: bool
    hard: bool
    skipped: bool = False
    detail: str = ""


class DoctorView(ViewModel):
    """The result of ``torca doctor``."""

    ready: bool
    """True when no hard check failed."""
    prefect_reachable: bool | None
    """``None`` when the configuration did not load, so there was no address to try."""
    checks: list[DoctorRow]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _row(name: str, result: CheckResult, *, hard: bool = True) -> DoctorRow:
    return DoctorRow(name=name, ok=result.ok, hard=hard, detail=redact(result.detail))


def _skipped(name: str, *, hard: bool = True) -> DoctorRow:
    detail = "skipped: the Prefect API is unreachable"
    return DoctorRow(name=name, ok=False, hard=hard, skipped=True, detail=detail)


def _route_of(config: TorcaConfig, project: ProjectConfig) -> str:
    return project.route or config.defaults.route


def _used_routes(config: TorcaConfig) -> list[str]:
    return sorted({_route_of(config, p) for p in config.projects.values()})


# ------------------------------------------------------------------------------------- checks


def check_prefect(api_url: str) -> CheckResult:
    """The API answers its health endpoint."""
    try:
        response = httpx.get(f"{api_url.rstrip('/')}/health", timeout=TIMEOUT_S)
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        return CheckResult(ok=False, detail=f"no answer from {api_url} ({type(exc).__name__})")
    detail = f"{api_url} answered HTTP {response.status_code}"
    return CheckResult(ok=response.is_success, detail=detail)


def check_pool(config: TorcaConfig, prefect: Any) -> CheckResult:  # noqa: ANN401 - module or fake
    """The work pool exists, with a queue for every route a project uses and for ``default``."""
    pool = config.prefect.pool
    try:
        prefect.list_workers(pool)  # raises for a pool that does not exist
        queues = prefect.read_routes(pool)
    except prefect_io.PrefectError as exc:
        return CheckResult(ok=False, detail=f"{exc}; run `torca bridge apply`")
    wanted = sorted({*_used_routes(config), "default"})
    if missing := [route for route in wanted if route not in queues]:
        return CheckResult(
            ok=False,
            detail=f"pool {pool}: no queue for route {', '.join(missing)}; "
            "run `torca bridge apply`",
        )
    return CheckResult(ok=True, detail=f"pool {pool}: queues {', '.join(wanted)}")


def _github_get(
    client: httpx.Client, path: str, token: SecretValue, params: dict[str, str] | None = None
) -> httpx.Response:
    headers = {
        "Authorization": f"Bearer {token.get_secret_value()}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": API_VERSION,
        "User-Agent": "torca",
    }
    return client.get(DEFAULT_API_URL + path, headers=headers, params=params)


def _is_public(resp: httpx.Response) -> bool:
    try:
        data = resp.json()
    except ValueError:
        return False
    return isinstance(data, dict) and data.get("private") is False


def _check_repo(
    client: httpx.Client, url: str, token: SecretValue, public: dict[str, bool] | None = None
) -> CheckResult:
    """Read the repository and list its pull requests. Says only the repository and the status.

    When the repository could be read, ``public[url]`` records whether GitHub calls it public."""
    try:
        owner, name = GithubPublisher._owner_repo(RepoRef(url=url, base_branch="main"))
    except PublisherError:
        return CheckResult(ok=False, detail="cannot find owner and repository in the repo URL")
    repo = f"{owner}/{name}"
    path = f"/repos/{repo}"
    try:
        resp = _github_get(client, path, token)
        status = resp.status_code
        if status != 200:
            return CheckResult(ok=False, detail=f"{repo}: HTTP {status}")
        if public is not None:
            public[url] = _is_public(resp)
        status = _github_get(client, f"{path}/pulls", token, {"per_page": "1"}).status_code
        if status != 200:
            return CheckResult(ok=False, detail=f"{repo} pulls: HTTP {status}")
    # ValueError: a token that cannot be sent in a header. Its message is not repeated.
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as exc:
        return CheckResult(ok=False, detail=f"{repo}: request failed ({type(exc).__name__})")
    return CheckResult(ok=True, detail=f"{repo}: HTTP {status}")


def check_app(
    publisher: PublisherConfig, repos: list[str], app: GithubApp | None = None
) -> CheckResult:
    """The GitHub App can mint a token for every repository in ``repos``.

    Repositories the app is not installed on are named, with the link that installs it.
    """
    if app is None:
        app = GithubApp(
            app_id=publisher.app_id or 0,  # the schema requires it with auth = "app"
            private_key=publisher.private_key,
            api_url=publisher.api_url or DEFAULT_API_URL,
            client=httpx.Client(timeout=TIMEOUT_S),
        )
    details, missing, link, ok = [], [], "", True
    for url in repos:
        try:
            owner, name = GithubPublisher._owner_repo(RepoRef(url=url, base_branch="main"))
        except PublisherError:
            details.append("cannot find owner and repository in the repo URL")
            ok = False
            continue
        try:
            app.token(owner, name)
        except AppNotInstalled as exc:
            missing.append(f"{owner}/{name}")
            link = exc.install_url
            continue
        except PublisherError as exc:
            details.append(f"{owner}/{name}: {exc}")
            ok = False
            continue
        details.append(f"{owner}/{name}: app token")
    if missing:
        details.append(f"app not installed on {', '.join(missing)}; install it: {link}")
        ok = False
    if not repos:
        try:
            details.append(f"app {app.check()}")
        except PublisherError as exc:
            return CheckResult(ok=False, detail=str(exc))
    return CheckResult(ok=ok, detail="; ".join(details))


def check_publisher(
    publisher: PublisherConfig, repos: list[str], public: dict[str, bool] | None = None
) -> CheckResult:
    """The publisher's read token can read every repository in ``repos``.

    As on the Bridge, an unset ``read_token`` falls back to ``token``. ``public`` collects, for
    each repository that could be read, whether it is public. With ``auth = "app"``, see
    :func:`check_app`.
    """
    if publisher.auth == "app":
        return check_app(publisher, repos)
    ref = publisher.read_token or publisher.token
    if not ref:
        return CheckResult(ok=False, detail="no read_token is configured")
    try:
        token = SecretResolver().resolve(ref)
    except SecretError as exc:
        return CheckResult(ok=False, detail=f"cannot resolve read_token: {exc}")
    with httpx.Client(timeout=TIMEOUT_S) as client:
        results = [_check_repo(client, url, token, public) for url in repos]
    return CheckResult(ok=all(r.ok for r in results), detail="; ".join(r.detail for r in results))


def _github(publisher: PublisherConfig) -> GithubPublisher:
    kwargs: dict[str, Any] = dict(app_kwargs(publisher))
    if publisher.api_url is not None:
        kwargs["api_url"] = publisher.api_url
    return GithubPublisher(**kwargs, client=httpx.Client(timeout=TIMEOUT_S))


def check_merger_reads(
    publisher: PublisherConfig,
    repo: RepoRef,
    settings: MergerConfig,
    forge: GithubPublisher | None = None,
) -> CheckResult:
    """The read credential of ``publisher`` (its ``read_token``, else its ``token``, or its
    GitHub App) can do every read of a merger pass in a dry run (MERGER-STUCK): the open pull
    requests, the base head and, for the first open pull request, its detail and, with
    ``hold_paths``, its changed files. Reads only."""
    if forge is None:
        forge = _github(publisher)
    try:
        snapshot = forge.open_pulls(repo)
        base_head = getattr(forge, "base_head", None)  # optional on other forges
        if base_head is not None:
            base_head(repo, repo.base_branch)
        first = snapshot.pulls[0] if snapshot.pulls else None
        if first is not None:
            forge.merged_pull(repo, first.url)
            if settings.hold_paths:
                forge.pull_files(repo, first.url)
    except PublisherError as exc:
        return CheckResult(ok=False, detail=f"a dry run cannot read: {redact(str(exc))}")
    what = "open pull requests, base head"
    if first is not None:
        what += ", a pull request" + (" and its files" if settings.hold_paths else "")
    return CheckResult(ok=True, detail=f"reads {what}")


def check_merge_credential(
    publisher: PublisherConfig,
    repo: RepoRef,
    settings: MergerConfig,
    forge: GithubPublisher | None = None,
) -> CheckResult:
    """Without ``dry_run``: ``publisher`` has a credential to merge and it may
    (:func:`check_merge_right`). A dry run merges nothing, so it needs none."""
    if settings.dry_run:
        return CheckResult(ok=True, detail="dry run: merges nothing, no credential to merge needed")
    if publisher.auth != "app" and not publisher.token:
        only = " (only a read_token)" if publisher.read_token else ""
        return CheckResult(
            ok=False,
            detail=f"no token to merge with{only}: set token, or dry_run = true",
        )
    return check_merge_right(publisher, repo, forge)


def check_merge_right(
    publisher: PublisherConfig, repo: RepoRef, forge: GithubPublisher | None = None
) -> CheckResult:
    """The Bridge's write credential of ``publisher`` (its ``token``, or its GitHub App) may
    merge pull requests in ``repo``: it can push there (a token), or may write contents and
    pull requests (an app). Reads only, merges nothing. Admin rights are named: they can bypass
    the rules of a protected branch."""
    if forge is None:
        forge = _github(publisher)
    try:
        result = forge.healthcheck(repo)
    except PublisherError as exc:  # healthcheck reports most failures itself
        result = CheckResult(ok=False, detail=str(exc))
    return CheckResult(ok=result.ok, detail=redact(result.detail))


def check_merge_runner(config: TorcaConfig) -> CheckResult:
    """A ``[runners.<name>]`` with ``type = "merge"`` exists: the merger's test runs need it."""
    names = sorted(n for n, r in config.runners.items() if r.type == MERGE_RUNNER_TYPE)
    if not names:
        return CheckResult(
            ok=False,
            detail=f'no [runners.<name>] with type = "{MERGE_RUNNER_TYPE}": the base is not tested',
        )
    return CheckResult(ok=True, detail=f"runner {names[0]}")


def check_merger_base(config: TorcaConfig, name: str) -> CheckResult:
    """The merger of ``name`` does not merge into a production branch (``main``, ``master``,
    ``production``, ``release/*`` or one of its ``never_merge_into``). The config refuses it
    already; this says so again where a person looks."""
    base = config.projects[name].base_branch
    pattern = protected_branch(base, config.merger_of(name).never_merge_into)
    if pattern is not None:
        return CheckResult(
            ok=False, detail=f"base branch {base!r} matches {pattern!r}: the merger never merges it"
        )
    return CheckResult(ok=True, detail=f"merges into {base!r}, not a production branch")


def _merger_rows(config: TorcaConfig) -> list[DoctorRow]:
    """Rows per project with the merger on; none (and no call) when no project has it."""
    rows = []
    if config.merger_projects():
        rows.append(_row("merger:runner", check_merge_runner(config), hard=False))
    for name in config.merger_projects():
        rows.append(_row(f"merger:{name}:base", check_merger_base(config, name)))
        project = config.projects[name]
        via = config.merger_publisher(project)
        publisher = config.publishers.get(via)
        if publisher is None or publisher.type != "github":
            detail = (
                f'publisher "{via}" is not a github publisher: its right to merge is not checked'
            )
            rows.append(_row(f"merger:{name}", CheckResult(ok=True, detail=detail), hard=False))
            continue
        repo = RepoRef(url=project.repo, base_branch=project.base_branch)
        settings = config.merger_of(name)
        rows.append(_row(f"merger:{name}:reads", check_merger_reads(publisher, repo, settings)))
        rows.append(_row(f"merger:{name}", check_merge_credential(publisher, repo, settings)))
    return rows


def check_hosts(route: str, reports: list[HostReport], now: datetime) -> CheckResult:
    """At least one host accepts work of ``route`` and reported recently."""
    max_age = timedelta(seconds=FRESH_INTERVALS * HOST_REPORT_INTERVAL_S)
    serving = sorted(
        r.host
        for r in reports
        if r.accepting and not r.draining and route in r.routes and now - r.ts <= max_age
    )
    if not serving:
        return CheckResult(ok=False, detail="no accepting host with a fresh report")
    return CheckResult(ok=True, detail=f"served by {', '.join(serving)}")


def check_projects(config: TorcaConfig) -> CheckResult:
    """Every project's route and publisher exist."""
    problems = []
    for name, project in sorted(config.projects.items()):
        route = _route_of(config, project)
        if route not in config.routes:
            problems.append(f"{name}: unknown route {route}")
        # "fake" is the test publisher that needs no table (torca.config.load).
        if project.publisher not in {*config.publishers, "fake"}:
            problems.append(f"{name}: unknown publisher {project.publisher}")
    if problems:
        return CheckResult(ok=False, detail="; ".join(problems))
    return CheckResult(ok=True, detail=f"{len(config.projects)} project(s)")


def check_identity(config: TorcaConfig, public: Mapping[str, bool]) -> CheckResult:
    """No project whose repository is public (as ``public`` says) leaves its commit identity to
    the default: without ``[git] email`` its jobs commit as ``torca@localhost``."""
    if config.defaults.git.email is not None:
        return CheckResult(ok=True, detail="[defaults.git] sets the identity")
    exposed = sorted(
        name
        for name, project in config.projects.items()
        if project.git.email is None and public.get(project.repo, False)
    )
    if exposed:
        return CheckResult(
            ok=False,
            detail=f"no [git] identity for public repositories: {', '.join(exposed)}; "
            "set [defaults.git] or [projects.<name>.git]",
        )
    return CheckResult(ok=True, detail="no public repository uses the default identity")


def _age(age: timedelta) -> str:
    seconds = int(age.total_seconds())
    if seconds < 3600:
        return f"{seconds // 60} min"
    if age <= BACKUP_MAX_AGE:
        return f"{seconds // 3600} h"
    return f"{age.days} d"


def check_backup(data_dir: Path, now: datetime) -> CheckResult:
    """A backup was made within :data:`BACKUP_MAX_AGE`."""
    try:
        last = last_backup_at(data_dir)
    except OSError as exc:
        return CheckResult(ok=False, detail=f"cannot read the last backup time: {exc}")
    if last is None:
        return CheckResult(ok=False, detail="no backup recorded; run `torca backup`")
    age = max(now - last, timedelta())  # a time in the future counts as just made
    detail = f"last backup {_age(age)} ago"
    if age > BACKUP_MAX_AGE:
        return CheckResult(ok=False, detail=f"{detail}; run `torca backup`")
    return CheckResult(ok=True, detail=detail)


# ------------------------------------------------------------------------------------ running


def _publisher_rows(config: TorcaConfig, public: dict[str, bool]) -> list[DoctorRow]:
    repos: dict[str, list[str]] = {}
    for _name, project in sorted(config.projects.items()):
        repos.setdefault(project.publisher, []).append(project.repo)
        own = config.publishers.get(project.publisher)
        if own is not None and own.auth == "app":
            # Workers borrow a token for each context repository on the app's GitHub too.
            web = urlsplit(web_url(own.api_url or DEFAULT_API_URL)).hostname
            lent = [c.url for c in project.context_repos if urlsplit(c.url).hostname == web]
            repos[project.publisher] += lent
        via = config.publishers.get(project.promote_via or "")
        if via is not None and via.auth == "app":  # the app must reach the repos it promotes to
            repos.setdefault(project.promote_via or "", []).append(project.repo)
    # A publisher without a table is "fake" (nothing to check) or unknown (see `projects`).
    return [
        _row(f"publisher:{name}", check_publisher(config.publishers[name], urls, public))
        for name, urls in sorted(repos.items())
        if name in config.publishers
    ]


def check_lending(config: TorcaConfig) -> CheckResult | None:
    """Projects whose own publisher has ``auth = "app"``, or whose merger tests with one, get
    their tokens through the gateway, so it should run. None when no project needs it."""
    lent = []
    for name, project in sorted(config.projects.items()):
        used = [project.publisher]
        if config.merger_of(name).enabled:
            used.append(config.merger_test_publisher(project))
        if any((p := config.publishers.get(u)) is not None and p.auth == "app" for u in used):
            lent.append(name)
    if not lent:
        return None
    if not config.gateway.enabled:
        return CheckResult(
            ok=False,
            detail=f"{', '.join(lent)}: workers borrow GitHub tokens through the gateway; "
            "set [gateway] enabled = true (or run torca gateway run)",
        )
    return CheckResult(ok=True, detail=f"the gateway lends GitHub tokens for {', '.join(lent)}")


def _host_rows(
    config: TorcaConfig,
    prefect: Any,  # noqa: ANN401 - module or fake
    clock: Callable[[], datetime],
) -> list[DoctorRow]:
    routes = _used_routes(config)
    if not routes:
        return []
    try:
        reports = list(prefect.read_host_reports().values())
    except prefect_io.PrefectError as exc:
        unread = CheckResult(ok=False, detail=f"cannot read host reports: {exc}")
        return [_row(f"hosts:{route}", unread, hard=False) for route in routes]
    now = clock()
    return [
        _row(f"hosts:{route}", check_hosts(route, reports, now), hard=False) for route in routes
    ]


def diagnose(
    config_path: str | os.PathLike[str] | None = None,
    *,
    clock: Callable[[], datetime] = _utc_now,
) -> DoctorView:
    """Run every check in order.

    Without a configuration that loads, only ``config`` is reported: the other checks have nothing
    to work on. Without Prefect, the checks that need it are marked skipped.
    """
    try:
        config = load_config(config_path)
    except ConfigError as exc:
        row = _row("config", CheckResult(ok=False, detail=str(exc).replace("\n", "; ")))
        return DoctorView(ready=False, prefect_reachable=None, checks=[row])
    rows = [_row("config", CheckResult(ok=True, detail="loads and validates"))]

    health = check_prefect(config.prefect.api_url)
    rows.append(_row("prefect", health))
    prefect = pauses.connect(config) if health.ok else None

    rows.append(_row("pool", check_pool(config, prefect)) if prefect else _skipped("pool"))
    public: dict[str, bool] = {}
    rows += _publisher_rows(config, public)
    rows += _merger_rows(config)
    if (lending := check_lending(config)) is not None:
        rows.append(_row("lending", lending, hard=False))
    if prefect:
        rows += _host_rows(config, prefect, clock)
    else:
        rows += [_skipped(f"hosts:{route}", hard=False) for route in _used_routes(config)]
    rows.append(_row("projects", check_projects(config)))
    rows.append(_row("identity", check_identity(config, public), hard=False))
    backup = check_backup(paths.data_dir(config.bridge.data_dir), clock())
    rows.append(_row("backup", backup, hard=False))

    ready = not any(r.hard and not r.ok and not r.skipped for r in rows)
    return DoctorView(ready=ready, prefect_reachable=health.ok, checks=rows)


def failed(view: DoctorView) -> ControlError | None:
    """The error to raise for ``view``: it decides the exit code (3 before 4)."""
    problems = "; ".join(
        f"{r.name}: {r.detail}" for r in view.checks if r.hard and not r.ok and not r.skipped
    )
    if view.prefect_reachable is False:
        return PrefectUnavailable(problems)
    return None if view.ready else ChecksFailed(problems)
