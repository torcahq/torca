"""``host_checks()``: every check of a pool host in one function (SPEC §5.5, D8).

Used by ``worker check``, ``worker join`` and the Watchkeeper's guard loop, so that the three can
never disagree about what a healthy host is.
"""

from __future__ import annotations

import re
import shutil
import tempfile
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path

import httpx

from torca import paths
from torca.config.schema import HostConfig
from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.core.repo_allow import entry_ids
from torca.host.guards import (
    DiskFreeGuard,
    Guard,
    GuardContext,
    GuardResult,
    MemoryFreeGuard,
    PauseGuard,
    RunnerAuthGuard,
    SchemaGuard,
    run_guards,
)
from torca.host.guards_sandbox import SandboxGuard
from torca.model import Pause
from torca.plugins import CheckResult, RunnerProbe
from torca.publishers.github_limits import is_rate_limited

__all__ = [
    "HostCheck",
    "accepting",
    "blocked_runners",
    "forge_tokens",
    "host_checks",
    "route_tools",
]

_GITHUB_ID = "https:github.com/"
_GITHUB_SLUG = re.compile(r"[a-z0-9_.-]+/[a-z0-9_.-]+")
# What can go into an HTTP header: printable ASCII without spaces.
_HEADER_TOKEN = re.compile(r"[!-~]+")
_GITHUB_TIMEOUT_S = 5.0
_GITHUB_SECRET_PREFIX = "github"  # noqa: S105 - a secret name prefix, not a secret


class HostCheck(CheckResult):
    """One host check. ``hard`` failures stop intake; with ``runner`` set they stop only that
    runner's queues."""

    name: str
    hard: bool = True
    runner: str | None = None


def _ok(name: str, detail: str) -> HostCheck:
    return HostCheck(name=name, ok=True, detail=detail)


def _prefect(ping: Callable[[], bool | CheckResult]) -> HostCheck:
    try:
        answer = ping()
    except Exception as exc:
        return HostCheck(name="prefect", ok=False, detail=f"Prefect unreachable: {exc}")
    ok, detail = (answer.ok, answer.detail) if isinstance(answer, CheckResult) else (answer, "")
    if ok:
        return _ok("prefect", detail or "reachable")
    return HostCheck(name="prefect", ok=False, detail=detail or "Prefect unreachable")


def _scratch_writable(scratch: Path) -> HostCheck:
    try:
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=scratch):
            pass
    except OSError as exc:
        return HostCheck(name="scratch", ok=False, detail=f"{scratch} is not writable: {exc}")
    return _ok("scratch", f"{scratch} is writable")


def _git() -> HostCheck:
    found = shutil.which("git")
    if found is None:
        return HostCheck(name="git", ok=False, detail="git is not on PATH")
    return _ok("git", found)


def route_tools(tools: Mapping[str, Iterable[str]], path: str | None = None) -> HostCheck | None:
    """Whether the commands the host's routes need (route name -> ``tools``) are on ``path``, the
    ``PATH`` its jobs get. A missing one warns: the host keeps taking work. ``None`` when no route
    names a tool."""
    wanted = {route: list(dict.fromkeys(names)) for route, names in tools.items() if names}
    if not wanted:
        return None
    every = sorted({name for names in wanted.values() for name in names})
    gone = {name for name in every if shutil.which(name, path=path) is None}
    if not gone:
        return HostCheck(name="tools", ok=True, detail=f"present: {', '.join(every)}", hard=False)
    lines = [
        f"{', '.join(lacks)} (route {route})"
        for route, names in wanted.items()
        if (lacks := [n for n in names if n in gone])
    ]
    return HostCheck(name="tools", ok=False, detail=f"missing: {'; '.join(lines)}", hard=False)


def _from_guard(result: GuardResult, runner: str | None = None) -> HostCheck:
    return HostCheck(
        name=result.name, ok=result.ok, detail=result.detail, hard=result.hard, runner=runner
    )


def _github_repos(allowed_repos: Iterable[str]) -> list[str]:
    """``owner/name`` of every entry that allows a GitHub repository over HTTPS, once each."""
    found: dict[str, None] = {}
    for entry in allowed_repos:
        for rid in entry_ids(entry):
            slug = rid.removeprefix(_GITHUB_ID)
            if (
                slug != rid
                and _GITHUB_SLUG.fullmatch(slug)
                and {".", ".."}.isdisjoint(slug.split("/"))
            ):
                found[slug] = None
    return list(found)


def _tokens(refs: Mapping[str, str], resolver: SecretResolver) -> dict[str, SecretValue]:
    """The secrets that resolve to something usable as a token, by name."""
    tokens: dict[str, SecretValue] = {}
    for name, ref in refs.items():
        # Only GitHub secrets (named like a github publisher, or github_token) go to GitHub.
        if not name.startswith(_GITHUB_SECRET_PREFIX):
            continue
        try:
            secret = resolver.resolve(ref)
        except SecretError:
            continue
        # Anything else would make the HTTP library raise an error that quotes the value.
        if _HEADER_TOKEN.fullmatch(secret.get_secret_value()):
            tokens[name] = secret
    return tokens


_LENT = (
    "no GitHub token on this host; the Bridge lends one per job for projects whose "
    'publisher has auth = "app"'
)


def _github_secret_names(refs: Mapping[str, str]) -> list[str]:
    return [name for name in refs if name.startswith(_GITHUB_SECRET_PREFIX)]


def forge_tokens(host_cfg: HostConfig, *, resolver: SecretResolver | None = None) -> HostCheck:
    """Soft check: each GitHub repository in ``allowed_repos`` is readable with some secret.

    Every ``[secrets]`` value whose name starts with ``github`` (``github_token``, or named like
    a ``github`` publisher) is sent to ``api.github.com``; other secrets never are. Only read
    access is checked. The detail names secrets, never their values.

    A host with ``[bridge] token`` needs no GitHub token for projects whose publisher has
    ``auth = "app"``: the Bridge lends one per job. There a repository no secret can read is not
    a failure; the detail says the Bridge lends its token.
    """

    def result(ok: bool, detail: str) -> HostCheck:
        return HostCheck(name="forge_tokens", ok=ok, detail=detail, hard=False)

    repos = _github_repos(host_cfg.allowed_repos)
    lent = bool(host_cfg.bridge.token)
    if lent and not _github_secret_names(host_cfg.secrets):
        return result(True, _LENT)
    if not repos or not host_cfg.secrets:
        return result(True, "nothing to check")
    tokens = _tokens(host_cfg.secrets, resolver or SecretResolver())

    ok = True
    lines: list[str] = []
    with httpx.Client(
        base_url="https://api.github.com", timeout=_GITHUB_TIMEOUT_S, follow_redirects=True
    ) as client:
        for repo in repos:
            readers: list[str] = []
            unanswered: int | None = None
            for name, secret in tokens.items():
                headers = {
                    "Authorization": f"Bearer {secret.get_secret_value()}",
                    "Accept": "application/vnd.github+json",
                    "User-Agent": "torca",
                }
                try:
                    response = client.get(f"/repos/{repo}", headers=headers)
                except httpx.HTTPError as exc:
                    return result(False, f"could not reach GitHub ({type(exc).__name__})")
                status = response.status_code
                if status == 200:
                    readers.append(name)
                elif status >= 500 or is_rate_limited(response):
                    # A used-up or secondary limit is not a missing right (PUBLISH-RATE-LIMIT).
                    unanswered = status
            if readers:
                lines.append(f"{repo}: readable with {', '.join(readers)}")
                continue
            if unanswered is not None:
                return result(False, f"could not reach GitHub (HTTP {unanswered})")
            if lent:
                lines.append(f"{repo}: no token here; the Bridge lends it for app projects")
                continue
            ok = False
            lines.append(f"{repo}: no token can read it")
    return result(ok, "; ".join(lines))


def host_checks(
    host_cfg: HostConfig,
    *,
    prefect_ping: Callable[[], bool | CheckResult],
    probe: Mapping[str, Callable[[], RunnerProbe]],
    probe_keys: Mapping[str, str] | None = None,
    state_dir: Path | None = None,
    pauses: Iterable[Pause] = (),
    running_jobs: int = 0,
    guards: Iterable[Guard] | None = None,
    timeout_s: float = 2,
) -> list[CheckResult]:
    """Run every host check: Prefect, scratch, ``git``, each guard, and each runner.

    ``probe`` maps runner names to their ``Runner.probe``; ``probe_keys`` gives a runner with an
    API key reference the key its probe and auth flag are kept under
    (:func:`torca.plugins.auth_key`). Every failure here is hard, but a failure with ``runner`` set
    (a runner that is missing or logged out) blocks only that runner; see :func:`accepting` and
    :func:`blocked_runners`. ``guards`` replaces the host guards (disk, memory, pause, schema), for
    tests and plug-ins.
    """
    state = state_dir if state_dir is not None else paths.state_dir()
    scratch = Path(host_cfg.scratch) if host_cfg.scratch else paths.data_dir() / "work"
    results: list[HostCheck] = [_prefect(prefect_ping), _scratch_writable(scratch), _git()]

    ctx = GuardContext(
        host=host_cfg, scratch_path=scratch, running_jobs=running_jobs, pauses=list(pauses)
    )
    auth = RunnerAuthGuard(state, probe, keys=probe_keys)
    host_guards: list[Guard] = (
        list(guards)
        if guards is not None
        else [DiskFreeGuard(), MemoryFreeGuard(), PauseGuard(probe), SchemaGuard(), SandboxGuard()]
    )
    results += [_from_guard(r) for r in run_guards(ctx, host_guards, timeout_s)]

    for name in probe:
        present = _Present(auth, name)
        authed = _Authed(auth, name)
        present_r, auth_r = run_guards(ctx, [present, authed], timeout_s)
        results.append(_from_guard(present_r, name))
        if present_r.ok:
            results.append(_from_guard(auth_r, name))
    return list(results)


class _Present:
    def __init__(self, auth: RunnerAuthGuard, runner: str) -> None:
        self.name = f"runner_present:{runner}"
        self._auth, self._runner = auth, runner

    def check(self, ctx: GuardContext) -> GuardResult:
        probe = self._auth.probe(self._runner, ctx)
        if not probe.available:
            return GuardResult(name=self.name, ok=False, detail=probe.detail or "not installed")
        return GuardResult(name=self.name, ok=True, detail=probe.version or "present")


class _Authed:
    def __init__(self, auth: RunnerAuthGuard, runner: str) -> None:
        self.name = f"runner_auth:{runner}"
        self._auth, self._runner = auth, runner

    def check(self, ctx: GuardContext) -> GuardResult:
        return self._auth.check_runner(self._runner, ctx)


def accepting(results: Iterable[CheckResult]) -> bool:
    """True if no host-wide hard check failed (runner-scoped failures do not count)."""
    return not any(
        isinstance(r, HostCheck) and not r.ok and r.hard and r.runner is None for r in results
    )


def blocked_runners(results: Iterable[CheckResult]) -> set[str]:
    """Runners with a hard failure of their own."""
    return {
        r.runner
        for r in results
        if isinstance(r, HostCheck) and not r.ok and r.hard and r.runner is not None
    }
