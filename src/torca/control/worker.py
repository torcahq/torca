"""``torca worker join`` and ``torca worker check`` (SPEC §7, §11.2).

``join`` turns this machine into a pool host: it writes ``host.toml`` (and, with a gateway token,
a 0600 token file next to it), checks that this torca and
the Bridge's torca fit together and runs :func:`torca.host.checks.host_checks`. ``check`` runs the
same checks again and, with ``probe``, makes one real model call per runner to clear an expired
login. Neither starts a Watchkeeper, takes its lock or touches a running job.
"""

from __future__ import annotations

import getpass
import inspect
import logging
import os
import re
import shlex
import shutil
import time
import tomllib
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import tomli_w
from packaging.version import InvalidVersion, Version
from pydantic import Field

from torca import __version__, bridge, paths, prefect_io
from torca.compat import UPGRADE_COMMAND
from torca.config.load import (
    CONFIG_VAR,
    HOST_CONFIG_VAR,
    ConfigError,
    load_config,
    load_host_config,
)
from torca.config.schema import HostConfig, RunnerConfig
from torca.config.secrets import SecretError, SecretResolver
from torca.contracts.base import CONTRACT_MAJOR
from torca.contracts.hostreport import host_variable_name
from torca.control import (
    ChecksFailed,
    PartialSuccess,
    PolicyRefused,
    PrefectUnavailable,
    ViewModel,
)
from torca.control.up import WATCHKEEPER_LOCK, lock_held
from torca.host import capabilities, service
from torca.host.checks import HostCheck, accepting, forge_tokens, host_checks
from torca.host.watchkeeper import DRAIN_FILE, clear_auth_flag, read_jobs
from torca.plugins import CheckResult, RunnerProbe, auth_key
from torca.plugins import load as load_plugin
from torca.redact import get_redactor, redact

log = logging.getLogger(__name__)

__all__ = [
    "CheckRow",
    "CheckView",
    "DrainView",
    "JoinView",
    "ProbeRow",
    "PurgePlan",
    "ServiceView",
    "check",
    "check_compatibility",
    "connect",
    "drain",
    "failed",
    "join",
    "make_runner",
    "normalise_host_name",
    "purge_plan",
    "scratch_candidates",
    "service_install",
    "service_uninstall",
    "version_check",
]


class CheckRow(ViewModel):
    """One line of the check table."""

    name: str
    ok: bool
    hard: bool
    runner: str | None = None
    detail: str = ""


class ProbeRow(ViewModel):
    """The outcome of one deep probe (``worker check --probe``)."""

    runner: str
    ok: bool
    cleared: bool = False
    detail: str = ""


class CheckView(ViewModel):
    """The result of ``worker check``."""

    host: str
    accepting: bool
    checks: list[CheckRow]
    probes: list[ProbeRow] = Field(default_factory=list)


class JoinView(ViewModel):
    """The result of ``worker join``."""

    host_config: str
    api_url: str
    host: str
    scratch: str
    limit: int
    capabilities: list[str]
    accepting: bool
    checks: list[CheckRow]
    run_command: str
    unit_example: str = "docs/examples/systemd/torca-worker.service"
    token_file: str | None = None


# ------------------------------------------------------------------------------------ helpers


def connect(api_url: str, api_key: str | None = None) -> Any:  # noqa: ANN401 - or a fake
    """Point torca's Prefect calls at ``api_url`` with the worker's own Prefect home.

    ``api_key`` is the host's gateway token (:func:`host_token`), sent on every call.
    """
    prefect_io.configure(
        api_url, paths.data_dir() / "prefect", state_dir=paths.state_dir(), api_key=api_key
    )
    return prefect_io


def host_token(host: HostConfig, resolver: SecretResolver | None = None) -> str | None:
    """The resolved ``host.toml [bridge] token`` (registered with the redactor), or None if unset.

    Raises :class:`ConfigError` when the reference cannot be resolved.
    """
    ref = host.bridge.token
    if not ref:
        return None
    try:
        return (resolver or SecretResolver()).resolve(ref).get_secret_value()
    except SecretError as error:
        raise ConfigError(Path("host.toml"), [("bridge.token", str(error))]) from None


GATEWAY_TIMEOUT_S = 10.0


def gateway_check(
    api_url: str, token: str, *, transport: httpx.BaseTransport | None = None
) -> HostCheck:
    """Soft check: ``<api_url>/health`` answers 401 without the token and 200 with it.

    The detail never holds the token.
    """

    def result(ok: bool, detail: str) -> HostCheck:
        return HostCheck(name="gateway", ok=ok, detail=detail, hard=False)

    url = api_url.rstrip("/") + "/health"
    try:
        with httpx.Client(timeout=GATEWAY_TIMEOUT_S, transport=transport) as client:
            anonymous = client.get(url).status_code
            with_token = client.get(url, headers={"Authorization": f"Bearer {token}"}).status_code
    except httpx.HTTPError as error:
        return result(False, redact(f"{url} cannot be reached: {type(error).__name__}"))
    if with_token == 401:
        return result(False, "the gateway refuses this host's token (401); is it revoked?")
    if with_token != 200:
        return result(False, f"{url} answered {with_token} with the token")
    if anonymous == 200:
        return result(False, "answers without a token: [bridge] api_url is not the gateway")
    if anonymous != 401:
        return result(False, f"{url} answered {anonymous} without a token, expected 401")
    return result(True, "ok")


TOKEN_FILE = "host-token"  # noqa: S105 - a file name, not a secret
"""The file ``worker join --token`` keeps the gateway token in, next to ``host.toml``."""


def _clean_token(token: str) -> str:
    value = token.strip()
    if not value or any(c.isspace() for c in value):
        raise ConfigError(Path("--token"), [("", "expected one token without spaces")])
    return value


def _write_secret(path: Path, value: str) -> None:
    """Write ``value`` to ``path`` with mode 0600 (replacing it), never readable by others."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.unlink(missing_ok=True)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(value + "\n")
    tmp.replace(path)


def make_runner(name: str, cfg: RunnerConfig, state_dir: Path) -> Any:  # noqa: ANN401
    """The runner object for ``[runners.<name>]``. Raises ``ValueError`` or ``ImportError``."""
    cls = load_plugin("runner", cfg.type)
    try:
        return cls(name, cfg, state_dir=state_dir)
    except TypeError:  # a runner without config (the built-in ``fake``)
        return cls()


def normalise_host_name(hostname: str) -> str:
    """The host name as torca uses it: first label, lower case, ``[a-z0-9-]`` only."""
    label = hostname.split(".")[0].lower()
    return re.sub(r"[^a-z0-9-]+", "-", label).strip("-") or "worker"


def scratch_candidates() -> list[Path]:
    """Places a worker may keep job folders; none is on ``/mnt`` (slow under WSL2) or ``/tmp``."""
    found = [
        paths.data_dir() / "work",
        Path.home() / "torca-work",
        Path("/var/tmp/torca-work"),  # noqa: S108 - a default the user can override
    ]
    return [p for p in found if not str(p).startswith("/mnt/")]


def _free_bytes(path: Path) -> int:
    probe = path
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    try:
        return shutil.disk_usage(probe).free
    except OSError:
        return 0


def _best_scratch(candidates: Sequence[Path]) -> Path:
    # max() keeps the first of equal values: the earlier candidate wins a tie.
    return max(candidates, key=_free_bytes)


def _api_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ConfigError(Path("URL"), [("", "expected an http:// or https:// address")])
    if parts.username or parts.password:
        raise ConfigError(Path("URL"), [("", "must not contain a user name or password")])
    base = url.rstrip("/")
    return base if base.endswith("/api") else base + "/api"


def _rows(results: Iterable[CheckResult]) -> list[CheckRow]:
    rows: list[CheckRow] = []
    for r in results:
        if isinstance(r, HostCheck):
            rows.append(
                CheckRow(
                    name=r.name, ok=r.ok, hard=r.hard, runner=r.runner, detail=redact(r.detail)
                )
            )
        else:  # pragma: no cover - host_checks() returns HostChecks
            rows.append(CheckRow(name="check", ok=r.ok, hard=True, detail=redact(r.detail)))
    return rows


def _version(text: object) -> Version | None:
    try:
        return Version(str(text))
    except InvalidVersion:
        return None


def _untagged(version: Version) -> bool:
    """Whether this torca was built from a checkout without release tags, so it cannot know its
    version: the build backend then reports ``0.1.devN`` or, in a shallow clone (CI's checkout),
    ``0.0.1.devN`` (or ``0.0.0`` without git at all). A real development build after a release
    reads like ``0.2.1.devN``."""
    if version == Version("0.0.0"):
        return True
    return version.dev is not None and version.release <= (0, 1)


def check_compatibility(install: object, *, own_version: str = __version__) -> None:
    """Refuse a Bridge whose contract major differs or that needs a newer torca than this one."""
    if not isinstance(install, dict):
        raise PrefectUnavailable(
            f"the Bridge has not published `{prefect_io.INSTALL_VARIABLE}`: "
            "run `torca bridge apply` on it first"
        )
    major = install.get("contract_major")
    if major != CONTRACT_MAJOR:
        raise PolicyRefused(
            f"version skew: the Bridge speaks contract major {major}, this torca {own_version} "
            f"speaks {CONTRACT_MAJOR}; install the Bridge's torca version here"
        )
    minimum = install.get("min_worker_version")
    if minimum is not None:
        wanted, have = _version(minimum), _version(own_version)
        if wanted is None:
            raise PolicyRefused("the Bridge published an unreadable minimum worker version")
        if have is not None and _untagged(have) and have < wanted:
            # A checkout without tags (CI, a branch install): refusing would stop every such
            # worker, while its real version is unknown. Warn instead.
            log.warning(
                "this torca (%s) was built without release tags, so its version is unknown; "
                "the Bridge needs %s or newer: install a tagged release to be sure",
                own_version,
                minimum,
            )
            return
        if have is None or have < wanted:
            raise PolicyRefused(
                f"version skew: the Bridge needs torca {minimum} or newer, this is {own_version}; "
                f"run `{UPGRADE_COMMAND}` on this machine"
            )


def version_check(io: Any) -> HostCheck | None:  # noqa: ANN401 - a PrefectIO
    """The ``version`` row of ``worker check``: does the Bridge's ``min_worker_version`` (and
    contract major) admit this torca? ``None`` when the Bridge cannot be read or has published
    nothing (the ``prefect`` check reports that), as the Watchkeeper then keeps running too."""
    try:
        install = io.read_variable(prefect_io.INSTALL_VARIABLE)
    except (prefect_io.PrefectError, ValueError):
        return None
    if not isinstance(install, dict):
        return None
    try:
        check_compatibility(install, own_version=__version__)
    except PolicyRefused as exc:
        return HostCheck(name="version", ok=False, detail=str(exc))
    minimum = install.get("min_worker_version")
    needs = f", the Bridge needs {minimum} or newer" if minimum is not None else ""
    return HostCheck(name="version", ok=True, detail=f"torca {__version__}{needs}")


def _with_published_credentials(
    runners: dict[str, RunnerConfig], pool: str
) -> dict[str, RunnerConfig]:
    """``runners`` with the ``credentials`` reference the Bridge published in the route queues
    (the Watchkeeper's view), so that the check judges a runner with an API key by that key and not
    by the machine's login. Unreadable queues leave the local config."""
    try:
        routes = prefect_io.read_routes(pool)
    except prefect_io.PrefectError:
        return runners
    refs = {n: r for info in routes.values() for n, r in info.credentials.items() if n in runners}
    return {
        n: c.model_copy(update={"credentials": refs[n]}) if n in refs else c
        for n, c in runners.items()
    }


def _checks(
    host: HostConfig,
    runners: dict[str, RunnerConfig],
    io: Any,  # noqa: ANN401
    state_dir: Path,
) -> list[CheckResult]:
    def probe_of(name: str, cfg: RunnerConfig) -> Callable[[], RunnerProbe]:
        def probe() -> RunnerProbe:
            try:
                result = make_runner(name, cfg, state_dir).probe()
            except (ValueError, ImportError) as exc:
                return RunnerProbe(available=False, detail=str(exc))
            if not isinstance(result, RunnerProbe):
                return RunnerProbe(available=False, detail="probe() returned no RunnerProbe")
            return result

        return probe

    def ping() -> bool:
        io.read_variable(prefect_io.INSTALL_VARIABLE)
        return True

    results = host_checks(
        host,
        prefect_ping=ping,
        probe={n: probe_of(n, c) for n, c in runners.items()},
        probe_keys={n: k for n, c in runners.items() if (k := auth_key(n, c.credentials)) != n},
        state_dir=state_dir,
    )
    return results


# ------------------------------------------------------------------------------------- join


def join(
    url: str,
    *,
    host_config_path: Path | None = None,
    config_path: Path | None = None,
    name: str | None = None,
    scratch: Path | None = None,
    limit: int | None = None,
    capability: Sequence[str] = (),
    routes: Sequence[str] = (),
    force: bool = False,
    hostname: str | None = None,
    cores: int | None = None,
    candidates: Sequence[Path] | None = None,
    token: str | None = None,
) -> JoinView:
    """Write ``host.toml`` for this machine and check it (SPEC §11.2, R31).

    With ``token`` (a gateway host token, ``docs/gateway.md``) the Bridge is read through the
    gateway with it, the token is kept in a 0600 file next to ``host.toml`` that ``[bridge] token``
    names (``file:``) and the gateway check runs with the others.

    Raises :class:`PolicyRefused` for a version skew or an existing ``host.toml`` (without
    ``force``), :class:`PrefectUnavailable` when the Bridge cannot be read,
    :class:`ConfigError` for bad input (``limit`` is required on WSL) and
    :class:`ChecksFailed` when a hard host check fails; ``host.toml`` is then already written.
    """
    target = Path(host_config_path) if host_config_path else paths.config_dir() / "host.toml"
    api_url = _api_url(url)
    if limit is not None and limit < 1:
        raise ConfigError(target, [("limit", "must be at least 1")])
    if limit is None and "wsl" in capabilities.detect():
        raise ConfigError(
            target,
            [
                (
                    "limit",
                    "--limit is required on WSL: the default (cores // 6) can exhaust "
                    "the distribution's memory; add for example --limit 2",
                )
            ],
        )
    if target.exists() and not force:
        raise PolicyRefused(f"{target} exists; pass --force to replace it")
    secret = _clean_token(token) if token is not None else None
    if secret is not None:
        get_redactor().register(secret)

    io = connect(api_url, secret) if secret is not None else connect(api_url)
    try:
        install = io.read_variable(prefect_io.INSTALL_VARIABLE)
    except prefect_io.PrefectError as exc:
        raise PrefectUnavailable(f"cannot read the Bridge at {api_url}: {exc}") from None
    check_compatibility(install)

    chosen_limit = limit if limit is not None else max(1, (cores or os.cpu_count() or 1) // 6)
    chosen_scratch = (
        Path(scratch).expanduser().absolute()
        if scratch
        else _best_scratch(candidates if candidates is not None else scratch_candidates())
    )
    chosen_name = name or normalise_host_name(hostname or _hostname())
    data: dict[str, Any] = {
        "name": chosen_name,
        "scratch": str(chosen_scratch),
        "limit": chosen_limit,
        "capabilities": list(capability),
        "routes": list(routes) if routes else "auto",
        "bridge": {"api_url": api_url},
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    token_file: Path | None = None
    if secret is not None:
        token_file = target.parent.absolute() / TOKEN_FILE
        _write_secret(token_file, secret)
        data["bridge"]["token"] = f"file:{token_file}"
    _write_toml(target, data)
    # Read it back through the loader: whatever it rejects, the user hears about now.
    host = load_host_config(target)

    runners = load_config(config_path).runners
    state_dir = paths.state_dir()
    results = _checks(host, runners, io, state_dir)
    if secret is not None:
        results.append(gateway_check(api_url, secret))
    ok = accepting(results)
    rows = _rows(results)
    run_command = (
        "torca worker run"
        if host_config_path is None
        else (f"torca --host-config {target} worker run")
    )
    view = JoinView(
        host_config=str(target),
        api_url=api_url,
        host=host.name,
        scratch=str(chosen_scratch),
        limit=host.limit,
        capabilities=sorted(capabilities.capabilities_of(host)),
        accepting=ok,
        checks=rows,
        run_command=run_command,
        token_file=str(token_file) if token_file else None,
    )
    if not ok:
        failed = "; ".join(f"{r.name}: {r.detail}" for r in rows if not r.ok and r.runner is None)
        raise ChecksFailed(f"{target} was written, but this host cannot accept jobs: {failed}")
    return view


def _hostname() -> str:
    import socket

    return socket.gethostname()


def _write_toml(path: Path, data: dict[str, Any]) -> None:
    text = tomli_w.dumps(data)
    tomllib.loads(text)  # never leave a file that cannot be read back
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


# ------------------------------------------------------------------------------------ check


def _deep_probe(name: str, cfg: RunnerConfig, state_dir: Path) -> RunnerProbe:
    try:
        runner = make_runner(name, cfg, state_dir)
        accepts_deep = "deep" in inspect.signature(runner.probe).parameters
        result = runner.probe(deep=True) if accepts_deep else runner.probe()
    except (ValueError, ImportError) as exc:
        return RunnerProbe(available=False, detail=str(exc))
    if not isinstance(result, RunnerProbe):
        return RunnerProbe(available=False, detail="probe() returned no RunnerProbe")
    return result


def check(
    *,
    config_path: Path | None = None,
    host_config_path: Path | None = None,
    probe: bool = False,
) -> CheckView:
    """Run the host checks once (SPEC §7, F17); with ``probe`` also one real call per runner.

    A deep probe that passes clears that runner's sticky login flag; one that fails leaves it.
    The checks run after the probes, so the table shows the flags as they now are. Nothing here
    takes the Watchkeeper's lock, so it is safe while a worker service runs. It returns the view
    even when a check failed; the caller prints it and then raises :func:`failed`'s error.
    """
    host = load_host_config(host_config_path)
    config = load_config(config_path)
    state_dir = paths.state_dir()
    token = host_token(host)
    io = connect(host.bridge.api_url, token) if token else connect(host.bridge.api_url)
    runners = _with_published_credentials(config.runners, config.prefect.pool)

    probes: list[ProbeRow] = []
    if probe:
        for name, cfg in runners.items():
            result = _deep_probe(name, cfg, state_dir)
            passed = bool(result.available and result.authenticated)
            cleared = clear_auth_flag(state_dir, name, cfg.credentials) if passed else False
            probes.append(
                ProbeRow(runner=name, ok=passed, cleared=cleared, detail=redact(result.detail))
            )

    results = _checks(host, runners, io, state_dir)
    if (version := version_check(io)) is not None:
        results.append(version)
    # Not in host_checks(): the Watchkeeper's guard loop must not call GitHub on every pass.
    results.append(forge_tokens(host))
    if token is not None:
        results.append(gateway_check(host.bridge.api_url, token))
    return CheckView(
        host=host.name,
        accepting=accepting(results),
        checks=_rows(results),
        probes=probes,
    )


def failed(view: CheckView) -> ChecksFailed | None:
    """The error to raise when ``view`` holds a failed hard check or a failed probe."""
    problems = [f"{r.name}: {r.detail}" for r in view.checks if not r.ok and r.hard]
    problems += [f"probe {p.runner}: {p.detail}" for p in view.probes if not p.ok]
    return ChecksFailed("; ".join(problems)) if problems else None


# ---------------------------------------------------------------------------------- service


class ServiceView(ViewModel):
    """The result of ``worker service install`` and ``uninstall``."""

    path: str
    dry_run: bool = False
    content: str = ""
    commands: list[str] = Field(default_factory=list)
    hints: list[str] = Field(default_factory=list)
    removed: bool = False
    purged: list[str] = Field(default_factory=list)


class PurgePlan(ViewModel):
    """What ``worker service uninstall --purge`` removes."""

    host_config: str
    state_dir: str
    variable: str
    api_url: str
    # The host's gateway token, for deleting the host report; never shown or serialised.
    token: str | None = Field(default=None, repr=False, exclude=True)


def _absolute(path: Path | str | None) -> Path | None:
    return Path(os.path.abspath(Path(path).expanduser())) if path else None


def service_install(
    *,
    system: service.System,
    config_path: Path | None = None,
    host_config_path: Path | None = None,
    keep_awake: bool = False,
    dry_run: bool = False,
    exe: str | None = None,
) -> ServiceView:
    """Install and start the worker service of this user (SPEC §11.2).

    ``--config`` and ``--host-config``, or their environment variables, are written into the
    service. Raises :class:`ChecksFailed` when the service cannot be installed.
    """
    config = _absolute(config_path or system.environ.get(CONFIG_VAR))
    host_config = _absolute(host_config_path or system.environ.get(HOST_CONFIG_VAR))
    # A file the worker cannot read would only show as a service that restarts for ever.
    load_config(config)
    load_host_config(host_config)
    try:
        result = service.install(
            system.kind,
            system=system,
            exe=exe or service.torca_executable(),
            state_dir=paths.state_dir().absolute(),
            host_config=host_config,
            config=config,
            keep_awake=keep_awake,
            wsl="wsl" in capabilities.detect(),
            dry_run=dry_run,
        )
    except service.ServiceError as exc:
        raise ChecksFailed(str(exc)) from None
    return ServiceView(
        path=str(result.path),
        dry_run=dry_run,
        content=result.content,
        commands=[shlex.join(argv) for argv in result.commands],
        hints=result.hints,
    )


def purge_plan(
    *, config_path: Path | None = None, host_config_path: Path | None = None
) -> PurgePlan:
    """What a purge would remove. Raises :class:`PolicyRefused` if the state folder is one that
    holds more than torca's state, or is in use by a running Bridge."""
    named = host_config_path or os.environ.get(HOST_CONFIG_VAR)
    target = _absolute(named) or paths.config_dir() / "host.toml"
    host = load_host_config(host_config_path)
    state = paths.state_dir().resolve()
    for keep in (Path.home(), paths.config_dir(), paths.data_dir()):
        if keep.resolve().is_relative_to(state):
            raise PolicyRefused(
                f"not purging: the state folder {state} contains {keep}; remove it by hand"
            )
    cfg = load_config(config_path)
    if paths.state_dir(cfg.bridge.state_dir).resolve() == state and bridge.bridge_running(
        paths.data_dir(cfg.bridge.data_dir)
    ):
        raise PolicyRefused(
            f"not purging: a Bridge is running and uses the state folder {state}; "
            "stop it (`torca down` or its service) first"
        )
    return PurgePlan(
        host_config=str(target),
        state_dir=str(state),
        variable=host_variable_name(host.name),
        api_url=host.bridge.api_url,
        token=host_token(host),
    )


def service_uninstall(*, system: service.System, purge: PurgePlan | None = None) -> ServiceView:
    """Stop and remove the worker service; with ``purge`` also this host's files and report.

    The caller has confirmed the purge. Raises :class:`ChecksFailed` if the service cannot be
    stopped (nothing is purged then), :class:`PolicyRefused` if a worker still runs after that
    (nothing is purged either) and :class:`PartialSuccess` if everything local was removed but
    the host report could not be.
    """
    try:
        result = service.uninstall(system.kind, system=system)
    except service.ServiceError as exc:
        raise ChecksFailed(str(exc)) from None
    purged: list[str] = []
    problem: str | None = None
    if purge is not None:
        # A worker the service manager does not run: `torca up`, tmux, a scheduled task.
        if lock_held(Path(purge.state_dir) / WATCHKEEPER_LOCK):
            raise PolicyRefused(
                f"not purging: a worker is still running on {purge.state_dir}; stop it "
                "(`torca down`, tmux or its scheduled task) and repeat this command"
            )
        # After the stop: a stopping worker publishes a last report. Before the state folder goes,
        # because the Prefect client may write there.
        try:
            if connect(purge.api_url, purge.token).delete_variable(purge.variable):
                purged.append(f"variable {purge.variable}")
        except prefect_io.PrefectError as exc:
            problem = str(exc)
        state = Path(purge.state_dir)
        if state.exists():
            shutil.rmtree(state)
            purged.append(str(state))
        host_config = Path(purge.host_config)
        if host_config.exists():
            host_config.unlink()
            purged.append(str(host_config))
    if problem is not None and purge is not None:
        raise PartialSuccess(
            f"the service, {purge.state_dir} and {purge.host_config} are removed, but not the "
            f"variable {purge.variable}; delete it on the Bridge ({purge.api_url}): {problem}"
        )
    return ServiceView(path=str(result.path), removed=result.removed, purged=purged)


# ------------------------------------------------------------------------------------ drain

DRAIN_POLL_S = 2.0
"""How often ``drain --wait`` looks at the job folders."""


class DrainView(ViewModel):
    """The result of ``worker drain``."""

    host: str
    draining: bool
    running: list[str] = Field(default_factory=list)
    """Keys of the unfinished jobs."""


def drain(
    *,
    host_config_path: Path | None = None,
    wait: bool = False,
    timeout_s: float = 7200,
    undrain: bool = False,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> DrainView:
    """Write (or, with ``undrain``, remove) the stop file the Watchkeeper honours (SPEC §11.3).

    Only local files are touched, so it works without the Bridge. With ``wait`` it returns once
    no job is unfinished, and raises :class:`PartialSuccess` after ``timeout_s``; the drain stays.
    """
    host = load_host_config(host_config_path)
    stop_file = paths.state_dir() / DRAIN_FILE
    scratch = Path(host.scratch) if host.scratch else paths.data_dir() / "work"

    def running() -> list[str]:
        return [job.job_key for job in read_jobs(scratch) if job.active]

    if undrain:
        stop_file.unlink(missing_ok=True)
        return DrainView(host=host.name, draining=False, running=running())
    if not stop_file.exists():  # a repeated drain keeps who started it, and when
        stop_file.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(UTC).isoformat(timespec="seconds")
        stop_file.write_text(f"by {_user()} at {stamp}\n", encoding="utf-8")
    left = running()
    if wait:
        deadline = clock() + timeout_s
        while left:
            if not stop_file.exists():
                raise PolicyRefused("the drain was undone while waiting")
            if clock() >= deadline:
                raise PartialSuccess(
                    f"{host.name} is still draining; unfinished job(s): {', '.join(left)}"
                )
            sleep(DRAIN_POLL_S)
            left = running()
    return DrainView(host=host.name, draining=True, running=left)


def _user() -> str:
    try:
        return getpass.getuser()
    except (OSError, KeyError):  # no name for this uid (a container)
        return f"uid {os.getuid()}"
