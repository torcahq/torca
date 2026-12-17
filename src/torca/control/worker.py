"""``torca worker join`` and ``torca worker check`` (SPEC §7, §11.2).

``join`` turns this machine into a pool host: it writes ``host.toml``, checks that this torca and
the Bridge's torca fit together and runs :func:`torca.host.checks.host_checks`. ``check`` runs the
same checks again and, with ``probe``, makes one real model call per runner to clear an expired
login. Neither starts a Watchkeeper, takes its lock or touches a running job.
"""

from __future__ import annotations

import inspect
import logging
import os
import re
import shutil
import tomllib
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import tomli_w
from packaging.version import InvalidVersion, Version
from pydantic import Field

from torca import __version__, paths, prefect_io
from torca.config.load import ConfigError, load_config, load_host_config
from torca.config.schema import HostConfig, RunnerConfig
from torca.contracts.base import CONTRACT_MAJOR
from torca.control import ChecksFailed, PolicyRefused, PrefectUnavailable, ViewModel
from torca.host import capabilities
from torca.host.checks import HostCheck, accepting, code_store, forge_tokens, host_checks
from torca.host.watchkeeper import clear_auth_flag
from torca.plugins import CheckResult, RunnerProbe
from torca.plugins import load as load_plugin
from torca.redact import redact

log = logging.getLogger(__name__)

__all__ = [
    "CheckRow",
    "CheckView",
    "JoinView",
    "ProbeRow",
    "check",
    "check_compatibility",
    "connect",
    "failed",
    "join",
    "make_runner",
    "normalise_host_name",
    "scratch_candidates",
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


# ------------------------------------------------------------------------------------ helpers


def connect(api_url: str) -> Any:  # noqa: ANN401 - the Prefect module, or a fake in tests
    """Point torca's Prefect calls at ``api_url`` with the worker's own Prefect home."""
    prefect_io.configure(api_url, paths.data_dir() / "prefect", state_dir=paths.state_dir())
    return prefect_io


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
    version: the build backend then reports ``0.1.devN`` (or ``0.0.0`` without git at all). A
    real development build after a release reads like ``0.2.1.devN``."""
    return version == Version("0.0.0") or (version.release == (0, 1) and version.dev is not None)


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
                "upgrade this machine"
            )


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
        state_dir=state_dir,
    )
    # Not in host_checks(): the Watchkeeper's guard loop must not open SSH on every pass.
    results.append(code_store(host))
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
) -> JoinView:
    """Write ``host.toml`` for this machine and check it (SPEC §11.2, R31).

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
                    "the distribution's memory",
                )
            ],
        )
    if target.exists() and not force:
        raise PolicyRefused(f"{target} exists; pass --force to replace it")

    io = connect(api_url)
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
    _write_toml(target, data)
    # Read it back through the loader: whatever it rejects, the user hears about now.
    host = load_host_config(target)

    runners = load_config(config_path).runners
    state_dir = paths.state_dir()
    results = _checks(host, runners, io, state_dir)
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
    runners = load_config(config_path).runners
    state_dir = paths.state_dir()
    io = connect(host.bridge.api_url)

    probes: list[ProbeRow] = []
    if probe:
        for name, cfg in runners.items():
            result = _deep_probe(name, cfg, state_dir)
            passed = bool(result.available and result.authenticated)
            cleared = clear_auth_flag(state_dir, name) if passed else False
            probes.append(
                ProbeRow(runner=name, ok=passed, cleared=cleared, detail=redact(result.detail))
            )

    results = _checks(host, runners, io, state_dir)
    # Not in host_checks(): the Watchkeeper's guard loop must not call GitHub on every pass.
    results.append(forge_tokens(host))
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
