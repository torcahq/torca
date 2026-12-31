"""``torca worker upgrade``: drain, install, check, and roll back by itself (SPEC §7, §11.4).

:func:`upgrade` runs the steps in order and reports each one as it ends:

1. record the installed version in ``<state dir>/versions.json``;
2. drain the host and wait for its jobs (``worker drain --wait``);
3. install the new version through a :class:`PackageInstaller`;
4. run ``torca worker check`` with the newly installed executable; its exit code decides;
5. if the install or the check failed, install the recorded version again and check again;
6. restart the worker service, so the Watchkeeper runs the installed code, and undrain.

The steps that touch the machine (drain, check, restart) come in an :class:`UpgradeHost`, and the
installer is a protocol, so tests run without ``uv`` or a service manager. :class:`UvInstaller` is
the real installer: ``uv tool install --force`` from the source the current install came from.
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from packaging.version import InvalidVersion, Version
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from torca.host.service import LAUNCHD_LABEL, UNIT_NAME, System
from torca.plugins import PLUGIN_PACKAGES, REPOSITORY
from torca.redact import redact

__all__ = [
    "FIRST_VERSION",
    "OLD_PACKAGE",
    "PACKAGE",
    "VERSIONS_FILE",
    "PackageInstaller",
    "Step",
    "UpgradeError",
    "UpgradeHost",
    "UpgradeResult",
    "UvInstaller",
    "below_minimum",
    "check_command",
    "check_target",
    "manual_steps",
    "restart_command",
    "restart_service",
    "run_check",
    "scrub",
    "upgrade",
]

PACKAGE = "torca-cli"
"""The PyPI package (and the uv tool) that holds torca; the command is still ``torca``."""

OLD_PACKAGE = "torca"
"""What the package was called before 1.10: an installation of it cannot upgrade itself."""

FIRST_VERSION = Version("1.10")
"""The first version published as :data:`PACKAGE`; earlier ones are :data:`OLD_PACKAGE`."""

_PLUGINS = frozenset(name for kind in PLUGIN_PACKAGES.values() for name in kind.values())
"""The packages of ``plugins/``: each needs the torca-cli of its own version."""

VERSIONS_FILE = "versions.json"
"""In the state folder: the version before the last upgrade, its target and how it ended."""

_COMMAND_TIMEOUT_S = 900.0
"""``uv tool install`` may build wheels; everything else is quick."""

Outcome = Literal["upgraded", "unchanged", "rolled_back", "failed"]

_USERINFO = re.compile(r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)[^\s/?#@'\"`]+@")
"""The ``user:password@`` part of a URL (an index URL or a ``git+https://`` source)."""


def scrub(text: str) -> str:
    """``text`` without the credentials of any URL in it, and with known secrets redacted."""
    return redact(_USERINFO.sub(r"\g<scheme>", text))


class UpgradeError(Exception):
    """A step of the upgrade failed. The message is shown to the user."""


class PackageInstaller(Protocol):
    """What installs torca on this host."""

    @property
    def executable(self) -> str:
        """The path of the ``torca`` command this installer installs (the one to check)."""
        ...

    def current_version(self) -> str:
        """The version of the installed ``torca`` command."""
        ...

    def install(self, spec: str) -> None:
        """Install version ``spec`` (``""``: the newest). Raises :class:`UpgradeError`."""
        ...


@dataclass(frozen=True)
class UpgradeHost:
    """The steps of an upgrade that act on this host; each raises :class:`UpgradeError`."""

    draining: Callable[[], bool]
    """Whether the host drains already (then the upgrade leaves it draining)."""
    drain: Callable[[], None]
    """Drain and wait until no job is unfinished."""
    undrain: Callable[[], None]
    check: Callable[[], str]
    """Run ``torca worker check`` with the installed executable; raise if it fails."""
    restart: Callable[[], None]
    """Restart the worker service."""


class Step(BaseModel):
    """One step of an upgrade, as printed."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    ok: bool
    detail: str = ""


class UpgradeResult(BaseModel):
    """The result of :func:`upgrade` (the ``--json`` view)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    previous: str
    target: str
    """The version asked for; ``latest`` without ``--version``."""
    installed: str
    """The version installed at the end."""
    outcome: Outcome
    steps: list[Step] = Field(default_factory=list)

    @property
    def ok(self) -> bool:
        """Whether the asked-for version is installed and running."""
        return self.outcome in ("upgraded", "unchanged")


def _version(text: str) -> Version | None:
    try:
        return Version(text)
    except InvalidVersion:
        return None


def below_minimum(version: str, minimum: str | None) -> bool:
    """Whether ``version`` is lower than the Bridge's ``min_worker_version``."""
    if minimum is None:
        return False
    wanted, have = _version(minimum), _version(version)
    return wanted is not None and (have is None or have < wanted)


def check_target(version: str | None) -> None:
    """Refuse a version that :data:`PACKAGE` does not hold (before 1.10), with the way by hand."""
    parsed = _version(version) if version else None
    if parsed is None or parsed.release >= FIRST_VERSION.release:
        return
    old = f"'{OLD_PACKAGE} @ git+{REPOSITORY}@v{version}'"  # never the bare name: not ours on PyPI
    raise UpgradeError(
        f"torca {version} is the package `{OLD_PACKAGE}`, and `torca worker upgrade` only installs "
        f"`{PACKAGE}` (1.10 and newer). To go back by hand, replace the package, keeping the "
        "extras, --with and --python you used (the command stays `torca`):\n"
        f"  uv tool install --force {old}\n"
        f"  uv tool uninstall {PACKAGE}\n"
        f"  uv tool install --force {old}\n"
        "(`uv tool uninstall` removes the command `torca`; the last step puts it back)"
    )


def manual_steps(version: str | None) -> list[str]:
    """What to do by hand on a host without a worker service."""
    spec = f"=={version}" if version else ""
    return [
        "torca worker drain --wait",
        f"uv tool install --force '{PACKAGE}{spec}'   # keep the source, extras, --python you used",
        "torca worker check",
        "restart `torca worker run` (tmux, the WSL scheduled task, ...)",
        "torca worker drain --undrain",
    ]


def _write_versions(path: Path, data: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def upgrade(
    version: str | None,
    *,
    installer: PackageInstaller,
    host: UpgradeHost,
    state_dir: Path,
    minimum: str | None = None,
    on_step: Callable[[Step], None] | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> UpgradeResult:
    """Upgrade this host to ``version`` (``None``: the newest); roll back if it is unhealthy.

    It never raises for a failed step: the result's ``outcome`` says how it ended. The host is
    undrained at the end unless it drained before, or unless no working version is installed.
    """
    steps: list[Step] = []
    target = version or "latest"

    def step(name: str, ok: bool, detail: str = "") -> bool:
        record = Step(name=name, ok=ok, detail=scrub(detail))
        steps.append(record)
        if on_step is not None:
            on_step(record)
        return ok

    def attempt(name: str, action: Callable[[], str | None]) -> bool:
        try:
            detail = action()
        except UpgradeError as exc:
            return step(name, False, str(exc))
        return step(name, True, detail or "")

    def result(outcome: Outcome, installed: str) -> UpgradeResult:
        versions["outcome"] = outcome
        versions["installed"] = installed
        versions["finished_at"] = now().isoformat(timespec="seconds")
        _write_versions(versions_path, versions)
        return UpgradeResult(
            previous=previous, target=target, installed=installed, outcome=outcome, steps=steps
        )

    try:
        previous = installer.current_version()
    except UpgradeError as exc:
        step("record", False, str(exc))
        return UpgradeResult(
            previous="unknown", target=target, installed="unknown", outcome="failed", steps=steps
        )
    versions_path = state_dir / VERSIONS_FILE
    versions: dict[str, Any] = {
        "previous": previous,
        "target": target,
        "started_at": now().isoformat(timespec="seconds"),
    }
    _write_versions(versions_path, versions)
    step("record", True, f"{previous} in {versions_path}")
    if version is not None and _version(version) == _version(previous):
        step("install", True, f"{previous} is installed already; nothing to do")
        return result("unchanged", previous)

    was_draining = host.draining()

    def undrain() -> None:
        if was_draining:
            step("undrain", True, "skipped: the host was draining before the upgrade")
        else:
            attempt("undrain", host.undrain)

    if not attempt("drain", host.drain):
        undrain()
        return result("failed", previous)

    def install_and_check(spec: str, label: str) -> str | None:
        """The installed version if ``spec`` installed and passed its check, else ``None``."""
        if not attempt(f"install {label}", lambda: installer.install(spec)):
            return None
        try:
            installed = installer.current_version()
        except UpgradeError as exc:
            step(f"check {label}", False, str(exc))
            return None
        if below_minimum(installed, minimum):
            step(f"check {label}", False, f"{installed} is below the Bridge's minimum {minimum}")
            return None
        if not attempt(f"check {label}", host.check):
            return None
        return installed

    installed = install_and_check(version or "", target)
    outcome: Outcome = "upgraded"
    if installed is None:
        installed = install_and_check(previous, f"{previous} (rollback)")
        if installed is None:
            step(
                "rollback",
                False,
                f"{previous} could not be installed again; the host stays drained and the "
                "service is not restarted: fix the install by hand",
            )
            return result("failed", "unknown")
        outcome = "rolled_back"
    if not attempt("restart", host.restart):
        # The service runs the old code, or none; jobs must not start on it.
        step("undrain", False, "skipped: the service did not restart; the host stays drained")
        return result("failed", installed)
    undrain()
    return result(outcome, installed)


# ----------------------------------------------------------------------------------- uv installer

Command = Callable[[Sequence[str]], "subprocess.CompletedProcess[str]"]


def _run(
    argv: Sequence[str], timeout: float = _COMMAND_TIMEOUT_S
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(  # noqa: S603 - fixed commands, no shell
            list(argv), capture_output=True, text=True, timeout=timeout, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return subprocess.CompletedProcess(list(argv), 127, "", str(exc))


def _failure(argv: Sequence[str], result: subprocess.CompletedProcess[str]) -> str:
    lines = (result.stderr or result.stdout or "").strip().splitlines()
    detail = lines[-1] if lines else ""
    return scrub(f"`{' '.join(argv)}` failed (exit {result.returncode}): {detail}".rstrip(": "))


def _git_source(url: str) -> tuple[str, str, str]:
    """The receipt's ``git`` value split into (repository URL, ref, subdirectory)."""
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    ref = query.pop("rev", "") or query.pop("tag", "") or query.pop("branch", "")
    subdirectory = query.pop("subdirectory", "")
    base = urlunsplit(parts._replace(query=urlencode(query), fragment=""))
    return base, ref, subdirectory


class _ReceiptModel(BaseModel):
    # uv adds keys over time; what torca does not use is ignored.
    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


class UvRequirement(_ReceiptModel):
    """One entry of ``tool.requirements`` in a uv receipt."""

    name: str
    extras: list[str] = Field(default_factory=list)
    specifier: str = ""
    git: str | None = None
    url: str | None = None
    path: str | None = None
    directory: str | None = None
    editable: str | bool | None = None
    """The source folder of ``uv tool install -e`` (older uv: ``true`` next to ``directory``)."""
    index: str | None = None

    @property
    def folder(self) -> str | None:
        """The source folder of an install from a folder, editable or not."""
        return self.editable if isinstance(self.editable, str) else self.directory


class UvEntryPoint(_ReceiptModel):
    """One entry of ``tool.entrypoints`` in a uv receipt."""

    name: str
    install_path: str = Field(alias="install-path")


class UvTool(_ReceiptModel):
    """The ``tool`` table of a uv receipt."""

    requirements: list[UvRequirement] = Field(default_factory=list)
    entrypoints: list[UvEntryPoint] = Field(default_factory=list)
    python: str | None = None


class UvReceipt(_ReceiptModel):
    """What torca reads of ``<uv tool dir>/torca-cli/uv-receipt.toml``."""

    tool: UvTool = Field(default_factory=UvTool)

    @classmethod
    def read(cls, data: Mapping[str, object], where: str = "the uv receipt") -> UvReceipt:
        """Check ``data``; a layout torca cannot read is an :class:`UpgradeError` that names the
        fields (never their values) and says to upgrade by hand."""
        try:
            return cls.model_validate(data)
        except ValidationError as exc:
            fields = sorted({".".join(str(p) for p in e["loc"]) or "(root)" for e in exc.errors()})
            raise UpgradeError(
                f"torca cannot read {where} (fields: {', '.join(fields)}); upgrade it by hand"
            ) from None


class UvInstaller:
    """Installs torca with ``uv tool install --force``, from the source of the current install.

    The receipt of the ``torca-cli`` tool (``<uv tool dir>/torca-cli/uv-receipt.toml``) gives the
    source (a package index or a git repository), the extras, the Python version and any
    ``--with`` packages; all are kept. A new version from git is the tag ``v<version>``.
    Installing the version that was installed at the start installs exactly its old source again.
    """

    def __init__(
        self,
        receipt: UvReceipt | Mapping[str, object],
        *,
        uv: str = "uv",
        run: Command = _run,
        package: str = PACKAGE,
    ) -> None:
        tool = (receipt if isinstance(receipt, UvReceipt) else UvReceipt.read(receipt)).tool
        own = [r for r in tool.requirements if r.name == package]
        if not own:
            raise UpgradeError(f"the uv receipt has no `{package}` requirement")
        self._entry: UvRequirement = own[0]
        self._with = [r for r in tool.requirements if r.name != package]
        self._python: str | None = tool.python
        self._uv = uv
        self._run = run
        entry_points = [e for e in tool.entrypoints if e.name == "torca"]
        if not entry_points:
            raise UpgradeError("the uv receipt names no `torca` command")
        self.executable = entry_points[0].install_path
        self._original: str | None = None

    @classmethod
    def from_uv(cls, *, uv: str = "uv", run: Command = _run) -> UvInstaller:
        """The installer for the ``torca-cli`` tool that ``uv`` manages on this host.

        Raises :class:`UpgradeError` if torca was not installed with ``uv tool install``, and,
        with the commands to run, if only the old tool ``torca`` is there.
        """
        found = run([uv, "tool", "dir"])
        if found.returncode != 0:
            raise UpgradeError(_failure([uv, "tool", "dir"], found))
        tools = Path(found.stdout.strip())
        receipt = tools / PACKAGE / "uv-receipt.toml"
        try:
            data = tomllib.loads(receipt.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError) as exc:
            if not (tools / PACKAGE).exists():
                old = cls._read_old(tools / OLD_PACKAGE / "uv-receipt.toml", uv=uv, run=run)
                if old is not None:
                    raise UpgradeError(old.move_message()) from None
            raise UpgradeError(
                f"torca was not installed with `uv tool install` ({receipt}: {exc}); "
                "upgrade it by hand"
            ) from None
        return cls(UvReceipt.read(data, str(receipt)), uv=uv, run=run)

    @classmethod
    def _read_old(cls, receipt: Path, *, uv: str, run: Command) -> UvInstaller | None:
        """The installer view of an old ``torca`` tool, or ``None`` if it is not readable."""
        try:
            data = tomllib.loads(receipt.read_text(encoding="utf-8"))
            return cls(UvReceipt.read(data, str(receipt)), uv=uv, run=run, package=OLD_PACKAGE)
        except (OSError, tomllib.TOMLDecodeError, UpgradeError):
            return None

    def move_commands(self) -> list[str]:
        """The commands that move an installation of the old package ``torca`` to ``torca-cli``.

        ``uv tool uninstall torca`` removes the command ``torca``, which ``torca-cli`` owns too,
        so the new package is installed first (``--force`` takes the command over) and again after
        the uninstall, which puts the command back. A git source keeps the placeholder ``<ref>``:
        its old tags hold the old package. The packages of ``plugins/`` come from the repository,
        and torca-cli then too, since both must have the same source.
        """
        requirement = self._name()
        if self._entry.git is not None:
            base, _ref, subdirectory = _git_source(self._entry.git)
            requirement += f" @ git+{base}@<ref>"
            requirement += f"#subdirectory={subdirectory}" if subdirectory else ""
        elif any(extra.name in _PLUGINS for extra in self._with):
            requirement += f" @ git+{REPOSITORY}@<ref>"
        install = shlex.join(self._command(requirement, plugin_ref="<ref>"))
        return [install, f"{shlex.quote(self._uv)} tool uninstall {OLD_PACKAGE}", install]

    def move_message(self) -> str:
        """The error of ``torca worker upgrade`` on an installation of the old package."""
        lines = "\n".join(f"  {command}" for command in self.move_commands())
        return (
            f"this torca is installed as the old package `{OLD_PACKAGE}`, which cannot upgrade "
            f"itself to `{PACKAGE}` (1.10 and newer). Move it once by hand; the command stays "
            f"`torca`:\n{lines}\n"
            "(`uv tool uninstall` removes the command `torca`; the last step puts it back. "
            "See docs/upgrade.md)"
        )

    # ---------------------------------------------------------------------- requirements

    def _name(self) -> str:
        extras = self._entry.extras
        return f"{PACKAGE}[{','.join(extras)}]" if extras else PACKAGE

    def _same_source(self) -> str:
        """The requirement of the current install, as written in the receipt."""
        entry, name = self._entry, self._name()
        if entry.git is not None:
            base, ref, subdirectory = _git_source(entry.git)
            url = f"git+{base}" + (f"@{ref}" if ref else "")
            return f"{name} @ {url}" + (f"#subdirectory={subdirectory}" if subdirectory else "")
        if entry.url is not None:
            return f"{name} @ {entry.url}"
        for folder in (entry.path, entry.folder):
            if folder is not None:
                return f"{name} @ {Path(folder).absolute().as_uri()}"
        # From an index: the receipt may hold no pin (or a range), so pin the recorded version.
        return f"{name}=={self._original}" if self._original else name

    def requirement(self, version: str) -> str:
        """The requirement that installs ``version`` (``""``: the newest) from the same source.

        Raises :class:`UpgradeError` when the source cannot give another version: a folder, or
        a git repository without ``--version``.
        """
        check_target(version or None)
        entry, name = self._entry, self._name()
        if entry.folder is not None or entry.editable:
            raise UpgradeError(
                f"torca was installed from the folder {entry.folder}; upgrade it by hand"
            )
        if entry.git is not None:
            if not version:
                raise UpgradeError("torca was installed from git: pass --version")
            base, _ref, subdirectory = _git_source(entry.git)
            url = f"git+{base}@v{version}"
            return f"{name} @ {url}" + (f"#subdirectory={subdirectory}" if subdirectory else "")
        # An index, a wheel file or a wheel URL: the new version comes from the package index.
        return f"{name}=={version}" if version else name

    def _with_requirement(self, extra: UvRequirement, plugin_ref: str | None) -> str:
        """A ``--with`` package with the source it came from. ``plugin_ref`` is the ref for the
        packages of ``plugins/``, which must be of the same version as torca-cli."""
        name = f"{extra.name}[{','.join(extra.extras)}]" if extra.extras else extra.name
        plugin = extra.name in _PLUGINS
        if extra.git is not None:
            base, ref, subdirectory = _git_source(extra.git)
            ref = plugin_ref if plugin and plugin_ref else ref
            source = f"git+{base}" + (f"@{ref}" if ref else "")
            return f"{name} @ {source}" + (f"#subdirectory={subdirectory}" if subdirectory else "")
        if plugin and plugin_ref == "<ref>":
            return f"{name} @ git+{REPOSITORY}@<ref>#subdirectory=plugins/{extra.name}"
        if extra.url is not None:
            return f"{name} @ {extra.url}"
        for folder in (extra.path, extra.folder):
            if folder is not None:
                return f"{name} @ {Path(folder).absolute().as_uri()}"
        return f"{name}{extra.specifier}"

    def _command(
        self, requirement: str, *, editable: bool = False, plugin_ref: str | None = None
    ) -> list[str]:
        argv = [self._uv, "tool", "install", "--force"]
        if self._python:
            argv += ["--python", self._python]
        for extra in self._with:
            argv += ["--with", self._with_requirement(extra, plugin_ref)]
        if self._entry.index is not None and self._entry.git is None:
            argv += ["--index", self._entry.index]
        if editable:
            argv.append("--editable")
        return [*argv, requirement]

    # ---------------------------------------------------------------------- protocol

    def current_version(self) -> str:
        """The version ``torca --version`` of the installed command reports."""
        argv = [self.executable, "--version"]
        result = self._run(argv)
        words = result.stdout.split()
        if result.returncode != 0 or not words:
            raise UpgradeError(_failure(argv, result))
        if self._original is None:
            self._original = words[-1]
        return words[-1]

    def install(self, spec: str) -> None:
        """``uv tool install --force`` version ``spec`` (``""``: the newest)."""
        if self._original is not None and spec == self._original:
            argv = self._command(self._same_source(), editable=bool(self._entry.editable))
        else:
            argv = self._command(self.requirement(spec), plugin_ref=f"v{spec}" if spec else None)
            if not spec:
                argv.insert(4, "--upgrade")
        result = self._run(argv)
        if result.returncode != 0:
            raise UpgradeError(_failure(argv, result))


def restart_command(kind: Literal["systemd", "launchd"], *, uid: int) -> list[str]:
    """The command that restarts the worker service (``worker service install``'s names)."""
    if kind == "launchd":
        return ["launchctl", "kickstart", "-k", f"gui/{uid}/{LAUNCHD_LABEL}"]
    return ["systemctl", "--user", "restart", UNIT_NAME]


def restart_service(kind: Literal["systemd", "launchd"], system: System) -> None:
    """Restart the worker service; raise :class:`UpgradeError` if that fails."""
    argv = restart_command(kind, uid=system.uid)
    result = system.run(argv)
    if result.returncode != 0:
        raise UpgradeError(_failure(argv, result))


def check_command(exe: str, *, config: Path | None, host_config: Path | None) -> list[str]:
    """``torca worker check`` with ``exe`` and the same configuration files."""
    argv = [exe]
    if config is not None:
        argv += ["--config", str(config)]
    if host_config is not None:
        argv += ["--host-config", str(host_config)]
    return [*argv, "worker", "check"]


def run_check(argv: Sequence[str], *, run: Command = _run) -> str:
    """Run ``argv`` (a ``worker check``); raise :class:`UpgradeError` unless it exits 0."""
    result = run(argv)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip().splitlines()
        raise UpgradeError(
            f"`worker check` exited {result.returncode}" + (f": {detail[-1]}" if detail else "")
        )
    first = result.stdout.strip().splitlines()
    return first[0] if first else ""
