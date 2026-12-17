"""``torca connect``: store a credential for the Bridge and add its connection to ``torca.toml``."""

import contextlib
import os
import re
import stat
import tempfile
from collections.abc import Sequence
from pathlib import Path
from urllib.parse import urlsplit

import tomli_w

from torca import paths
from torca.config.load import CONFIG_VAR, ConfigError, load_config
from torca.config.schema import PublisherConfig
from torca.config.secrets import SecretError, SecretResolver, import_keyring
from torca.contracts.jobspec import RepoRef
from torca.control import ChecksFailed, PolicyRefused, ViewModel
from torca.publishers.github import DEFAULT_API_URL, GithubPublisher

_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")
_REPO = re.compile(r"[A-Za-z0-9-]+/(?!\.{1,2}$)[A-Za-z0-9_.-]+")
_TOKEN = re.compile(r"[!-~]+")  # printable ASCII without spaces: it goes into an HTTP header
_TOKEN_VAR = "TORCA_CONNECT_TOKEN"  # noqa: S105 - a variable name in an in-memory environment
_WARNING = "warning: "
_KEYRING_SERVICE = "torca"
_KEYRING_HINT = "run without --keyring to store the token in a file (the default)"


class ConnectView(ViewModel):
    """The result of ``connect github``. It never holds the token."""

    name: str
    secret_path: str  # with --keyring, the "keyring:torca/<name>" reference
    checked_repos: list[str]
    warnings: list[str]


class InvalidInput(ValueError):
    """An argument of ``connect`` that cannot be used. The message never repeats a token."""


def _check_input(token: str, name: str, api_url: str | None, repos: Sequence[str]) -> None:
    if not token:
        raise InvalidInput("the token is empty")
    if not _TOKEN.fullmatch(token):
        raise InvalidInput("the token holds spaces, line breaks or non-ASCII characters")
    if not _NAME.fullmatch(name) or name == "fake":  # "fake" is the built-in test publisher
        raise InvalidInput("--name takes 1 to 64 letters, digits, '_' or '-', and not 'fake'")
    if api_url is not None:
        parts = urlsplit(api_url)
        if (
            parts.scheme not in ("http", "https")
            or not parts.hostname
            or "@" in parts.netloc
            or parts.query
            or parts.fragment
        ):
            raise InvalidInput("--api-url takes an http(s) URL without user name or query")
    if not all(_REPO.fullmatch(repo) for repo in repos):
        raise InvalidInput("--repo takes OWNER/NAME")


def _check_token(token: str, api_url: str | None, repos: Sequence[str]) -> list[str]:
    """Ask GitHub about the token and each repository; returns the warnings."""
    publisher = GithubPublisher(
        token=f"env:{_TOKEN_VAR}",
        api_url=api_url or DEFAULT_API_URL,
        resolver=SecretResolver(environ={_TOKEN_VAR: token}),
    )
    targets = [RepoRef(url=f"https://github.com/{r}", base_branch="main") for r in repos]
    warnings = []
    for target in (None, *targets):
        result = publisher.healthcheck(target)
        if not result.ok:
            where = f" for {target.url}" if target else ""
            raise ChecksFailed(f"the GitHub check failed{where}: {result.detail}")
        if result.detail.startswith(_WARNING):
            warnings.append(result.detail.removeprefix(_WARNING))
    return warnings


def _keyring_failed(reason: str) -> ChecksFailed:
    return ChecksFailed(f"cannot use the OS keyring: {reason}; {_KEYRING_HINT}")


def _keyring_read(name: str) -> str | None:
    """The stored token, or ``None``. Also the check that a keyring backend can be used."""
    try:
        value: str | None = import_keyring().get_password(_KEYRING_SERVICE, name)
    except SecretError as error:
        raise _keyring_failed(str(error)) from None
    except Exception as error:  # backends raise their own errors besides KeyringError
        # Only the type: the message of a backend is not under our control.
        raise _keyring_failed(type(error).__name__) from None
    return value


def _keyring_store(name: str, token: str) -> None:
    try:
        import_keyring().set_password(_KEYRING_SERVICE, name, token)
    except Exception as error:  # the message of a backend could quote the token
        raise _keyring_failed(type(error).__name__) from None
    if _keyring_read(name) != token:  # e.g. the "null" backend drops what it is given
        raise _keyring_failed("the backend did not keep the token")


def _keyring_restore(name: str, previous: str | None) -> None:
    """Undo :func:`_keyring_store`, as far as the backend allows."""
    keyring = import_keyring()
    with contextlib.suppress(Exception):
        if previous is None:
            keyring.delete_password(_KEYRING_SERVICE, name)
        else:
            keyring.set_password(_KEYRING_SERVICE, name, previous)


def _write_config(source: Path, data: bytes) -> None:
    target = source.resolve()  # a symlinked torca.toml stays a link
    mode = stat.S_IMODE(target.stat().st_mode) if target.exists() else 0o600
    _write_atomic(target, data, mode)


def _write_atomic(path: Path, data: bytes, mode: int) -> None:
    """Replace ``path`` with ``data``; the file never exists with more rights than ``mode``."""
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")  # mode 0600
    try:
        with os.fdopen(fd, "wb") as file:
            os.fchmod(file.fileno(), mode)
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary)


def _with_table(source: Path, name: str, table: dict[str, str]) -> bytes:
    """``source`` with ``[publishers.<name>]`` appended, checked by the config loader.

    The text is appended, so comments and layout are kept.
    """
    old = source.read_bytes() if source.exists() else b""
    added = tomli_w.dumps({"publishers": {name: table}}).encode()
    gap = b"" if not old else b"\n" if old.endswith(b"\n") else b"\n\n"
    new = old + gap + added
    # Next to the real file, so that the loader merges the same projects/*.toml.
    with tempfile.NamedTemporaryFile(dir=source.parent, prefix=".torca-", suffix=".toml") as draft:
        draft.write(new)
        draft.flush()
        try:
            load_config(draft.name)
        except ConfigError as error:
            raise ConfigError(source, error.problems) from None
    return new


def _table_warnings(
    table: PublisherConfig, reference: str, api_url: str | None, stored: str
) -> list[str]:
    """What ``--force`` leaves undone in a table that already exists."""
    warnings = []
    if table.token != reference:
        warnings.append(
            f'the existing table does not use the new {stored}; set token = "{reference}" in it'
        )
    if api_url is not None and table.api_url != api_url:
        warnings.append("--api-url was not written; the existing table is left as it is")
    return warnings


def connect_github(
    token: str,
    *,
    config_path: str | os.PathLike[str] | None = None,
    name: str = "gh",
    api_url: str | None = None,
    repos: Sequence[str] = (),
    force: bool = False,
    keyring: bool = False,
) -> ConnectView:
    """Check ``token`` with GitHub, store it and add ``[publishers.<name>]`` to ``torca.toml``.

    The token goes to a secret file, or with ``keyring`` to the OS keyring. Nothing is written
    unless every check passes. With ``force`` an existing secret is replaced; an existing table is
    never changed. Raises :class:`InvalidInput`, :class:`~torca.control.PolicyRefused` (something
    exists and ``force`` is not set), :class:`~torca.control.ChecksFailed` and
    :class:`~torca.config.load.ConfigError`.
    """
    token = token.strip()
    _check_input(token, name, api_url, repos)

    config = load_config(config_path)
    named = config_path or os.environ.get(CONFIG_VAR)
    source = Path(named).expanduser() if named else paths.config_dir() / "torca.toml"
    secret = (paths.config_dir() / "secrets" / f"github-{name}.token").absolute()
    reference = f"keyring:{_KEYRING_SERVICE}/{name}" if keyring else f"file:{secret}"
    location = reference if keyring else str(secret)
    existing = config.publishers.get(name)
    if not force:
        if existing is not None:
            raise PolicyRefused(
                f"[publishers.{name}] already exists in {source}; --force replaces only its secret"
            )
        if not keyring and os.path.lexists(secret):
            raise PolicyRefused(f"{secret} already exists; --force replaces it")
    # Read before GitHub is asked, so that a machine without a keyring fails at once.
    previous = _keyring_read(name) if keyring else None
    if not force and previous is not None:
        raise PolicyRefused(f"{reference} already exists; --force replaces it")

    warnings = _check_token(token, api_url, repos)

    new_config = None
    if existing is None:
        table = {"type": "github", "token": reference}
        if api_url is not None:
            table["api_url"] = api_url
        source.parent.mkdir(parents=True, exist_ok=True)
        new_config = _with_table(source, name, table)
    else:
        stored = "keyring entry" if keyring else "secret file"
        warnings += _table_warnings(existing, reference, api_url, stored)

    if keyring:
        try:
            _keyring_store(name, token)
            if new_config is not None:
                _write_config(source, new_config)
        except BaseException:
            _keyring_restore(name, previous)
            raise
        return ConnectView(
            name=name, secret_path=location, checked_repos=list(repos), warnings=warnings
        )

    secret.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    secret.parent.chmod(0o700)
    had_secret = os.path.lexists(secret)
    _write_atomic(secret, f"{token}\n".encode(), 0o600)
    if new_config is not None:
        try:
            _write_config(source, new_config)
        except BaseException:
            if not had_secret:
                secret.unlink(missing_ok=True)
            raise

    return ConnectView(
        name=name, secret_path=location, checked_repos=list(repos), warnings=warnings
    )
