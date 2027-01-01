"""``torca connect``: store a credential for the Bridge and add its connection to ``torca.toml``."""

import contextlib
import http.server
import json
import os
import re
import secrets
import stat
import tempfile
import time
import tomllib
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import tomli_w

from torca import paths
from torca.config.load import (
    CONFIG_VAR,
    HOST_CONFIG_VAR,
    ConfigError,
    load_config,
    load_host_config,
)
from torca.config.schema import HostBridge, PublisherConfig
from torca.config.secrets import SecretError, SecretResolver, import_keyring
from torca.contracts.jobspec import RepoRef
from torca.control import ChecksFailed, PolicyRefused, ViewModel
from torca.plugins import PublisherError
from torca.publishers.github import DEFAULT_API_URL, GithubPublisher
from torca.publishers.github_app import (
    app_manifest,
    convert_manifest_code,
    manifest_form,
    new_app_url,
)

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
    worker: str = "skipped"
    """``added`` (the reference is now in ``host.toml`` ``[secrets]``), ``present`` (it has an entry
    for the publisher already), ``skipped`` (``--no-worker-token``) or ``manual`` (this machine has
    no ``host.toml`` for this Bridge: ``worker_note`` says what each worker needs)."""
    worker_host_config: str | None = None
    worker_note: str | None = None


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


def _with_table(source: Path, name: str, table: Mapping[str, str | int]) -> bytes:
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


def _secret_line(name: str, reference: str) -> str:
    return f"{name} = {json.dumps(reference)}"


def _with_secret(text: str, name: str, reference: str) -> str:
    """``text`` (a ``host.toml``) with ``name`` added to ``[secrets]``; every other line is kept.

    Raises :class:`~torca.control.ChecksFailed` when the file is written in a way this editor does
    not change (dotted keys, an inline table).
    """
    from torca.control import cloud  # private helpers of the same editor as ``set_api_url``

    try:
        before = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ChecksFailed(f"not valid TOML: {error}") from None
    lines = text.splitlines()
    span = cloud._table_span(lines, "secrets")
    line = _secret_line(name, reference)
    if span is not None:
        lines.insert(span[1], line)
    else:
        lines += [*([""] if lines else []), "[secrets]", line]
    result = "\n".join(lines) + "\n"
    try:
        after = tomllib.loads(result)
    except tomllib.TOMLDecodeError:
        after = {}
    if after != {**before, "secrets": {**before.get("secrets", {}), name: reference}}:
        raise ChecksFailed(f"cannot change [secrets] safely; add {line} by hand")
    return result


_DEFAULT_TOKEN_SECRET = "github_token"  # noqa: S105 - the name of a host.toml secret, not a token


def _default_worker_here(api_url: str, state_dir: Path) -> bool:
    """True while a worker without a ``host.toml`` runs on this machine for the Bridge at
    ``api_url``: it uses the default address."""
    from torca.control.up import WATCHKEEPER_LOCK, lock_held

    default = HostBridge().api_url
    return api_url.rstrip("/") == default.rstrip("/") and lock_held(state_dir / WATCHKEEPER_LOCK)


def _plan_worker(
    config_api_url: str,
    host_config_path: str | os.PathLike[str] | None,
    name: str,
    reference: str,
    state_dir: Path,
) -> tuple[str, Path | None, str | None, str | None]:
    """What to do with this machine's ``host.toml``: ``(state, file, new text, note)``.

    ``state`` is ``added`` (``new text`` is the file to write, a new one when this machine's worker
    runs without), ``present`` or ``manual`` (no worker here, or its file is unreadable, of another
    Bridge or not editable: ``note`` says what to add).
    """
    named = host_config_path or os.environ.get(HOST_CONFIG_VAR)
    host_file = Path(named).expanduser() if named else paths.config_dir() / "host.toml"
    manual = (
        "each worker that publishes needs its own token in its host.toml [secrets]: add "
        f"{_secret_line(name, reference)} there (the token, on that machine)"
    )
    if not host_file.exists():
        if not _default_worker_here(config_api_url, state_dir):
            return "manual", None, None, manual
        from torca.control.up import HOST_TEMPLATE

        # `torca up` on the default address starts a worker without a host.toml: make one.
        new = HOST_TEMPLATE.format(api_url=config_api_url)
        return "added", host_file, _with_secret(new, name, reference), None
    try:
        host = load_host_config(host_file)
    except ConfigError:
        return "manual", None, None, manual
    if host.bridge.api_url.rstrip("/") != config_api_url.rstrip("/"):
        return "manual", None, None, manual
    # an empty entry counts as none, as for the worker (torca.flows.job.publisher_factory)
    entry = next((e for e in (name, _DEFAULT_TOKEN_SECRET) if host.secrets.get(e)), None)
    if entry is not None:
        kept = (
            f"the worker of this machine keeps its own token ({entry} under [secrets] in "
            f"{host_file}); to use the new one there, set {entry} = {json.dumps(reference)}"
        )
        return "present", host_file, None, None if host.secrets[entry] == reference else kept
    if name in host.secrets:  # empty, and an entry of the user is never changed
        return "manual", None, None, f"{manual} ({name} in {host_file} is empty)"
    try:
        new = _with_secret(host_file.read_text(encoding="utf-8"), name, reference)
    except (ChecksFailed, OSError) as error:
        return "manual", None, None, f"{manual} ({host_file} was not changed: {error})"
    return "added", host_file, new, None


def connect_github(
    token: str,
    *,
    config_path: str | os.PathLike[str] | None = None,
    name: str = "gh",
    api_url: str | None = None,
    repos: Sequence[str] = (),
    force: bool = False,
    keyring: bool = False,
    worker_token: bool = True,
    host_config_path: str | os.PathLike[str] | None = None,
) -> ConnectView:
    """Check ``token`` with GitHub, store it and add ``[publishers.<name>]`` to ``torca.toml``.

    The token goes to a secret file, or with ``keyring`` to the OS keyring. Nothing is written
    unless every check passes. With ``force`` an existing secret is replaced; an existing table is
    never changed. Raises :class:`InvalidInput`, :class:`~torca.control.PolicyRefused` (something
    exists and ``force`` is not set), :class:`~torca.control.ChecksFailed` and
    :class:`~torca.config.load.ConfigError`.

    With ``worker_token`` (the default), a ``host.toml`` of this machine whose worker uses this
    Bridge and has no token for the publisher gets the same reference under ``[secrets]``; both
    files are written or neither.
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

    state, host_file, new_host, note = "skipped", None, None, None
    if worker_token:
        state, host_file, new_host, note = _plan_worker(
            config.prefect.api_url, host_config_path, name, reference, paths.state_dir()
        )

    view = ConnectView(
        name=name,
        secret_path=location,
        checked_repos=list(repos),
        warnings=warnings,
        worker=state,
        worker_host_config=str(host_file) if host_file is not None else None,
        worker_note=note,
    )

    undo: list[Callable[[], None]] = []
    try:
        if keyring:
            undo.append(lambda: _keyring_restore(name, previous))
            _keyring_store(name, token)
        else:
            secret.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            secret.parent.chmod(0o700)
            undo.append(_restorer(secret))
            _write_atomic(secret, f"{token}\n".encode(), 0o600)
        if new_config is not None:
            undo.append(_restorer(source.resolve()))
            _write_config(source, new_config)
        if new_host is not None and host_file is not None:
            from torca.control import cloud

            undo.append(_restorer(host_file.resolve()))
            cloud.replace_checked(host_file, new_host, load_host_config)
    except BaseException:
        for step in reversed(undo):
            with contextlib.suppress(Exception):
                step()
        raise
    return view


def _restorer(path: Path) -> Callable[[], None]:
    """A step that puts back what ``path`` is now: the file with its mode, the link, or nothing.

    Made before the write, so that an interrupt just after it is undone too.
    """
    if path.is_symlink():
        link = os.readlink(path)

        def relink() -> None:
            path.unlink(missing_ok=True)
            path.symlink_to(link)

        return relink
    if not path.exists():
        return lambda: path.unlink(missing_ok=True)
    old, mode = path.read_bytes(), stat.S_IMODE(path.stat().st_mode)
    return lambda: _write_atomic(path, old, mode)


# ------------------------------------------------------------------------------- GitHub App


class ConnectAppView(ViewModel):
    """The result of ``connect github --app``. It never holds the private key."""

    name: str
    app_id: int
    slug: str
    secret_path: str
    install_url: str
    warnings: list[str]


def _check_app_input(name: str, api_url: str | None) -> None:
    # The token checks of the token form do not apply; reuse the name and URL checks.
    _check_input("x", name, api_url, ())


def connect_github_app(
    receive_code: Callable[[], str],
    *,
    config_path: str | os.PathLike[str] | None = None,
    name: str = "gh",
    api_url: str | None = None,
    force: bool = False,
    client: httpx.Client | None = None,
) -> ConnectAppView:
    """Create a GitHub App with the manifest flow and add ``[publishers.<name>]`` with it.

    ``receive_code`` runs the browser part of the flow (or asks for the code) and returns the
    code GitHub hands back. The private key goes to a 0600 secret file. Everything that can be
    checked is checked before ``receive_code`` is called, so a refused run creates no app. Raises
    like :func:`connect_github`.
    """
    _check_app_input(name, api_url)
    config = load_config(config_path)
    named = config_path or os.environ.get(CONFIG_VAR)
    source = Path(named).expanduser() if named else paths.config_dir() / "torca.toml"
    secret = (paths.config_dir() / "secrets" / f"github-app-{name}.pem").absolute()
    reference = f"file:{secret}"
    existing = config.publishers.get(name)
    if not force:
        if existing is not None:
            raise PolicyRefused(
                f"[publishers.{name}] already exists in {source}; --force replaces only its key"
            )
        if os.path.lexists(secret):
            raise PolicyRefused(f"{secret} already exists; --force replaces it")
    if existing is None:
        source.parent.mkdir(parents=True, exist_ok=True)
        # Checked now with a placeholder id, so that a broken torca.toml fails before GitHub.
        _with_table(source, name, _app_table(1, reference, api_url))

    code = receive_code().strip()
    try:
        app = convert_manifest_code(code, api_url=api_url or DEFAULT_API_URL, client=client)
    except PublisherError as error:
        raise ChecksFailed(f"cannot create the GitHub App: {error}") from None

    warnings = []
    new_config = None
    if existing is None:
        new_config = _with_table(source, name, _app_table(app.app_id, reference, api_url))
    elif (
        existing.auth != "app" or existing.app_id != app.app_id or existing.private_key != reference
    ):
        warnings.append(
            "the existing table was left as it is; set in it: "
            f'auth = "app", app_id = {app.app_id}, private_key = "{reference}"'
        )

    secret.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    secret.parent.chmod(0o700)
    had_secret = os.path.lexists(secret)
    _write_atomic(secret, f"{app.private_key.get_secret_value().strip()}\n".encode(), 0o600)
    if new_config is not None:
        try:
            _write_config(source, new_config)
        except BaseException:
            if not had_secret:
                secret.unlink(missing_ok=True)
            raise
    return ConnectAppView(
        name=name,
        app_id=app.app_id,
        slug=app.slug,
        secret_path=str(secret),
        install_url=app.install_url,
        warnings=warnings,
    )


def _app_table(app_id: int, reference: str, api_url: str | None) -> dict[str, str | int]:
    table: dict[str, str | int] = {
        "type": "github",
        "auth": "app",
        "app_id": app_id,
        "private_key": reference,
    }
    if api_url is not None:
        table["api_url"] = api_url
    return table


class ManifestCallback:
    """A one-shot HTTP server on ``127.0.0.1`` for the app manifest flow.

    ``GET /`` serves the form that posts the manifest to GitHub; GitHub then sends the browser to
    ``GET /callback?code=…&state=…``. :meth:`wait` returns the code once the state matches.
    """

    def __init__(
        self,
        app_name: str,
        *,
        api_url: str | None = None,
        org: str | None = None,
        port: int = 0,
    ) -> None:
        self.state = secrets.token_urlsafe(24)
        self.code: str | None = None
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                parts = urlsplit(self.path)
                if parts.path == "/":
                    self._send(200, owner.form)
                elif parts.path == "/callback":
                    query = parse_qs(parts.query)
                    state = query.get("state", [""])[0]
                    code = query.get("code", [""])[0]
                    if code and secrets.compare_digest(state, owner.state):
                        owner.code = code
                        self._send(200, "<p>Done: the app is created. Back to the terminal.</p>")
                    else:
                        self._send(400, "<p>This answer does not belong to this run.</p>")
                else:
                    self._send(404, "<p>Not found.</p>")

            def _send(self, status: int, body: str) -> None:
                data = body.encode()
                self.send_response(status)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format: str, *args: object) -> None:
                pass  # the request line holds the code

        self._server = http.server.HTTPServer(("127.0.0.1", port), Handler)
        self.port = int(self._server.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}/"
        manifest = app_manifest(app_name, redirect_url=f"{self.url}callback")
        self.manifest = manifest
        self.form = manifest_form(
            new_app_url(api_url or DEFAULT_API_URL, self.state, org), manifest
        )

    def wait(self, timeout_s: float = 600.0) -> str:
        """Serve until GitHub's callback brings the code; :class:`ChecksFailed` on timeout."""
        deadline = time.monotonic() + timeout_s
        try:
            while self.code is None:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise ChecksFailed(
                        "no answer from GitHub in time; run again, or pass the code with --code"
                    )
                self._server.timeout = min(left, 1.0)
                self._server.handle_request()
        finally:
            self._server.server_close()
        return self.code
