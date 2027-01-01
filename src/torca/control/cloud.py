"""``torca web`` (older name ``torca cloud``): connect this Bridge to a torca web app.

The commands also decide what the service may do.

The token never lands in ``torca.toml``: :func:`connect_cloud` writes it to ``cloud-token`` next to
``torca.toml`` (mode 0600) and puts a ``file:`` reference into the ``[cloud]`` table, as
``torca connect github`` does with its secret file (SPEC-R3-UI §4.4). ``accept`` and ``share``
are changed on the Bridge only (§1.3): the party that receives a permission must not be able to
change it, so :func:`set_policy` never calls the service.

The service is reached through :class:`CloudService`, so that tests (and the fake service) can
stand in for :class:`HttpCloudService`. Only ``hello`` and ``bye`` are needed here; the running
connector (R3-CLIENT) has its own client.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import secrets
import stat
import tempfile
import tomllib
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Protocol

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from torca import __version__, paths
from torca.config.load import CONFIG_VAR, ConfigError, load_config
from torca.config.schema import CLOUD_SCOPES, CLOUD_SHARES, CloudConfig, TorcaConfig
from torca.config.secrets import SecretError, SecretResolver
from torca.contracts.cloud.messages import (
    Bye,
    ByeAnswer,
    Hello,
    HelloAnswer,
    Message,
    Policy,
    RefusalAnswer,
    SigningKey,
    parse_message,
)
from torca.control import ChecksFailed, ControlError, NotFound, ViewModel
from torca.redact import get_redactor, redact

__all__ = [
    "AUTHOR_WARNING",
    "CONNECT_EPOCH",
    "KEYS_FILE",
    "LOGS_NOTE",
    "SCOPE_WORDS",
    "SHARE_WORDS",
    "TOKEN_FILE",
    "CloudRefused",
    "CloudService",
    "CloudView",
    "HttpCloudService",
    "InvalidInput",
    "PinnedKey",
    "PinnedKeys",
    "ServiceFactory",
    "check_token",
    "check_url",
    "cloud_status",
    "connect_cloud",
    "disconnect",
    "edit_cloud_table",
    "parse_names",
    "read_pinned",
    "say_hello",
    "set_policy",
]

TOKEN_FILE = "cloud-token"  # noqa: S105 - a file name
"""The token file, next to ``torca.toml``."""

KEYS_FILE = "cloud-keys.json"
"""The service signing keys pinned at connect time, in the state folder (SPEC-R3-UI §7.2)."""

log = logging.getLogger(__name__)


class PinnedKey(SigningKey):
    """One key of :data:`KEYS_FILE`. Stricter than the wire: ``not_after`` must be absent,
    ``null`` or a time with a zone written as text, so a key whose expiry cannot be read is never
    used."""

    not_after: AwareDatetime | None = None

    @field_validator("not_after", mode="before")
    @classmethod
    def _text_time(cls, value: object) -> object:
        if value is not None and not isinstance(value, (str, datetime)):
            raise ValueError("must be a time written as text, or null")  # never the value
        return value


class PinnedKeys(BaseModel):
    """The contents of :data:`KEYS_FILE`, written by :func:`connect_cloud`.

    Read only through :func:`read_pinned`. A member of the wrong type reads as absent; a key that
    does not validate is left out (fail closed), the others stay usable.
    """

    model_config = ConfigDict(extra="ignore")

    url: str | None = None
    bridge_id: str | None = None
    bridge_name: str | None = None
    scopes: list[str] | None = None
    """The token's scopes as of connect; ``None``: not known."""
    pinned_at: str | None = None
    keys: list[PinnedKey] = Field(default_factory=list)

    @field_validator("url", "bridge_id", "bridge_name", "pinned_at", mode="before")
    @classmethod
    def _text(cls, value: object) -> object:
        return value if isinstance(value, str) else None

    @field_validator("scopes", mode="before")
    @classmethod
    def _texts(cls, value: object) -> object:
        return [v for v in value if isinstance(v, str)] if isinstance(value, list) else None

    @field_validator("keys", mode="before")
    @classmethod
    def _list(cls, value: object) -> object:
        return value if isinstance(value, list) else []


def read_pinned(path: Path | None) -> PinnedKeys:
    """:data:`KEYS_FILE` at ``path``; empty when it is missing or unreadable.

    Each key is checked on its own: one that does not validate is logged (by its place in the file
    and the field, never the value) and not used.
    """
    if path is None:
        return PinnedKeys()
    try:
        data: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return PinnedKeys()
    if not isinstance(data, dict):
        return PinnedKeys()
    raw_keys = data.get("keys")
    keys: list[PinnedKey] = []
    for index, raw in enumerate(raw_keys if isinstance(raw_keys, list) else []):
        try:
            keys.append(PinnedKey.model_validate(raw))
        except ValidationError as error:
            fields = sorted({".".join(map(str, e["loc"])) or "key" for e in error.errors()})
            log.warning("%s: key %d is not used: %s not valid", path, index, ", ".join(fields))
    return PinnedKeys.model_validate({**data, "keys": keys})


CONNECT_EPOCH = "connect"
"""The epoch sent by the ``hello`` of ``connect``. It only checks the token; the connector sends
the store's epoch, and a changed epoch makes the service rebuild its copy (SPEC-R3-UI §3.6)."""

_TOKEN = re.compile(r"torca_c_[A-Za-z0-9_-]{43}")
_TIMEOUT_S = 15.0

SCOPE_WORDS: dict[str, str] = {
    "share": "send the state of this Bridge to the service (always on)",
    "tickets": (
        "cancel, requeue and approve held tickets written on this Bridge, pause and resume, "
        "and run intake now"
    ),
    "author": "add held tickets and story files written in the UI, and approve those",
    "config": "propose config changes (guarded keys still need approval on this Bridge)",
}
"""Each scope in plain words (SPEC-R3-UI §4.2)."""

AUTHOR_WARNING = (
    "Whoever may write and approve tickets can make an agent run any instruction on your workers."
)

SHARE_WORDS: dict[str, str] = {
    "tickets": (
        "ticket titles, bodies, labels, agent summaries, branch names, PR links and changed "
        "file names"
    ),
    "logs": "a run's log while someone looks at it, and the last 200 lines of a failed run",
    "config": "the configuration without secret values",
    "prefect": "Prefect objects",
}
"""Each shared section in plain words (SPEC-R3-UI §4.3). ``state`` is always shared."""

LOGS_NOTE = "Logs are redacted, but redaction cannot catch every secret that an agent prints."


class InvalidInput(ValueError):
    """An argument that cannot be used. The message never repeats a token."""


class CloudRefused(ChecksFailed):
    """The service refused the call; ``code`` is a ``RefusalCode`` (kept as text if unknown)."""

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(redact(f"the service refused: {code}" + (f": {reason}" if reason else "")))
        self.code = code


class CloudService(Protocol):
    """The calls of ``torca.cloud/1`` that this module needs."""

    def hello(self, message: Hello) -> HelloAnswer:
        """Send ``hello``. Raises :class:`CloudRefused` or :class:`ChecksFailed`."""
        ...

    def bye(self, message: Bye) -> ByeAnswer:
        """Send ``bye``. Raises :class:`CloudRefused` or :class:`ChecksFailed`."""
        ...


ServiceFactory = Callable[[str, str], CloudService]
"""``(url, token) -> CloudService``."""


class HttpCloudService:
    """:class:`CloudService` over HTTPS. Redirects are never followed (SPEC-R3-UI §7.2 check 1)."""

    def __init__(
        self, url: str, token: str, *, transport: httpx.BaseTransport | None = None
    ) -> None:
        self._url = url.rstrip("/")
        self._token = token
        self._transport = transport

    def hello(self, message: Hello) -> HelloAnswer:
        return self._call("hello", message, HelloAnswer)

    def bye(self, message: Bye) -> ByeAnswer:
        return self._call("bye", message, ByeAnswer)

    def _call[A: Message](self, call: str, message: Message, answer: type[A]) -> A:
        try:
            with httpx.Client(
                follow_redirects=False, timeout=_TIMEOUT_S, transport=self._transport
            ) as client:
                response = client.post(
                    f"{self._url}/connect/v1/{call}",
                    content=message.to_json(),
                    headers={
                        "Authorization": f"Bearer {self._token}",
                        "Content-Type": "application/json",
                    },
                )
        except httpx.HTTPError as error:
            raise ChecksFailed(redact(f"cannot reach the service: {error}")) from None
        if response.is_redirect:
            raise ChecksFailed("the service answered with a redirect; redirects are not followed")
        try:
            parsed = parse_message(response.json())
        except (ValueError, ValidationError):
            raise ChecksFailed(
                "the service sent an answer that is not torca.cloud/1 "
                f"(HTTP {response.status_code})"
            ) from None
        if isinstance(parsed, RefusalAnswer):
            raise CloudRefused(parsed.refusal.code, parsed.refusal.reason)
        if not isinstance(parsed, answer):
            raise ChecksFailed(f"the service answered {call} with {type(parsed).__name__}")
        return parsed


class CloudView(ViewModel):
    """The ``[cloud]`` table and what goes with it. It never holds the token."""

    connected: bool
    url: str | None = None
    token_ref: str | None = None
    token_file: str | None = None
    accept: list[str] = Field(default_factory=list)
    share: list[str] = Field(default_factory=list)
    bridge_id: str | None = None
    bridge_name: str | None = None
    token_scopes: list[str] = Field(default_factory=list)
    pinned_keys: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


# --------------------------------------------------------------------------- helpers


def _source(config_path: str | os.PathLike[str] | None) -> Path:
    named = config_path or os.environ.get(CONFIG_VAR)
    return Path(named).expanduser() if named else paths.config_dir() / "torca.toml"


def _token_file(source: Path) -> Path:
    return (source.parent / TOKEN_FILE).absolute()


def _keys_file(config: TorcaConfig) -> Path:
    return paths.state_dir(config.bridge.state_dir) / KEYS_FILE


def check_token(token: str) -> str:
    """``token`` without surrounding space, if it has the shape of a connection token."""
    token = token.strip()
    if not token:
        raise InvalidInput("the token is empty")
    if token.startswith("torca_h_"):
        raise InvalidInput("this is a host token (torca_h_…); connect needs a torca_c_ token")
    if not _TOKEN.fullmatch(token):
        raise InvalidInput("this is not a connection token (torca_c_ and 43 characters)")
    return token


def check_url(url: str) -> str:
    """``url`` as ``[cloud] url`` would hold it; https, or http only for loopback."""
    try:
        return CloudConfig(url=url, token="env:X").url  # noqa: S106 - a reference, not a token
    except ValidationError:
        raise InvalidInput(
            "--url takes an https:// URL without user name or query (http:// only for loopback)"
        ) from None


def parse_names(values: Iterable[str], known: Sequence[str], what: str) -> list[str]:
    """Comma- or space-separated names, checked against ``known``; ``none`` means no name."""
    names: list[str] = []
    for value in values:
        for name in re.split(r"[,\s]+", value.strip()):
            if not name or name == "none":
                continue
            if name not in known:
                raise InvalidInput(f"unknown {what} {name!r}; known: {', '.join(known)}")
            if name not in names:
                names.append(name)
    return names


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


# --------------------------------------------------------------------------- torca.toml editing
#
# torca has no TOML library that keeps comments (tomlkit is not a dependency). The [cloud] table is
# written by torca itself, so it is edited line by line: only the lines of its own keys change,
# every other line (comments included) stays as it is, and the result is checked twice: by tomllib
# (the table holds exactly what was meant) and by the config loader.

_ANY_HEADER = re.compile(r"^\s*\[")
_KEY_ORDER = ("url", "token", "accept", "share")

CloudValues = dict[str, str | list[str]]


def _render(key: str, value: str | list[str]) -> str:
    if isinstance(value, str):
        return f"{key} = {json.dumps(value)}"
    return f"{key} = [" + ", ".join(json.dumps(v) for v in value) + "]"


def _is_content(line: str) -> bool:
    stripped = line.strip()
    return bool(stripped) and not stripped.startswith("#")


def _table_span(lines: list[str], table: str = "cloud") -> tuple[int, int] | None:
    """``(header, end)``: the header line of ``[<table>]`` and one past its last key line."""
    header = re.compile(rf"^\s*\[\s*{re.escape(table)}\s*\]\s*(?:#.*)?$")
    for start, line in enumerate(lines):
        if header.match(line):
            end = start + 1
            while end < len(lines) and not _ANY_HEADER.match(lines[end]):
                end += 1
            while end > start + 1 and not _is_content(lines[end - 1]):
                end -= 1
            return start, end
    return None


def _key_span(lines: list[str], start: int, end: int, key: str) -> tuple[int, int, str] | None:
    """``(first, stop, comment)``: the lines holding ``key``, and the comment after its value
    with the space before it."""
    pattern = re.compile(rf"^\s*{re.escape(key)}\s*=")
    for first in range(start, end):
        if not pattern.match(lines[first]):
            continue
        for last in range(first, end):
            chunk = "\n".join(lines[first : last + 1])
            try:
                whole = tomllib.loads(chunk)
            except tomllib.TOMLDecodeError:
                continue
            head = "\n".join(lines[first:last])
            tail = lines[last]
            for cut in (m.start() for m in re.finditer("#", tail)):
                try:
                    if tomllib.loads(f"{head}\n{tail[:cut]}" if head else tail[:cut]) == whole:
                        return first, last + 1, tail[len(tail[:cut].rstrip()) :]
                except tomllib.TOMLDecodeError:
                    continue
            return first, last + 1, ""
        return None
    return None


def edit_cloud_table(text: str, values: CloudValues | None) -> str:
    """``text`` with the ``[cloud]`` keys in ``values`` set, or the table removed (``None``).

    Comments and every line that is not one of those keys are kept. Raises
    :class:`~torca.control.ChecksFailed` when ``[cloud]`` is written in a way this editor does
    not change (dotted keys, an inline table).
    """
    lines = text.splitlines()
    span = _table_span(lines)
    try:
        before = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ChecksFailed(f"torca.toml is not valid TOML: {error}") from None
    if span is None and "cloud" in before:
        raise ChecksFailed("[cloud] is not a plain table in torca.toml; change it by hand")
    if values is None:
        if span is not None:
            start, end = span
            del lines[start:end]
            # No two blank lines (or a leading blank line) where the table was.
            while start < len(lines) and not lines[start].strip():
                if start > 0 and lines[start - 1].strip():
                    break
                del lines[start]
    elif span is None:
        while lines and not lines[-1].strip():
            lines.pop()
        if lines:
            lines.append("")
        lines.append("[cloud]")
        lines += [_render(k, values[k]) for k in _KEY_ORDER if k in values]
    else:
        start, end = span
        for key in _KEY_ORDER:
            if key not in values:
                continue
            found = _key_span(lines, start + 1, end, key)
            if found is None:
                lines.insert(end, _render(key, values[key]))
                end += 1
            else:
                first, stop, comment = found
                new = _render(key, values[key]) + comment
                lines[first:stop] = [new]
                end -= stop - first - 1
    result = "\n".join(lines) + "\n" if lines else ""
    after = tomllib.loads(result)
    if values is None:
        ok = "cloud" not in after
    else:
        table = after.get("cloud", {})
        ok = all(table.get(k) == v for k, v in values.items())
    if not ok or {k: v for k, v in after.items() if k != "cloud"} != {
        k: v for k, v in before.items() if k != "cloud"
    }:
        raise ChecksFailed("cannot change [cloud] in torca.toml safely; change it by hand")
    return result


def set_api_url(text: str, table: str, api_url: str) -> str:
    """``text`` with ``api_url`` of the plain table ``[<table>]`` set; every other line is kept.

    Raises :class:`~torca.control.ChecksFailed` when the file is written in a way this editor does
    not change (dotted keys, an inline table).
    """
    lines = text.splitlines()
    try:
        before = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ChecksFailed(f"not valid TOML: {error}") from None
    line = _render("api_url", api_url)
    span = _table_span(lines, table)
    found = _key_span(lines, span[0] + 1, span[1], "api_url") if span else None
    if found is not None:
        first, stop, comment = found
        lines[first:stop] = [line + comment]
    elif span is not None:
        lines.insert(span[0] + 1, line)
    else:
        lines += [*([""] if lines else []), f"[{table}]", line]
    result = "\n".join(lines) + "\n"
    try:
        after = tomllib.loads(result)
    except tomllib.TOMLDecodeError:
        after = {}
    if after != {**before, table: {**before.get(table, {}), "api_url": api_url}}:
        raise ChecksFailed(f"cannot change [{table}] api_url safely; set it to {api_url} by hand")
    return result


def _write_config(source: Path, values: CloudValues | None) -> None:
    """Edit ``[cloud]`` in ``source``, check the result with the config loader, then replace."""
    old = source.read_text(encoding="utf-8") if source.exists() else ""
    replace_checked(source, edit_cloud_table(old, values), load_config)


def replace_checked(source: Path, text: str, load: Callable[[str], object]) -> None:
    """Replace ``source`` with ``text`` once ``load`` accepts it; its mode and link are kept."""
    new = text.encode()
    source.parent.mkdir(parents=True, exist_ok=True)
    # Next to the real file, so that the loader merges the same projects/*.toml.
    with tempfile.NamedTemporaryFile(dir=source.parent, prefix=".torca-", suffix=".toml") as draft:
        draft.write(new)
        draft.flush()
        try:
            load(draft.name)
        except ConfigError as error:
            raise ConfigError(source, error.problems) from None
    target = source.resolve()  # a symlinked torca.toml stays a link
    mode = stat.S_IMODE(target.stat().st_mode) if target.exists() else 0o600
    _write_atomic(target, new, mode)


def _connected(config: TorcaConfig, source: Path) -> CloudConfig:
    if config.cloud is None:
        raise NotFound(f"no [cloud] table in {source}; run 'torca web connect' first")
    return config.cloud


def _view(config: TorcaConfig, source: Path, warnings: Sequence[str] = ()) -> CloudView:
    cloud = config.cloud
    if cloud is None:
        return CloudView(connected=False, warnings=list(warnings))
    pinned = read_pinned(_keys_file(config))
    token_file = cloud.token.removeprefix("file:") if cloud.token.startswith("file:") else None
    return CloudView(
        connected=True,
        url=cloud.url,
        token_ref=cloud.token,
        token_file=str(Path(token_file).expanduser()) if token_file else None,
        accept=list(cloud.accept),
        share=list(cloud.share),
        bridge_id=pinned.bridge_id,
        bridge_name=pinned.bridge_name,
        token_scopes=pinned.scopes or [],
        pinned_keys=[k.key_id for k in pinned.keys],
        warnings=list(warnings),
    )


# --------------------------------------------------------------------------- commands


def _hello(config: TorcaConfig) -> Hello:
    installation = config.bridge.installation or paths.installation_id(
        paths.data_dir(config.bridge.data_dir)
    )
    return Hello(
        torca_version=__version__,
        installation=installation,
        epoch=CONNECT_EPOCH,
        instance_id=f"connect-{secrets.token_hex(4)}",
        # Nothing is accepted or shared until the user has said so.
        policy=Policy(),
        clock=datetime.now(UTC),
    )


def say_hello(
    token: str,
    *,
    url: str,
    config_path: str | os.PathLike[str] | None = None,
    service_factory: ServiceFactory = HttpCloudService,
) -> HelloAnswer:
    """Check ``token`` with the service at ``url``; nothing is written.

    The token is registered with the redactor first. Raises :class:`InvalidInput`,
    :class:`CloudRefused`, :class:`~torca.control.ChecksFailed` and
    :class:`~torca.config.load.ConfigError`.
    """
    token = check_token(token)
    get_redactor().register(token)
    url = check_url(url)
    config = load_config(config_path)
    service = service_factory(url, token)
    answer = service.hello(_hello(config))
    # The check's hello registers a throwaway instance; say bye at once, so `torca web run`
    # started right after is not refused as "another connector" until that instance times out.
    with contextlib.suppress(ControlError):
        service.bye(Bye(reason="connect check", clock=datetime.now(UTC)))
    return answer


def connect_cloud(
    token: str,
    answer: HelloAnswer,
    *,
    url: str,
    accept: Sequence[str] = (),
    share: Sequence[str] = (),
    config_path: str | os.PathLike[str] | None = None,
) -> CloudView:
    """Store ``token``, pin the keys of ``answer`` and write ``[cloud]`` into ``torca.toml``.

    ``answer`` is the ``hello_answer`` of :func:`say_hello` for this token. An existing ``[cloud]``
    table is updated in place (connecting again after a revocation); its comments stay.
    """
    token = check_token(token)
    get_redactor().register(token)
    url = check_url(url)
    accept = parse_names(accept, CLOUD_SCOPES, "scope")
    share = parse_names(share, CLOUD_SHARES, "section")
    source = _source(config_path)
    config = load_config(config_path)
    warnings = [
        f"the token does not allow {scope!r}; it takes effect when the service raises it"
        for scope in accept
        if scope not in answer.scopes
    ]

    secret = _token_file(source)
    keys = _keys_file(config)
    secret.parent.mkdir(parents=True, exist_ok=True)
    keys.parent.mkdir(parents=True, exist_ok=True)
    old_secret = secret.read_bytes() if secret.exists() else None
    old_keys = keys.read_bytes() if keys.exists() else None
    _write_atomic(secret, f"{token}\n".encode(), 0o600)
    try:
        pinned = {
            "url": url,
            "bridge_id": answer.bridge_id,
            "bridge_name": answer.bridge_name,
            "scopes": answer.scopes,
            "pinned_at": datetime.now(UTC).isoformat(),
            "keys": [k.model_dump(mode="json") for k in answer.keys],
        }
        _write_atomic(keys, (json.dumps(pinned, indent=2) + "\n").encode(), 0o600)
        values: CloudValues = {
            "url": url,
            "token": f"file:{secret}",
            "accept": accept,
            "share": share,
        }
        _write_config(source, values)
    except BaseException:
        for path, old in ((secret, old_secret), (keys, old_keys)):
            if old is None:
                path.unlink(missing_ok=True)
            else:
                _write_atomic(path, old, 0o600)
        raise
    return _view(load_config(config_path), source, warnings)


def set_policy(
    kind: Literal["accept", "share"],
    names: Sequence[str],
    *,
    remove: bool = False,
    config_path: str | os.PathLike[str] | None = None,
) -> CloudView:
    """Add ``names`` to (or remove them from) ``[cloud] accept`` or ``share``.

    Local only: the service is not called; the connector sends the new policy with its next
    ``hello``. Raises :class:`~torca.control.NotFound` without a ``[cloud]`` table.
    """
    known = CLOUD_SCOPES if kind == "accept" else CLOUD_SHARES
    wanted = parse_names(names, known, "scope" if kind == "accept" else "section")
    source = _source(config_path)
    config = load_config(config_path)
    cloud = _connected(config, source)
    current: list[str] = list(getattr(cloud, kind))
    if remove:
        new = [n for n in current if n not in wanted]
    else:
        new = current + [n for n in wanted if n not in current]
    warnings = []
    if kind == "accept" and not remove:
        scopes = read_pinned(_keys_file(config)).scopes
        if scopes is not None:  # unknown when the keys file is missing
            warnings = [
                f"the token does not allow {n!r} (as of connect); it takes effect when the "
                "service raises it"
                for n in wanted
                if n not in scopes
            ]
    if new != current:
        _write_config(source, {kind: new})
    return _view(load_config(config_path), source, warnings)


def cloud_status(config_path: str | os.PathLike[str] | None = None) -> CloudView:
    """What ``[cloud]`` says and what was pinned at connect. Local only."""
    return _view(load_config(config_path), _source(config_path))


def disconnect(
    *,
    config_path: str | os.PathLike[str] | None = None,
    service_factory: ServiceFactory = HttpCloudService,
) -> CloudView:
    """Say ``bye``, delete the token file and the pinned keys, and remove ``[cloud]``.

    A ``bye`` that fails is a warning: disconnecting must work while the service is down. Only a
    token file named ``cloud-token`` is deleted; another reference is left to its owner.
    """
    source = _source(config_path)
    config = load_config(config_path)
    cloud = _connected(config, source)
    warnings: list[str] = []
    token: str | None = None
    secret: Path | None = None
    if cloud.token.startswith("file:"):
        path = Path(cloud.token.removeprefix("file:")).expanduser()
        if path.name == TOKEN_FILE:
            secret = path
    try:
        try:
            token = SecretResolver().resolve(cloud.token).get_secret_value()
        except SecretError as error:
            warnings.append(f"bye not sent: {error}")
        if token is not None:
            service_factory(cloud.url, token).bye(Bye(reason="disconnect", clock=datetime.now(UTC)))
    except ControlError as error:
        warnings.append(f"bye not sent: {error}")
    _write_config(source, None)
    _keys_file(config).unlink(missing_ok=True)
    if secret is not None:
        secret.unlink(missing_ok=True)
    else:
        warnings.append(f"the token reference {cloud.token} was left as it is; remove it yourself")
    return CloudView(connected=False, url=cloud.url, warnings=[redact(w) for w in warnings])
