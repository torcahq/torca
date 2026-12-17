"""``[prefect] database_url``: schema, URL rewriting, TLS, redaction and the wait."""

from __future__ import annotations

import contextlib
import socket
from collections.abc import Iterator
from pathlib import Path

import pytest

from torca import prefect_server as ps
from torca.config.load import ConfigError, load_config
from torca.control import PrefectUnavailable, up
from torca.control import config as config_control
from torca.redact import get_redactor

PASSWORD = "FAKEpassword1234"  # noqa: S105 - not a secret
URL = f"postgresql://user:{PASSWORD}@db.example.org:5433/prefect"
ASYNC_URL = f"postgresql+asyncpg://user:{PASSWORD}@db.example.org:5433/prefect"
SHOWN = "postgresql+asyncpg://user:***@db.example.org:5433/prefect"
VAR = "TORCA_PREFECT_DATABASE_URL"


@pytest.fixture(autouse=True)
def _clean() -> Iterator[None]:
    yield
    get_redactor().clear()


def _config(tmp_path: Path, extra: str = "") -> Path:
    path = tmp_path / "torca.toml"
    path.write_text(f"[prefect]\n{extra}\n", encoding="utf-8")
    return path


@pytest.mark.parametrize("ref", [f"env:{VAR}", "file:~/database-url"])
def test_schema_accepts_references(tmp_path: Path, ref: str) -> None:
    config = load_config(_config(tmp_path, f'database_url = "{ref}"'))
    assert config.prefect.database_url == ref
    assert config.prefect.database_tls is None
    assert config.prefect.database_wait_s == 120


@pytest.mark.parametrize(
    "value", [URL, f"sqlite:///{PASSWORD}.db", f"mysql://u:{PASSWORD}@h/d", ""]
)
def test_schema_refuses_a_literal(tmp_path: Path, value: str) -> None:
    view = config_control.validate(_config(tmp_path, f'database_url = "{value}"'), None)
    [failure] = [f for f in view.failures if f.key == "prefect.database_url"]
    assert "env:NAME" in failure.message
    assert "file:PATH" in failure.message
    assert PASSWORD not in failure.message


@pytest.mark.parametrize("scheme", ["postgres", "postgresql", "postgresql+asyncpg"])
def test_url_rewritten(scheme: str) -> None:
    parsed = ps.parse_database_url(URL.replace("postgresql", scheme, 1))
    assert (parsed.url, parsed.shown, parsed.tls) == (ASYNC_URL, SHOWN, None)
    assert (parsed.host, parsed.port) == ("db.example.org", 5433)
    assert PASSWORD not in repr(parsed)


@pytest.mark.parametrize(
    ("query", "tls"),
    [
        ("sslmode=require", True),
        ("sslmode=verify-full&channel_binding=require", True),
        ("sslmode=disable", False),
        ("application_name=torca", None),
    ],
)
def test_query_removed(query: str, tls: bool | None) -> None:
    parsed = ps.parse_database_url(f"{URL}?{query}")
    assert (parsed.url, parsed.tls) == (ASYNC_URL, tls)


@pytest.mark.parametrize(
    "url",
    [
        f"sqlite:///{PASSWORD}.db",
        f"mysql://user:{PASSWORD}@db.example.org/x",
        f"postgresql+psycopg2://user:{PASSWORD}@db.example.org/x",
        f"postgresql:///{PASSWORD}",
        f"postgresql://user:12#{PASSWORD}@db.example.org/x",
        f"postgresql://user:12?{PASSWORD}@db.example.org/x",
        f"postgresql://user:12/{PASSWORD}@db.example.org/x",
        f"postgresql://user:{PASSWORD}/@db.example.org/x",
    ],
)
def test_url_refused_without_repeating_it(url: str) -> None:
    with pytest.raises(ValueError, match="not a PostgreSQL URL") as error:
        ps.parse_database_url(url)
    assert PASSWORD not in str(error.value)


@pytest.mark.parametrize(
    ("host", "tls"),
    [
        ("127.0.0.1", "false"),
        ("localhost", "false"),
        ("[::1]", "false"),
        ("db.example.org", "true"),
    ],
)
def test_env_tls_by_host(tmp_path: Path, host: str, tls: str) -> None:
    url = f"postgresql+asyncpg://user@{host}/prefect"
    env = ps.ServerSpec(home=tmp_path, database_url=url).env({})
    assert env["PREFECT_API_DATABASE_CONNECTION_URL"] == url
    assert env["PREFECT_SERVER_DATABASE_SQLALCHEMY_CONNECT_ARGS_TLS_ENABLED"] == tls


def test_env_explicit_tls_and_sqlite(tmp_path: Path) -> None:
    key = "PREFECT_SERVER_DATABASE_SQLALCHEMY_CONNECT_ARGS_TLS_ENABLED"
    spec = ps.ServerSpec(home=tmp_path, database_url=ASYNC_URL, database_tls=False)
    assert spec.env({})[key] == "false"
    assert PASSWORD not in repr(spec)
    env = ps.ServerSpec(home=tmp_path).env({})
    assert env["PREFECT_API_DATABASE_CONNECTION_URL"].startswith("sqlite+aiosqlite:///")
    assert key not in env


def test_wait_gives_up(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise ConnectionRefusedError(111, "Connection refused")

    monkeypatch.setattr(socket, "create_connection", refuse)
    with pytest.raises(ps.ServerError, match=r"db\.example\.org:5433 did not accept .* 0 s"):
        ps.wait_for_database("db.example.org", 5433, 0)


def test_wait_returns_when_connected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: contextlib.nullcontext())
    ps.wait_for_database("db.example.org", 5433, 0)


def test_config_show_has_only_the_reference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(VAR, URL)
    view = config_control.show(
        _config(tmp_path, f'database_url = "env:{VAR}"'), None, resolved=True
    )
    assert view.config.prefect.database_url == f"env:{VAR}"
    assert PASSWORD not in view.model_dump_json()


def test_up_waits_then_fails_without_the_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(VAR, URL)
    config = load_config(_config(tmp_path, f'database_url = "env:{VAR}"\ndatabase_wait_s = 0'))
    said: list[str] = []

    def refuse(*_args: object, **_kwargs: object) -> None:
        raise ConnectionRefusedError(111, "Connection refused")

    monkeypatch.setattr(socket, "create_connection", refuse)
    with pytest.raises(PrefectUnavailable) as error:
        up._server(
            config, "127.0.0.1:4299", tmp_path, tmp_path, foreground=False, progress=said.append
        )
    assert said == [f"waiting for the database at {SHOWN}"]
    assert PASSWORD not in str(error.value)


def test_up_refuses_a_non_postgresql_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(VAR, f"sqlite:///{PASSWORD}.db")
    config = load_config(_config(tmp_path, f'database_url = "env:{VAR}"'))
    with pytest.raises(ConfigError, match=r"prefect\.database_url") as error:
        up._database(config, tmp_path)
    assert PASSWORD not in str(error.value)


def test_log_tail_is_redacted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(VAR, URL)
    up._database(load_config(_config(tmp_path, f'database_url = "env:{VAR}"')), tmp_path)
    spec = ps.ServerSpec(home=tmp_path)
    spec.log_path.write_text(f"cannot connect to {ASYNC_URL} ({PASSWORD})\n", encoding="utf-8")
    assert PASSWORD not in ps._log_tail(spec)


def test_children_do_not_get_the_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(VAR, URL)
    config = load_config(_config(tmp_path, f'database_url = "env:{VAR}"'))
    assert VAR not in up.child_env(config, None, None)
